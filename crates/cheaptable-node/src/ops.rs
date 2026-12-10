//! Write-operation semantics (spec FR-5.3, §5.3): turns a client operation plus the
//! entity's current state into the [`Mutation`] that goes into the WAL.
//!
//! Planning is pure. The caller reads the current state and calls [`plan`] under
//! the shard's per-PartitionKey lock, and keeps the lock until the mutation is
//! applied, so the precondition check and the write are atomic per entity.

use std::collections::BTreeMap;

use cheaptable_core::entity::{
    MAX_PROPERTIES, PropertyValue, validate_key, validate_property_name,
};
use cheaptable_core::merge::{MergeOperand, apply};
use cheaptable_core::value::{StoredValue, encode_value};
use cheaptable_storage::Mutation;

/// `If-Match` precondition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IfMatch {
    /// `*`: the entity must exist.
    Any,
    /// The entity must exist with exactly this ETag.
    Tag(u64),
}

/// Renders an ETag for clients. Opaque: clients only echo it back in `If-Match`.
pub fn format_etag(etag: u64) -> String {
    format!("W/\"{etag}\"")
}

/// Parses an `If-Match` value: `*`, `W/"<n>"`, `"<n>"` or `<n>`.
pub fn parse_if_match(s: &str) -> Result<IfMatch, OpError> {
    let s = s.trim();
    if s == "*" {
        return Ok(IfMatch::Any);
    }
    let inner = s.strip_prefix("W/").unwrap_or(s);
    let inner = inner
        .strip_prefix('"')
        .and_then(|x| x.strip_suffix('"'))
        .unwrap_or(inner);
    inner
        .parse()
        .map(IfMatch::Tag)
        .map_err(|_| OpError::Invalid(format!("malformed If-Match ETag {s:?}")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteKind {
    /// Fails if the entity exists.
    Insert,
    /// Full replace of an existing entity.
    Update,
    /// Partial update of an existing entity.
    Merge,
    /// `InsertOrReplace`.
    UpsertReplace,
    /// `InsertOrMerge`.
    UpsertMerge,
    /// Removes an existing entity.
    Delete,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WriteOp {
    pub kind: WriteKind,
    pub pk: String,
    pub rk: String,
    pub properties: BTreeMap<String, PropertyValue>,
    /// UTC epoch ms; `Some(0)` clears the TTL. `None`: for replaces and inserts,
    /// the table's default TTL; for merges, keep the current TTL.
    pub expires_at_ms: Option<i64>,
    pub if_match: Option<IfMatch>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OpError {
    #[error("entity not found")]
    NotFound,
    #[error("entity already exists")]
    AlreadyExists,
    #[error("ETag does not match")]
    PreconditionFailed,
    #[error("{0}")]
    Invalid(String),
}

impl From<cheaptable_core::CoreError> for OpError {
    fn from(e: cheaptable_core::CoreError) -> Self {
        OpError::Invalid(e.to_string())
    }
}

/// Request-only checks that need no entity state.
pub fn validate(op: &WriteOp) -> Result<(), OpError> {
    validate_key(&op.pk, "PartitionKey must be 1..=1024 bytes")?;
    validate_key(&op.rk, "RowKey must be 1..=1024 bytes")?;
    match op.kind {
        WriteKind::Delete => {
            if !op.properties.is_empty() || op.expires_at_ms.is_some() {
                return Err(OpError::Invalid("Delete takes no properties or TTL".into()));
            }
        }
        WriteKind::Insert | WriteKind::UpsertReplace | WriteKind::UpsertMerge
            if op.if_match.is_some() =>
        {
            return Err(OpError::Invalid(
                "If-Match is not allowed on Insert or Upsert".into(),
            ));
        }
        _ => {}
    }
    if op.properties.len() > MAX_PROPERTIES {
        return Err(cheaptable_core::CoreError::TooManyProperties(op.properties.len()).into());
    }
    for name in op.properties.keys() {
        validate_property_name(name)?;
    }
    if matches!(op.expires_at_ms, Some(t) if t < 0) {
        return Err(OpError::Invalid("ExpiresAt must be >= 0".into()));
    }
    Ok(())
}

/// Result of planning one operation.
#[derive(Debug, Clone, PartialEq)]
pub struct Planned {
    pub mutation: Mutation,
    /// The entity's new ETag; `None` for a delete.
    pub etag: Option<u64>,
}

/// Plans `op` against `current` (the live entity at `now_ms`, expired = `None`).
///
/// `new_etag` must differ from `current`'s ETag. `default_ttl_ms` (0 = none) gives
/// new entity versions without an explicit `ExpiresAt` a TTL of `now + default`.
pub fn plan(
    op: WriteOp,
    current: Option<&StoredValue>,
    new_etag: u64,
    now_ms: i64,
    default_ttl_ms: u64,
) -> Result<Planned, OpError> {
    validate(&op)?;
    use WriteKind::*;
    match (op.kind, current) {
        (Insert, Some(_)) => return Err(OpError::AlreadyExists),
        (Update | Merge | Delete, None) => return Err(OpError::NotFound),
        _ => {}
    }
    if let (Some(IfMatch::Tag(want)), Some(cur)) = (op.if_match, current)
        && cur.etag != want
    {
        return Err(OpError::PreconditionFailed);
    }
    let default_expiry = || match default_ttl_ms {
        0 => 0,
        ttl => now_ms.saturating_add(ttl.min(i64::MAX as u64) as i64),
    };
    let WriteOp {
        pk,
        rk,
        properties,
        expires_at_ms,
        ..
    } = op;
    match op.kind {
        Delete => Ok(Planned {
            mutation: Mutation::Delete { pk, rk },
            etag: None,
        }),
        Insert | Update | UpsertReplace => {
            let value = StoredValue {
                flags: 0,
                etag: new_etag,
                created_at_ms: current.map_or(now_ms, |c| c.created_at_ms),
                updated_at_ms: now_ms,
                expires_at_ms: expires_at_ms.unwrap_or_else(default_expiry),
                properties,
            };
            encode_value(&value)?; // entity limits (FR-5.1)
            Ok(Planned {
                mutation: Mutation::Put { pk, rk, value },
                etag: Some(new_etag),
            })
        }
        Merge | UpsertMerge => {
            let expires_at_ms = match (expires_at_ms, current) {
                (None, None) if default_ttl_ms > 0 => Some(default_expiry()),
                (e, _) => e,
            };
            let operand = MergeOperand {
                new_etag,
                updated_at_ms: now_ms,
                expires_at_ms,
                set: properties,
                remove: Default::default(),
                upsert: op.kind == UpsertMerge,
            };
            // Enforce the entity limits on the merged result, which the merge
            // operator itself never rejects.
            let merged = apply(current.cloned(), std::slice::from_ref(&operand))
                .expect("merge onto a live base or an upsert always yields an entity");
            encode_value(&merged)?;
            // Never an operand onto a live entity with a TTL: compaction may
            // purge that base once it expired, and an older operand would then
            // apply to nothing (cheaptable_storage::compaction, TTL purge).
            let mutation = match current {
                Some(c) if c.expires_at_ms != 0 => Mutation::Put {
                    pk,
                    rk,
                    value: merged,
                },
                _ => Mutation::Merge { pk, rk, operand },
            };
            Ok(Planned {
                mutation,
                etag: Some(new_etag),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cheaptable_core::entity::MAX_ENTITY_BYTES;

    const NOW: i64 = 10_000;

    fn op(kind: WriteKind, props: &[(&str, i64)]) -> WriteOp {
        WriteOp {
            kind,
            pk: "p".into(),
            rk: "r".into(),
            properties: props
                .iter()
                .map(|(k, v)| (k.to_string(), PropertyValue::Int64(*v)))
                .collect(),
            expires_at_ms: None,
            if_match: None,
        }
    }

    fn cur(etag: u64) -> StoredValue {
        StoredValue {
            flags: 0,
            etag,
            created_at_ms: 5,
            updated_at_ms: 6,
            expires_at_ms: 0,
            properties: [("a".to_string(), PropertyValue::Int64(1))].into(),
        }
    }

    #[test]
    fn etag_roundtrip() {
        assert_eq!(parse_if_match(&format_etag(42)), Ok(IfMatch::Tag(42)));
        assert_eq!(parse_if_match("\"7\""), Ok(IfMatch::Tag(7)));
        assert_eq!(parse_if_match("7"), Ok(IfMatch::Tag(7)));
        assert_eq!(parse_if_match(" * "), Ok(IfMatch::Any));
        assert!(parse_if_match("W/\"x\"").is_err());
    }

    #[test]
    fn existence_rules() {
        use WriteKind::*;
        let c = cur(1);
        assert_eq!(
            plan(op(Insert, &[]), Some(&c), 2, NOW, 0),
            Err(OpError::AlreadyExists)
        );
        for k in [Update, Merge, Delete] {
            assert_eq!(plan(op(k, &[]), None, 2, NOW, 0), Err(OpError::NotFound));
            assert!(plan(op(k, &[]), Some(&c), 2, NOW, 0).is_ok());
        }
        for k in [Insert, UpsertReplace, UpsertMerge] {
            assert!(plan(op(k, &[]), None, 2, NOW, 0).is_ok());
        }
    }

    #[test]
    fn if_match() {
        use WriteKind::*;
        let c = cur(5);
        for k in [Update, Merge, Delete] {
            let mut o = op(k, &[]);
            o.if_match = Some(IfMatch::Tag(4));
            assert_eq!(
                plan(o.clone(), Some(&c), 6, NOW, 0),
                Err(OpError::PreconditionFailed)
            );
            assert_eq!(plan(o.clone(), None, 6, NOW, 0), Err(OpError::NotFound));
            o.if_match = Some(IfMatch::Tag(5));
            assert!(plan(o.clone(), Some(&c), 6, NOW, 0).is_ok());
            o.if_match = Some(IfMatch::Any);
            assert!(plan(o, Some(&c), 6, NOW, 0).is_ok());
        }
        for k in [Insert, UpsertReplace, UpsertMerge] {
            let mut o = op(k, &[]);
            o.if_match = Some(IfMatch::Any);
            assert!(matches!(plan(o, None, 6, NOW, 0), Err(OpError::Invalid(_))));
        }
    }

    #[test]
    fn replace_keeps_created_at() {
        let p = plan(op(WriteKind::Update, &[("b", 2)]), Some(&cur(1)), 2, NOW, 0).unwrap();
        let Mutation::Put { value, .. } = p.mutation else {
            panic!("expected put")
        };
        assert_eq!(value.created_at_ms, 5);
        assert_eq!(value.updated_at_ms, NOW);
        assert_eq!(value.etag, 2);
        assert_eq!(value.properties.len(), 1, "replace drops old properties");
    }

    #[test]
    fn default_ttl() {
        use WriteKind::*;
        let get_exp = |p: Planned| match p.mutation {
            Mutation::Put { value, .. } => Some(value.expires_at_ms),
            Mutation::Merge { operand, .. } => operand.expires_at_ms,
            Mutation::Delete { .. } => unreachable!(),
        };
        assert_eq!(
            get_exp(plan(op(Insert, &[]), None, 1, NOW, 500).unwrap()),
            Some(NOW + 500)
        );
        let mut explicit = op(Insert, &[]);
        explicit.expires_at_ms = Some(0);
        assert_eq!(get_exp(plan(explicit, None, 1, NOW, 500).unwrap()), Some(0));
        // A merge keeps an existing entity's TTL; a creating upsert-merge gets the default.
        assert_eq!(
            get_exp(plan(op(Merge, &[]), Some(&cur(1)), 2, NOW, 500).unwrap()),
            None
        );
        assert_eq!(
            get_exp(plan(op(UpsertMerge, &[]), None, 2, NOW, 500).unwrap()),
            Some(NOW + 500)
        );
    }

    #[test]
    fn merge_onto_an_entity_with_a_ttl_writes_the_whole_entity() {
        let mut c = cur(1);
        c.expires_at_ms = NOW + 1_000;
        let p = plan(op(WriteKind::Merge, &[("b", 2)]), Some(&c), 2, NOW, 0).unwrap();
        let Mutation::Put { value, .. } = p.mutation else {
            panic!("expected a put")
        };
        assert_eq!(value.expires_at_ms, NOW + 1_000);
        assert_eq!(value.etag, 2);
        assert_eq!(value.properties.len(), 2);
        // Without a TTL (or without an entity) it stays an operand.
        let p = plan(op(WriteKind::Merge, &[("b", 2)]), Some(&cur(1)), 2, NOW, 0).unwrap();
        assert!(matches!(p.mutation, Mutation::Merge { .. }));
    }

    #[test]
    fn merged_size_is_enforced() {
        let mut big = cur(1);
        big.properties.insert(
            "blob".into(),
            PropertyValue::Binary(vec![0; MAX_ENTITY_BYTES - 200]),
        );
        let mut o = op(WriteKind::Merge, &[]);
        o.properties
            .insert("more".into(), PropertyValue::Binary(vec![0; 1000]));
        assert!(matches!(
            plan(o, Some(&big), 2, NOW, 0),
            Err(OpError::Invalid(_))
        ));
    }

    #[test]
    fn request_validation() {
        let mut o = op(WriteKind::Insert, &[]);
        o.pk.clear();
        assert!(matches!(plan(o, None, 1, NOW, 0), Err(OpError::Invalid(_))));
        let mut o = op(WriteKind::Insert, &[]);
        o.properties.insert("ETag".into(), PropertyValue::Int64(1));
        assert!(matches!(plan(o, None, 1, NOW, 0), Err(OpError::Invalid(_))));
        let mut o = op(WriteKind::Delete, &[("a", 1)]);
        o.if_match = None;
        assert!(matches!(
            plan(o, Some(&cur(1)), 2, NOW, 0),
            Err(OpError::Invalid(_))
        ));
    }
}
