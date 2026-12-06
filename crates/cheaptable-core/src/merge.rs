//! `CheapTableMergeOperator` semantics and operand codec (spec §10.2).
//!
//! # Records
//! A SlateDB key holds one of three record kinds, told apart by the leading byte:
//! * **Value** (`0x01`, [`crate::value`]): a fully materialised entity.
//! * **Absent** (`0x02`): resolved, and no entity exists (a base expired under a
//!   merge and nothing recreated it). Unlike Ops, its base is *known*.
//! * **Ops** (`0x81`): an ordered list of [`MergeOperand`]s whose base is unknown.
//!
//! The node writes every `Merge` / `InsertOrMerge` as an Ops record holding one operand.
//!
//! # Why an operand *list*
//! SlateDB calls `merge(existing, operand)` both on reads (where `existing = None`
//! really means "key absent") and during compaction (where `existing = None` only
//! means "no older entry in this run": a base may still sit in a lower level).
//! The two cases are indistinguishable, so [`merge_records`] never resolves an Ops
//! record without a base. Ops + Ops concatenates; Value/Absent + Ops applies and
//! yields Value or Absent. Concatenation is exactly associative, and applying a list
//! is a left fold over a known state, so
//! `merge(merge(a, b), c) == merge(a, merge(b, c))` byte-for-byte.
//!
//! Pairwise folding of operands into one was rejected: TTL interacts with operand
//! order (an operand that extends `expires_at` keeps the base alive for later ones),
//! so no single combined operand is equivalent in general.
//!
//! Readers call [`resolve`] on the final merged bytes; an Ops record there means the
//! key had no base, so operands are applied to `None`.
//!
//! # Operand layout (integers little-endian)
//! `[flags: u8 (bit0 = upsert, bit1 = has_expires)][new_etag: u64][updated_at_ms: i64]
//! [expires_at_ms: i64, only if has_expires][set: props][remove_count: u16][names...]`
//!
//! Ops record: `[0x81][op_count: u32][operand...]`.

use std::collections::{BTreeMap, BTreeSet};

use crate::codec::{Reader, put_i64, put_name, put_props, put_u16, put_u64};
use crate::entity::PropertyValue;
use crate::value::{self, StoredValue, encode_value_unchecked, read_value_body};
use crate::{CoreError, Result};

/// Leading byte of an Ops record.
pub const OPS_FORMAT: u8 = 0x81;
/// The whole Absent record.
pub const ABSENT_FORMAT: u8 = 0x02;

const F_UPSERT: u8 = 1 << 0;
const F_HAS_EXPIRES: u8 = 1 << 1;
const KNOWN_FLAGS: u8 = F_UPSERT | F_HAS_EXPIRES;

#[derive(Debug, Clone, PartialEq)]
pub struct MergeOperand {
    pub new_etag: u64,
    pub updated_at_ms: i64,
    /// `Some(t)` replaces the TTL (`Some(0)` clears it); `None` keeps the current one.
    pub expires_at_ms: Option<i64>,
    pub set: BTreeMap<String, PropertyValue>,
    pub remove: BTreeSet<String>,
    /// `true` for `InsertOrMerge`: an operand without a live base creates the entity.
    pub upsert: bool,
}

/// A decoded record stored under a SlateDB key.
#[derive(Debug, Clone, PartialEq)]
pub enum Record {
    Value(StoredValue),
    Absent,
    Ops(Vec<MergeOperand>),
}

/// Applies `op` to an optional base. A base whose TTL expired at or before the
/// operand's `updated_at_ms` is treated as absent.
fn apply_one(base: Option<StoredValue>, op: &MergeOperand) -> Option<StoredValue> {
    let base = base.filter(|v| !v.is_expired(op.updated_at_ms));
    match base {
        Some(mut v) => {
            v.etag = op.new_etag;
            v.updated_at_ms = op.updated_at_ms;
            if let Some(t) = op.expires_at_ms {
                v.expires_at_ms = t;
            }
            for k in &op.remove {
                v.properties.remove(k);
            }
            v.properties
                .extend(op.set.iter().map(|(k, p)| (k.clone(), p.clone())));
            Some(v)
        }
        None if op.upsert => Some(StoredValue {
            flags: 0,
            etag: op.new_etag,
            created_at_ms: op.updated_at_ms,
            updated_at_ms: op.updated_at_ms,
            expires_at_ms: op.expires_at_ms.unwrap_or(0),
            properties: op.set.clone(),
        }),
        // `Merge` on an absent entity is a no-op.
        None => None,
    }
}

/// Applies operands left-to-right onto an optional base entity.
pub fn apply(base: Option<StoredValue>, operands: &[MergeOperand]) -> Option<StoredValue> {
    operands.iter().fold(base, apply_one)
}

fn write_operand(out: &mut Vec<u8>, op: &MergeOperand) -> Result<()> {
    let mut flags = 0;
    if op.upsert {
        flags |= F_UPSERT;
    }
    if op.expires_at_ms.is_some() {
        flags |= F_HAS_EXPIRES;
    }
    out.push(flags);
    put_u64(out, op.new_etag);
    put_i64(out, op.updated_at_ms);
    if let Some(t) = op.expires_at_ms {
        put_i64(out, t);
    }
    put_props(out, &op.set)?;
    let n = u16::try_from(op.remove.len())
        .map_err(|_| CoreError::Codec("too many removed properties".into()))?;
    put_u16(out, n);
    for name in &op.remove {
        put_name(out, name)?;
    }
    Ok(())
}

fn read_operand(r: &mut Reader<'_>) -> Result<MergeOperand> {
    let flags = r.u8()?;
    if flags & !KNOWN_FLAGS != 0 {
        return Err(CoreError::Codec(format!(
            "unknown operand flags {flags:#x}"
        )));
    }
    let new_etag = r.u64()?;
    let updated_at_ms = r.i64()?;
    let expires_at_ms = if flags & F_HAS_EXPIRES != 0 {
        Some(r.i64()?)
    } else {
        None
    };
    let set = r.props()?;
    let n = r.u16()?;
    let mut remove = BTreeSet::new();
    let mut prev: Option<&str> = None;
    for _ in 0..n {
        let name = r.name()?;
        if prev.is_some_and(|p| p >= name) {
            return Err(CoreError::Codec(
                "removed names not strictly ascending".into(),
            ));
        }
        prev = Some(name);
        remove.insert(name.to_owned());
    }
    Ok(MergeOperand {
        new_etag,
        updated_at_ms,
        expires_at_ms,
        set,
        remove,
        upsert: flags & F_UPSERT != 0,
    })
}

/// Encodes an Ops record. The node calls this with a single operand per `Merge`.
pub fn encode_ops(ops: &[MergeOperand]) -> Result<Vec<u8>> {
    let count =
        u32::try_from(ops.len()).map_err(|_| CoreError::Codec("too many operands".into()))?;
    let mut out = vec![OPS_FORMAT];
    out.extend_from_slice(&count.to_le_bytes());
    for op in ops {
        write_operand(&mut out, op)?;
    }
    Ok(out)
}

pub fn encode_record(rec: &Record) -> Result<Vec<u8>> {
    match rec {
        Record::Value(v) => encode_value_unchecked(v),
        Record::Absent => Ok(vec![ABSENT_FORMAT]),
        Record::Ops(ops) => encode_ops(ops),
    }
}

fn encode_resolved(v: Option<StoredValue>) -> Result<Vec<u8>> {
    match v {
        Some(v) => encode_value_unchecked(&v),
        None => Ok(vec![ABSENT_FORMAT]),
    }
}

pub fn decode_record(buf: &[u8]) -> Result<Record> {
    let mut r = Reader::new(buf);
    let rec = match r.u8() {
        Ok(value::FORMAT_VERSION) => Record::Value(read_value_body(&mut r)?),
        Ok(ABSENT_FORMAT) => Record::Absent,
        Ok(OPS_FORMAT) => {
            let n = u32::from_le_bytes(r.bytes(4)?.try_into().expect("4 bytes"));
            let mut ops = Vec::new();
            for _ in 0..n {
                if r.is_empty() {
                    return Err(CoreError::Codec("truncated".into()));
                }
                ops.push(read_operand(&mut r)?);
            }
            Record::Ops(ops)
        }
        Ok(t) => return Err(CoreError::Codec(format!("unknown record format {t}"))),
        Err(_) => return Err(CoreError::Codec("empty record".into())),
    };
    r.finish()?;
    Ok(rec)
}

/// The SlateDB merge function: `existing` is the older accumulated record (if any),
/// `newer` the newer one. Associative; see module docs.
pub fn merge_records(existing: Option<&[u8]>, newer: &[u8]) -> Result<Vec<u8>> {
    let newer_ops = match decode_record(newer)? {
        // A resolved record supersedes anything older (SlateDB resolves puts itself;
        // this keeps the function total).
        Record::Value(_) | Record::Absent => return Ok(newer.to_vec()),
        Record::Ops(ops) => ops,
    };
    match existing.map(decode_record).transpose()? {
        None => encode_ops(&newer_ops),
        Some(Record::Ops(mut old)) => {
            old.extend(newer_ops);
            encode_ops(&old)
        }
        Some(Record::Value(base)) => encode_resolved(apply(Some(base), &newer_ops)),
        Some(Record::Absent) => encode_resolved(apply(None, &newer_ops)),
    }
}

/// Resolves the final merged bytes for a key into the visible entity, if any.
pub fn resolve(buf: &[u8]) -> Result<Option<StoredValue>> {
    Ok(match decode_record(buf)? {
        Record::Value(v) => Some(v),
        Record::Absent => None,
        Record::Ops(ops) => apply(None, &ops),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::strategies;
    use crate::value::tests::stored_value;
    use proptest::prelude::*;

    fn operand() -> impl Strategy<Value = MergeOperand> {
        (
            any::<u64>(),
            0i64..2_000,
            proptest::option::of(prop_oneof![Just(0i64), 1i64..2_000]),
            strategies::props(4),
            proptest::collection::btree_set(strategies::prop_name(), 0..3),
            any::<bool>(),
        )
            .prop_map(
                |(new_etag, updated_at_ms, expires_at_ms, set, remove, upsert)| MergeOperand {
                    new_etag,
                    updated_at_ms,
                    expires_at_ms,
                    set,
                    remove,
                    upsert,
                },
            )
    }

    fn ops_record() -> impl Strategy<Value = Vec<u8>> {
        proptest::collection::vec(operand(), 1..4).prop_map(|ops| encode_ops(&ops).unwrap())
    }

    /// Any record: a base value or an operand list.
    fn record() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            stored_value().prop_map(|v| encode_value_unchecked(&v).unwrap()),
            Just(vec![ABSENT_FORMAT]),
            ops_record(),
        ]
    }

    fn op(etag: u64, t: i64, set: &[(&str, i64)], upsert: bool) -> MergeOperand {
        MergeOperand {
            new_etag: etag,
            updated_at_ms: t,
            expires_at_ms: None,
            set: set
                .iter()
                .map(|(k, v)| (k.to_string(), PropertyValue::Int64(*v)))
                .collect(),
            remove: BTreeSet::new(),
            upsert,
        }
    }

    fn base() -> StoredValue {
        StoredValue {
            flags: 0,
            etag: 1,
            created_at_ms: 10,
            updated_at_ms: 10,
            expires_at_ms: 0,
            properties: [("a".to_string(), PropertyValue::Int64(1))].into(),
        }
    }

    #[test]
    fn merge_onto_base() {
        let mut o = op(2, 20, &[("b", 2)], false);
        o.remove.insert("a".into());
        let v = apply(Some(base()), &[o]).unwrap();
        assert_eq!(v.etag, 2);
        assert_eq!(v.created_at_ms, 10);
        assert_eq!(v.updated_at_ms, 20);
        assert_eq!(
            v.properties,
            [("b".to_string(), PropertyValue::Int64(2))].into()
        );
    }

    #[test]
    fn merge_on_absent_is_noop_upsert_creates() {
        assert_eq!(apply(None, &[op(2, 20, &[("b", 2)], false)]), None);
        let v = apply(None, &[op(2, 20, &[("b", 2)], true)]).unwrap();
        assert_eq!(v.created_at_ms, 20);
    }

    #[test]
    fn expired_base_is_absent() {
        let mut b = base();
        b.expires_at_ms = 15;
        assert_eq!(apply(Some(b.clone()), &[op(2, 20, &[], false)]), None);
        let v = apply(Some(b), &[op(2, 20, &[("x", 1)], true)]).unwrap();
        assert_eq!(v.created_at_ms, 20);
        assert!(!v.properties.contains_key("a"));
    }

    #[test]
    fn ttl_extension_keeps_base_alive_for_later_operands() {
        let mut b = base();
        b.expires_at_ms = 15;
        let mut extend = op(2, 12, &[], false);
        extend.expires_at_ms = Some(100);
        let later = op(3, 20, &[("c", 3)], false);
        let v = apply(Some(b), &[extend, later]).unwrap();
        assert_eq!(v.etag, 3);
        assert_eq!(v.expires_at_ms, 100);
    }

    #[test]
    fn partial_merge_without_base_keeps_operands() {
        // Compaction without a base must not drop a non-upsert operand: a base may
        // exist in a lower level.
        let rec = encode_ops(&[op(2, 20, &[("b", 2)], false)]).unwrap();
        let merged = merge_records(None, &rec).unwrap();
        let full = merge_records(Some(&encode_value(&base())), &merged).unwrap();
        assert_eq!(resolve(&full).unwrap().unwrap().etag, 2);
    }

    fn encode_value(v: &StoredValue) -> Vec<u8> {
        crate::value::encode_value(v).unwrap()
    }

    proptest! {
        #[test]
        fn operand_record_roundtrip(ops in proptest::collection::vec(operand(), 0..4)) {
            let enc = encode_ops(&ops).unwrap();
            prop_assert_eq!(decode_record(&enc).unwrap(), Record::Ops(ops));
        }

        #[test]
        fn decode_never_panics(buf in proptest::collection::vec(any::<u8>(), 0..256)) {
            let _ = decode_record(&buf);
            let _ = merge_records(None, &buf);
        }

        /// SlateDB's contract: merge(merge(a, b), c) == merge(a, merge(b, c)).
        /// `a` may be a base value or operands; `b`, `c` are operand records.
        #[test]
        fn merge_is_associative(a in record(), b in ops_record(), c in ops_record()) {
            let ab = merge_records(Some(&a), &b).unwrap();
            let left = merge_records(Some(&ab), &c).unwrap();
            let bc = merge_records(Some(&b), &c).unwrap();
            let right = merge_records(Some(&a), &bc).unwrap();
            prop_assert_eq!(left, right);
        }

        /// Any split of the operand history into partial merges resolves to the
        /// same entity as applying every operand to the true base in order.
        #[test]
        fn partial_merges_match_sequential_apply(
            base in proptest::option::of(stored_value()),
            ops in proptest::collection::vec(operand(), 1..6),
            split in 0usize..6,
        ) {
            let split = split.min(ops.len());
            let want = apply(base.clone(), &ops);

            // Upper level: partial merge of the newest operands with no base visible.
            let mut upper: Option<Vec<u8>> = None;
            for o in &ops[split..] {
                let rec = encode_ops(std::slice::from_ref(o)).unwrap();
                upper = Some(merge_records(upper.as_deref(), &rec).unwrap());
            }
            // Lower level: base plus the oldest operands.
            let mut lower = base.map(|v| encode_value_unchecked(&v).unwrap());
            for o in &ops[..split] {
                let rec = encode_ops(std::slice::from_ref(o)).unwrap();
                lower = Some(merge_records(lower.as_deref(), &rec).unwrap());
            }
            let full = match upper {
                Some(u) => merge_records(lower.as_deref(), &u).unwrap(),
                None => lower.expect("split < len guarantees an operand somewhere"),
            };
            prop_assert_eq!(resolve(&full).unwrap(), want);
        }
    }
}
