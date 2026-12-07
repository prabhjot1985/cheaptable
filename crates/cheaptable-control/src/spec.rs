//! `CreateTable` / `UpdateTable` validation and record ↔ proto conversion
//! (spec §6.1, §9 scope note).

use std::collections::BTreeMap;

use cheaptable_core::shard::MAX_SHARDS;
use cheaptable_meta::{
    BackupTier, DurabilityMode, ShardRecord, TableRecord, TableStatus, WalSync, valid_segment,
};
use cheaptable_proto::v1 as pb;

use crate::error::{ControlError, Result};

pub const DEFAULT_HA_SHARDS: u32 = 3;
pub const DEFAULT_NON_HA_SHARDS: u32 = 1;
pub const DEFAULT_IDLE_PARK_SEC: u64 = 300;
/// The only retention accepted before M6.
pub const DEFAULT_PITR_DAYS: u32 = 7;
const MAX_TAGS: usize = 50;

/// A validated `CreateTableRequest` with defaults filled in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTable {
    pub tenant_id: String,
    pub table_name: String,
    pub durability_mode: DurabilityMode,
    pub non_ha_wal_sync: Option<WalSync>,
    pub shard_count: u32,
    pub default_ttl_sec: u64,
    pub idle_park_after_seconds: u64,
    pub tags: BTreeMap<String, String>,
    pub if_not_exists: bool,
}

/// `^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`
pub fn valid_table_name(name: &str) -> bool {
    let b = name.as_bytes();
    !b.is_empty()
        && b.len() <= 64
        && b[0].is_ascii_alphanumeric()
        && b.iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'_' || *c == b'-')
}

pub fn tenant_id(t: Option<&pb::TenantContext>) -> Result<String> {
    let id = t.map(|t| t.tenant_id.as_str()).unwrap_or_default();
    if !valid_segment(id) {
        return Err(ControlError::Invalid(format!(
            "tenant id {id:?} is missing or invalid"
        )));
    }
    Ok(id.to_owned())
}

pub fn table_name(name: &str) -> Result<String> {
    if !valid_table_name(name) {
        return Err(ControlError::Invalid(format!(
            "table name {name:?} must match ^[a-zA-Z0-9][a-zA-Z0-9_-]{{0,63}}$"
        )));
    }
    Ok(name.to_owned())
}

fn validate_tags(
    tags: &std::collections::HashMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    if tags.len() > MAX_TAGS {
        return Err(ControlError::Invalid(format!("at most {MAX_TAGS} tags")));
    }
    for (k, v) in tags {
        if k.is_empty() || k.len() > 128 || v.len() > 256 {
            return Err(ControlError::Invalid(format!(
                "tag {k:?}: keys are 1-128 bytes, values at most 256"
            )));
        }
    }
    Ok(tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
}

/// Backups and PITR are post-MVP (spec §9): only the defaults are accepted.
fn check_backup(tier: pb::BackupTier, pitr_days: u32) -> Result<()> {
    if tier == pb::BackupTier::PremiumPitr {
        return Err(ControlError::Unimplemented(
            "PREMIUM_PITR arrives with backups in M6".into(),
        ));
    }
    if pitr_days != 0 && pitr_days != DEFAULT_PITR_DAYS {
        return Err(ControlError::Invalid(format!(
            "pitr_retention_days must be {DEFAULT_PITR_DAYS} until PITR ships (M6)"
        )));
    }
    Ok(())
}

pub fn validate_create(r: &pb::CreateTableRequest) -> Result<NewTable> {
    let tenant_id = tenant_id(r.tenant.as_ref())?;
    let table_name = table_name(&r.table_name)?;
    let durability_mode = match r.durability_mode() {
        pb::DurabilityMode::HaMultiAz | pb::DurabilityMode::Unspecified => {
            DurabilityMode::HaMultiAz
        }
        pb::DurabilityMode::NonHaSingleNode => DurabilityMode::NonHaSingleNode,
    };
    let non_ha_wal_sync = match (durability_mode, r.non_ha_wal_sync()) {
        (DurabilityMode::HaMultiAz, pb::NonHaWalSync::Unspecified) => None,
        (DurabilityMode::HaMultiAz, _) => {
            return Err(ControlError::Invalid(
                "non_ha_wal_sync applies only to NON_HA_SINGLE_NODE tables".into(),
            ));
        }
        (_, pb::NonHaWalSync::Fsync | pb::NonHaWalSync::Unspecified) => Some(WalSync::Fsync),
        (_, pb::NonHaWalSync::Buffered) => Some(WalSync::Buffered),
    };
    let shard_count = match (r.shard_count, durability_mode) {
        (0, DurabilityMode::HaMultiAz) => DEFAULT_HA_SHARDS,
        (0, DurabilityMode::NonHaSingleNode) => DEFAULT_NON_HA_SHARDS,
        (n, _) if n <= MAX_SHARDS => n,
        (n, _) => {
            return Err(ControlError::Invalid(format!(
                "shard_count {n} must be in 1..={MAX_SHARDS}"
            )));
        }
    };
    check_backup(r.backup_tier(), r.pitr_retention_days)?;
    if r.pitr_crr_region.is_some() {
        return Err(ControlError::Unimplemented(
            "pitr_crr_region arrives with PITR in M6".into(),
        ));
    }
    Ok(NewTable {
        tenant_id,
        table_name,
        durability_mode,
        non_ha_wal_sync,
        shard_count,
        default_ttl_sec: r.default_ttl_seconds,
        idle_park_after_seconds: if r.idle_park_after_seconds == 0 {
            DEFAULT_IDLE_PARK_SEC
        } else {
            r.idle_park_after_seconds
        },
        tags: validate_tags(&r.tags)?,
        if_not_exists: r.if_not_exists,
    })
}

/// `if_not_exists` on an existing table: same durability mode and shard count?
pub fn mismatch(existing: &TableRecord, new: &NewTable) -> Option<String> {
    if existing.durability_mode != new.durability_mode {
        return Some(format!(
            "durability_mode is {:?}, requested {:?}",
            existing.durability_mode, new.durability_mode
        ));
    }
    if existing.shard_count != new.shard_count {
        return Some(format!(
            "shard_count is {}, requested {}",
            existing.shard_count, new.shard_count
        ));
    }
    None
}

/// Applies an `UpdateTableRequest`; whether anything changed.
pub fn apply_update(t: &mut TableRecord, r: &pb::UpdateTableRequest) -> Result<bool> {
    if let Some(tier) = r.backup_tier {
        let tier = pb::BackupTier::try_from(tier)
            .map_err(|_| ControlError::Invalid(format!("unknown backup_tier {tier}")))?;
        check_backup(tier, r.pitr_retention_days.unwrap_or(0))?;
    } else if let Some(d) = r.pitr_retention_days {
        check_backup(pb::BackupTier::StandardSnapshots, d)?;
    }
    let before = t.clone();
    if let Some(ttl) = r.default_ttl_sec {
        t.default_ttl_sec = ttl;
    }
    if let Some(idle) = r.idle_park_after_seconds {
        t.idle_park_after_seconds = if idle == 0 {
            DEFAULT_IDLE_PARK_SEC
        } else {
            idle
        };
    }
    if !r.tags.is_empty() {
        t.tags = validate_tags(&r.tags)?;
    }
    Ok(*t != before)
}

fn mode_pb(m: DurabilityMode) -> pb::DurabilityMode {
    match m {
        DurabilityMode::HaMultiAz => pb::DurabilityMode::HaMultiAz,
        DurabilityMode::NonHaSingleNode => pb::DurabilityMode::NonHaSingleNode,
    }
}

pub fn table_pb(t: &TableRecord) -> pb::TableMetadata {
    pb::TableMetadata {
        tenant_id: t.tenant_id.clone(),
        table_name: t.table_name.clone(),
        table_id: t.table_id.clone(),
        durability_mode: mode_pb(t.durability_mode) as i32,
        non_ha_wal_sync: match t.non_ha_wal_sync {
            None => pb::NonHaWalSync::Unspecified,
            Some(WalSync::Fsync) => pb::NonHaWalSync::Fsync,
            Some(WalSync::Buffered) => pb::NonHaWalSync::Buffered,
        } as i32,
        backup_tier: match t.backup_tier {
            BackupTier::StandardSnapshots => pb::BackupTier::StandardSnapshots,
            BackupTier::PremiumPitr => pb::BackupTier::PremiumPitr,
        } as i32,
        pitr_retention_days: t.pitr_retention_days,
        shard_count: t.shard_count,
        status: match t.status {
            TableStatus::Creating => pb::TableStatus::Creating,
            TableStatus::Active => pb::TableStatus::Active,
            TableStatus::Deleting => pb::TableStatus::Deleting,
            TableStatus::Failed => pb::TableStatus::Failed,
        } as i32,
        s3_prefix: t.s3_prefix.clone(),
        default_ttl_sec: t.default_ttl_sec,
        idle_park_after_seconds: t.idle_park_after_seconds,
        tags: t.tags.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        created_at_ms: t.created_at_ms,
        updated_at_ms: t.updated_at_ms,
        error: t.error.clone().unwrap_or_default(),
    }
}

pub fn shard_pb(s: &ShardRecord, primary_grpc_addr: &str) -> pb::ShardAssignment {
    pb::ShardAssignment {
        table_id: s.table_id.clone(),
        shard_id: s.shard_id,
        epoch: s.epoch,
        hash_start: s.hash_start,
        hash_end: s.hash_end,
        ha_mode: mode_pb(s.ha_mode) as i32,
        primary_node_id: s.primary_node_id.clone(),
        replicas: s.replicas.clone(),
        state: s.state.as_str().to_owned(),
        flushed_lsn: s.flushed_lsn,
        primary_grpc_addr: primary_grpc_addr.to_owned(),
        handoff_from: s.handoff_from.clone().unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req() -> pb::CreateTableRequest {
        pb::CreateTableRequest {
            tenant: Some(pb::TenantContext {
                tenant_id: "acme".into(),
                ..Default::default()
            }),
            table_name: "iot_telemetry_v1".into(),
            ..Default::default()
        }
    }

    #[test]
    fn names() {
        for ok in ["a", "A9", "iot_telemetry-v1", &"x".repeat(64)] {
            assert!(valid_table_name(ok), "{ok}");
        }
        for bad in ["", "_a", "-a", "a b", "a/b", "é", &"x".repeat(65)] {
            assert!(!valid_table_name(bad), "{bad}");
        }
    }

    #[test]
    fn defaults() {
        let t = validate_create(&req()).unwrap();
        assert_eq!(t.durability_mode, DurabilityMode::HaMultiAz);
        assert_eq!(t.shard_count, DEFAULT_HA_SHARDS);
        assert_eq!(t.non_ha_wal_sync, None);
        assert_eq!(t.idle_park_after_seconds, DEFAULT_IDLE_PARK_SEC);

        let mut r = req();
        r.durability_mode = pb::DurabilityMode::NonHaSingleNode as i32;
        let t = validate_create(&r).unwrap();
        assert_eq!(t.shard_count, 1);
        assert_eq!(t.non_ha_wal_sync, Some(WalSync::Fsync));
        r.non_ha_wal_sync = pb::NonHaWalSync::Buffered as i32;
        assert_eq!(
            validate_create(&r).unwrap().non_ha_wal_sync,
            Some(WalSync::Buffered)
        );
    }

    #[test]
    fn rejects() {
        let bad = |f: &dyn Fn(&mut pb::CreateTableRequest)| {
            let mut r = req();
            f(&mut r);
            validate_create(&r).unwrap_err()
        };
        assert!(matches!(
            bad(&|r| r.non_ha_wal_sync = pb::NonHaWalSync::Fsync as i32),
            ControlError::Invalid(_)
        ));
        assert!(matches!(
            bad(&|r| r.shard_count = 1025),
            ControlError::Invalid(_)
        ));
        assert!(matches!(
            bad(&|r| r.table_name = "_x".into()),
            ControlError::Invalid(_)
        ));
        assert!(matches!(
            bad(&|r| r.tenant = None),
            ControlError::Invalid(_)
        ));
        assert!(matches!(
            bad(&|r| r.backup_tier = pb::BackupTier::PremiumPitr as i32),
            ControlError::Unimplemented(_)
        ));
        assert!(matches!(
            bad(&|r| r.pitr_retention_days = 3),
            ControlError::Invalid(_)
        ));
        assert!(matches!(
            bad(&|r| r.pitr_crr_region = Some("us-east-2".into())),
            ControlError::Unimplemented(_)
        ));
        // The default retention is accepted.
        let mut r = req();
        r.pitr_retention_days = 7;
        r.backup_tier = pb::BackupTier::StandardSnapshots as i32;
        validate_create(&r).unwrap();
    }
}
