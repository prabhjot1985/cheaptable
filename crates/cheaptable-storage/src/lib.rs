//! Cold-path storage engine wrapper (spec FR-3, §10.2).
//!
//! TODO(M1): open `slatedb::Db` per shard against an S3 `ObjectStore`,
//! disable SlateDB's native WAL (FR-3.1), configure `FoyerCache` (FR-3.6),
//! wire `CheapTableMergeOperator`, idle parking (FR-3.7).
//! TODO(M3): `EpochClaim` MANIFEST fencing on open (FR-3.3, FR-4.3).

use std::time::Duration;

/// S3 layout for a shard: `tenants/<tenant>/tables/<table_id>/shards/<shard_id>/` (spec §8.2).
pub fn shard_prefix(tenant_id: &str, table_id: &str, shard_id: u32) -> String {
    format!("tenants/{tenant_id}/tables/{table_id}/shards/{shard_id}/")
}

#[derive(Debug, Clone)]
pub struct ShardStoreConfig {
    pub memtable_flush_bytes: usize,
    pub memtable_flush_age: Duration,
    pub idle_park_after: Duration,
}

impl Default for ShardStoreConfig {
    fn default() -> Self {
        Self {
            memtable_flush_bytes: 32 * 1024 * 1024,
            memtable_flush_age: Duration::from_secs(30),
            idle_park_after: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardState {
    Parked,
    Open,
    Fenced,
}

/// Handle to one shard's embedded SlateDB instance.
pub struct ShardStore {
    pub prefix: String,
    pub epoch: u64,
    pub config: ShardStoreConfig,
    pub state: ShardState,
    db: Option<slatedb::Db>,
}

impl ShardStore {
    pub fn new(prefix: String, epoch: u64, config: ShardStoreConfig) -> Self {
        Self {
            prefix,
            epoch,
            config,
            state: ShardState::Parked,
            db: None,
        }
    }

    pub fn is_open(&self) -> bool {
        self.db.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_layout() {
        assert_eq!(
            shard_prefix("t1", "tbl", 4),
            "tenants/t1/tables/tbl/shards/4/"
        );
    }
}
