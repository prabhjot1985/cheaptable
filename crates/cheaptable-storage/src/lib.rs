//! Cold-path storage engine wrapper (spec FR-3, §10.2).
//!
//! * [`batch`] – WAL frame payload codec: one batch of [`Mutation`]s per frame
//! * [`store`] – [`ShardStore`]: per-shard `slatedb::Db` lifecycle (SlateDB WAL off,
//!   FR-3.1), WAL-ordered batch apply, lazy TTL reads, range queries, idle parking
//! * [`merge`] – `CheapTableMergeOperator` wiring for SlateDB
//! * [`cache`] – node-wide `FoyerCache` / hybrid RAM+NVMe cache (FR-3.6), S3 store
//! * [`compaction`] – TTL purge compaction filter, remote compactor + GC per shard (FR-3.5)

pub mod batch;
pub mod cache;
pub mod compaction;
mod error;
pub mod merge;
pub mod store;

pub use batch::{decode_batch, encode_batch};
pub use cache::{CacheConfig, DiskCacheConfig, S3Config, build_db_cache, s3_object_store};
pub use compaction::{
    MaintenanceConfig, ShardStorage, TtlPurge, run_shard_maintenance, shard_storage,
};
pub use error::{Result, StorageError};
pub use merge::CheapTableMergeOperator;
pub use store::{Mutation, Page, Position, ShardState, ShardStore, ShardStoreConfig};

/// S3 layout for a shard: `tenants/<tenant>/tables/<table_id>/shards/<shard_id>/` (spec §8.2).
pub fn shard_prefix(tenant_id: &str, table_id: &str, shard_id: u32) -> String {
    format!("tenants/{tenant_id}/tables/{table_id}/shards/{shard_id}/")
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
