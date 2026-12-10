//! Compaction and S3 garbage collection for one shard (spec FR-3.5).
//!
//! # Where compaction runs
//! By default a shard's `Db` runs SlateDB's compactor and garbage collector
//! in-process ([`ShardStoreConfig::embedded_compaction`]). A node started with
//! remote compaction turns both off, and a `cheaptable-compactor` process runs
//! them instead with [`run_shard_maintenance`]: the compactor coordinator
//! (with its worker) and the garbage collector, against the shard's S3 prefix.
//! The writer and the compactor never share state but the manifest: SlateDB
//! commits compaction output with a manifest compare-and-swap and fences a
//! stale compactor by `compactor_epoch`, as it fences a stale writer by
//! `writer_epoch` (FR-3.5 invariants 2 and 3).
//!
//! # TTL purge
//! Reads filter expired entities lazily ([`crate::store`]); [`TtlPurge`]
//! removes them physically during compaction. An expired entity becomes a
//! tombstone, or disappears when the compaction writes the last (oldest)
//! sorted run, where nothing older is left to shadow. The same holds for an
//! `Absent` record.
//!
//! Dropping an expired base is invisible to a later merge operand only if the
//! operand was written after the base expired (it then applies to an absent
//! entity either way). The node guarantees that: it never writes a merge
//! operand onto a live entity that has a TTL, but the merged entity as a full
//! value (`cheaptable-node` `ops::plan`). An entity is purged only once it
//! expired `grace` before the compaction's clock, which absorbs clock skew
//! between nodes and compactors, and only below SlateDB's retention sequence
//! (versions a reader snapshot still needs are kept).
//!
//! Records whose base is unknown (merge operands in a run that is not the
//! last) are kept: a base may still sit in an older run.
//!
//! [`ShardStoreConfig::embedded_compaction`]: crate::ShardStoreConfig::embedded_compaction

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use cheaptable_core::merge::resolve;
use slatedb::admin::AdminBuilder;
use slatedb::config::{
    CompactorOptions, GarbageCollectorDirectoryOptions, GarbageCollectorOptions,
};
use slatedb::object_store::ObjectStore;
use slatedb::{
    CompactionFilter, CompactionFilterDecision, CompactionFilterError, CompactionFilterSupplier,
    CompactionJobContext, RowEntry, ValueDeletable,
};
use tokio_util::sync::CancellationToken;

use crate::Result;
use crate::merge::CheapTableMergeOperator;

/// Reserved keys (the applied position) start with these bytes; never purged.
const RESERVED_PREFIX: &[u8] = b"\x00\x00";

/// Default clock-skew allowance before an expired entity is purged.
pub const DEFAULT_TTL_PURGE_GRACE: Duration = Duration::from_secs(60);

/// Counters shared by every filter a [`TtlPurge`] supplies.
#[derive(Debug, Default)]
pub struct PurgeStats {
    /// Expired entities turned into tombstones (an older run may hold a version).
    pub tombstoned: AtomicU64,
    /// Expired entities dropped from the last sorted run.
    pub dropped: AtomicU64,
}

/// Supplies the TTL purge compaction filter (module docs).
#[derive(Debug, Clone)]
pub struct TtlPurge {
    grace_ms: i64,
    stats: Arc<PurgeStats>,
}

impl TtlPurge {
    pub fn new(grace: Duration) -> Self {
        Self {
            grace_ms: grace.as_millis().min(i64::MAX as u128) as i64,
            stats: Arc::default(),
        }
    }

    pub fn stats(&self) -> Arc<PurgeStats> {
        Arc::clone(&self.stats)
    }
}

impl Default for TtlPurge {
    fn default() -> Self {
        Self::new(DEFAULT_TTL_PURGE_GRACE)
    }
}

#[async_trait]
impl CompactionFilterSupplier for TtlPurge {
    async fn create_compaction_filter(
        &self,
        ctx: &CompactionJobContext,
    ) -> std::result::Result<Box<dyn CompactionFilter>, CompactionFilterError> {
        Ok(Box::new(TtlPurgeFilter {
            cutoff_ms: ctx.compaction_clock_tick.saturating_sub(self.grace_ms),
            last_run: ctx.is_dest_last_run,
            min_seq: ctx.retention_min_seq,
            stats: Arc::clone(&self.stats),
        }))
    }
}

struct TtlPurgeFilter {
    /// Entities that expired at or before this time are purged.
    cutoff_ms: i64,
    last_run: bool,
    min_seq: Option<u64>,
    stats: Arc<PurgeStats>,
}

impl TtlPurgeFilter {
    fn decide(&self, e: &RowEntry) -> CompactionFilterDecision {
        use CompactionFilterDecision::{Drop, Keep, Modify};
        if self.min_seq.is_some_and(|m| e.seq >= m) || e.key.starts_with(RESERVED_PREFIX) {
            return Keep;
        }
        // A value record shadows everything older, so it resolves on its own;
        // merge operands do only where nothing older exists (the last run).
        let bytes = match &e.value {
            ValueDeletable::Value(b) => b,
            ValueDeletable::Merge(b) if self.last_run => b,
            _ => return Keep,
        };
        let gone = match resolve(bytes) {
            Ok(None) => true,
            Ok(Some(v)) => v.is_expired(self.cutoff_ms),
            Err(_) => false,
        };
        if !gone {
            Keep
        } else if self.last_run {
            self.stats.dropped.fetch_add(1, Ordering::Relaxed);
            Drop
        } else {
            self.stats.tombstoned.fetch_add(1, Ordering::Relaxed);
            Modify(ValueDeletable::Tombstone)
        }
    }
}

#[async_trait]
impl CompactionFilter for TtlPurgeFilter {
    async fn filter(
        &mut self,
        entry: &RowEntry,
    ) -> std::result::Result<CompactionFilterDecision, CompactionFilterError> {
        Ok(self.decide(entry))
    }

    async fn on_compaction_end(&mut self) -> std::result::Result<(), CompactionFilterError> {
        Ok(())
    }
}

/// Names of checkpoints CheapTable takes (backups) start with this.
pub const CHECKPOINT_NAME_PREFIX: &str = "ct-";

/// Whether checkpoint `c` keeps its shard's data from being deleted with the
/// table at `now_ms`: a CheapTable checkpoint (a backup) that has not
/// expired, or one that never expires (the pin a cloned table holds in its
/// source). SlateDB's own short-lived checkpoints (a compactor's, a reader's)
/// do not count.
pub fn is_pin(c: &slatedb::Checkpoint, now_ms: i64) -> bool {
    match c.expire_time {
        None => true,
        Some(t) => {
            c.name
                .as_deref()
                .is_some_and(|n| n.starts_with(CHECKPOINT_NAME_PREFIX))
                && t.timestamp_millis() > now_ms
        }
    }
}

/// How a remote compactor maintains one shard.
#[derive(Debug, Clone)]
pub struct MaintenanceConfig {
    pub compactor: CompactorOptions,
    /// How often the garbage collector scans the shard's S3 prefix.
    pub gc_interval: Duration,
    /// Unreferenced objects younger than this are kept (deferred GC, FR-3.5 invariant 4).
    pub gc_min_age: Duration,
    pub ttl_purge: TtlPurge,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            compactor: CompactorOptions::default(),
            gc_interval: Duration::from_secs(60),
            gc_min_age: Duration::from_secs(300),
            ttl_purge: TtlPurge::default(),
        }
    }
}

impl MaintenanceConfig {
    /// Garbage collection of every directory under the shard prefix.
    pub fn gc_options(&self) -> GarbageCollectorOptions {
        let dir = Some(GarbageCollectorDirectoryOptions {
            interval: Some(self.gc_interval),
            min_age: self.gc_min_age,
            dry_run: false,
        });
        GarbageCollectorOptions {
            manifest_options: dir,
            wal_options: dir,
            wal_fence_options: dir,
            compacted_options: dir,
            compactions_options: dir,
            ..GarbageCollectorOptions::default()
        }
    }
}

/// SlateDB admin handle for the shard at `prefix`, with CheapTable's merge
/// operator and TTL purge filter.
pub fn shard_admin(
    object_store: Arc<dyn ObjectStore>,
    prefix: &str,
    ttl_purge: &TtlPurge,
) -> slatedb::admin::Admin {
    AdminBuilder::new(prefix.trim_end_matches('/').to_owned(), object_store)
        .with_merge_operator(Arc::new(CheapTableMergeOperator))
        .with_compaction_filter_supplier(Arc::new(ttl_purge.clone()))
        .build()
}

/// Runs the compactor (coordinator and worker) and the garbage collector for
/// the shard at `prefix` until `cancel` fires or one of them fails. A
/// compactor that another one fenced (a newer `compactor_epoch`) returns an
/// error: the caller decides whether it still owns the shard.
pub async fn run_shard_maintenance(
    object_store: Arc<dyn ObjectStore>,
    prefix: &str,
    cfg: &MaintenanceConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let admin = shard_admin(object_store, prefix, &cfg.ttl_purge);
    // Either one stopping stops the other.
    let stop = cancel.child_token();
    let compactor = async {
        let r = admin
            .run_compactor_with_options(stop.clone(), cfg.compactor.clone())
            .await;
        stop.cancel();
        r
    };
    let gc = async {
        let r = admin
            .run_gc_with_options(stop.clone(), cfg.gc_options())
            .await;
        stop.cancel();
        r
    };
    let (c, g) = tokio::join!(compactor, gc);
    c?;
    g?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use cheaptable_core::merge::{MergeOperand, encode_ops};
    use cheaptable_core::value::{StoredValue, encode_value};

    fn filter(last_run: bool, min_seq: Option<u64>) -> TtlPurgeFilter {
        TtlPurgeFilter {
            cutoff_ms: 1_000,
            last_run,
            min_seq,
            stats: Arc::default(),
        }
    }

    fn value(expires_at_ms: i64) -> Bytes {
        encode_value(&StoredValue {
            flags: 0,
            etag: 1,
            created_at_ms: 1,
            updated_at_ms: 1,
            expires_at_ms,
            properties: Default::default(),
        })
        .unwrap()
        .into()
    }

    fn entry(value: ValueDeletable, seq: u64) -> RowEntry {
        RowEntry {
            key: Bytes::from_static(b"k\x00\x01r\x00\x01"),
            value,
            seq,
            create_ts: None,
            expire_ts: None,
        }
    }

    fn ops(upsert: bool, expires_at_ms: Option<i64>) -> Bytes {
        encode_ops(&[MergeOperand {
            new_etag: 2,
            updated_at_ms: 5,
            expires_at_ms,
            set: Default::default(),
            remove: Default::default(),
            upsert,
        }])
        .unwrap()
        .into()
    }

    #[test]
    fn expired_values_become_tombstones_or_drop() {
        use CompactionFilterDecision::*;
        let mid = filter(false, None);
        let last = filter(true, None);
        let expired = entry(ValueDeletable::Value(value(900)), 1);
        assert_eq!(mid.decide(&expired), Modify(ValueDeletable::Tombstone));
        assert_eq!(last.decide(&expired), Drop);
        // Live, no TTL, or expired after the cutoff: kept.
        for exp in [0, 1_001, 5_000] {
            assert_eq!(
                last.decide(&entry(ValueDeletable::Value(value(exp)), 1)),
                Keep
            );
        }
        assert_eq!(mid.stats.tombstoned.load(Ordering::Relaxed), 1);
        assert_eq!(last.stats.dropped.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn merge_operands_purge_only_in_the_last_run() {
        use CompactionFilterDecision::*;
        // A non-upsert operand without a base resolves to nothing.
        let e = entry(ValueDeletable::Merge(ops(false, None)), 1);
        assert_eq!(filter(false, None).decide(&e), Keep);
        assert_eq!(filter(true, None).decide(&e), Drop);
        // An upsert operand creates a live entity.
        let e = entry(ValueDeletable::Merge(ops(true, None)), 1);
        assert_eq!(filter(true, None).decide(&e), Keep);
        let e = entry(ValueDeletable::Merge(ops(true, Some(900))), 1);
        assert_eq!(filter(true, None).decide(&e), Drop);
    }

    #[test]
    fn protected_reserved_and_tombstones_are_kept() {
        use CompactionFilterDecision::*;
        let expired = entry(ValueDeletable::Value(value(900)), 10);
        assert_eq!(filter(true, Some(10)).decide(&expired), Keep);
        assert_eq!(filter(true, Some(11)).decide(&expired), Drop);
        let mut reserved = expired.clone();
        reserved.key = Bytes::from_static(crate::store::APPLIED_POSITION_KEY);
        assert_eq!(filter(true, None).decide(&reserved), Keep);
        assert_eq!(
            filter(true, None).decide(&entry(ValueDeletable::Tombstone, 1)),
            Keep
        );
        let garbage = entry(ValueDeletable::Value(Bytes::from_static(b"\xff")), 1);
        assert_eq!(filter(true, None).decide(&garbage), Keep);
    }
}

/// What a shard holds in S3, from its latest manifest.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardStorage {
    /// Live SSTs (L0 plus sorted runs), estimated from their index offsets.
    /// Excludes the WAL and objects the garbage collector has yet to delete.
    pub sst_bytes: u64,
    pub l0_ssts: u32,
    pub sorted_runs: u32,
}

/// Reads the shard's manifest; `None` when the shard was never opened.
pub async fn shard_storage(
    object_store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> Result<Option<ShardStorage>> {
    let admin = AdminBuilder::new(prefix.trim_end_matches('/').to_owned(), object_store).build();
    let Some(m) = admin.read_manifest(None).await? else {
        return Ok(None);
    };
    let l0: u64 = m.l0().iter().map(|s| s.estimate_size()).sum();
    let runs: u64 = m.compacted().iter().map(|r| r.estimate_size()).sum();
    Ok(Some(ShardStorage {
        sst_bytes: l0 + runs,
        l0_ssts: m.l0().len() as u32,
        sorted_runs: m.compacted().len() as u32,
    }))
}
