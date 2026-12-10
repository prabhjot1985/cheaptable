//! `cheaptable-compactor`: remote compaction and S3 garbage collection (spec
//! FR-3.5, §6.2).
//!
//! # Shards
//! Nodes started with `--remote-compaction` run no compactor or garbage
//! collector of their own. Compactor processes (Spot capacity) share that
//! work through etcd: each one holds a lease and claims shards under it
//! (`compactors/shards/<table_id>/<shard_id>`, created only if absent), up to
//! `max_shards`, and for each claim runs SlateDB's compactor coordinator with
//! its worker and the garbage collector against the shard's S3 prefix
//! ([`cheaptable_storage::run_shard_maintenance`]). A compactor that dies
//! loses its lease and with it its claims; another one picks the shards up.
//! SlateDB's `compactor_epoch` fences a compactor that kept running past its
//! claim, and manifest compare-and-swap keeps every L0 a writer flushed in the
//! meantime.
//!
//! A shard is maintained until its record is gone, `DELETING` included: a
//! node closing a deleted table's shard flushes once more, and with
//! `l0_max_ssts` L0s that flush waits for a compaction.
//!
//! # Deleted tables
//! When a table is deleted (or its creation failed), the controller queues
//! its S3 prefix under `gc/<table_id>` once every node released its shards.
//! Once no compactor still maintains one of its shards, a compactor claims the record (`compactors/gc/<table_id>`), waits out
//! `table_gc_grace` after the deletion, and then, per shard:
//! * if a checkpoint pins the shard (a live backup, or a table cloned from
//!   it; [`cheaptable_storage::compaction::is_pin`]), keeps the shard and lets SlateDB's garbage collector drop only
//!   what nothing references; the record stays and is retried later;
//! * otherwise deletes the shard with `Admin::delete_db`, which also releases
//!   the checkpoints a cloned shard holds in its source.
//!
//! When no shard is pinned any more it deletes everything left under the
//! prefix (epoch claims, archives) and then the record.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cheaptable_meta::{CompactorClaim, GcRecord, MetaError, MetaStore, ShardRecord, now_ms};
use cheaptable_storage::compaction::{is_pin, shard_admin};
use cheaptable_storage::{MaintenanceConfig, run_shard_maintenance, shard_prefix};
use futures::{StreamExt, TryStreamExt};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::path::Path as ObjectPath;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub mod metrics;

#[derive(Debug, Clone)]
pub struct CompactorConfig {
    pub compactor_id: String,
    /// Most shards this compactor maintains at once.
    pub max_shards: usize,
    /// Lease on this compactor's claims.
    pub lease_ttl: Duration,
    /// How often etcd is scanned for shards to claim and tables to delete.
    pub scan_interval: Duration,
    /// After a shard's maintenance stopped on an error, wait this long before
    /// claiming it again.
    pub retry_after: Duration,
    /// Time after a table's deletion before its prefix is deleted.
    pub table_gc_grace: Duration,
    /// A table whose shards are still pinned by checkpoints is retried after this.
    pub pinned_retry: Duration,
    pub maintenance: MaintenanceConfig,
}

impl CompactorConfig {
    pub fn new(compactor_id: impl Into<String>) -> Self {
        Self {
            compactor_id: compactor_id.into(),
            max_shards: 64,
            lease_ttl: Duration::from_secs(10),
            scan_interval: Duration::from_secs(2),
            retry_after: Duration::from_secs(10),
            table_gc_grace: Duration::from_secs(60),
            pinned_retry: Duration::from_secs(600),
            maintenance: MaintenanceConfig::default(),
        }
    }
}

type ShardKey = (String, u32);

struct Running {
    cancel: CancellationToken,
    task: JoinHandle<cheaptable_storage::Result<()>>,
    claim_key: String,
}

/// One compactor process. [`Compactor::run`] until cancelled.
pub struct Compactor {
    meta: MetaStore,
    store: Arc<dyn ObjectStore>,
    cfg: CompactorConfig,
    running: HashMap<ShardKey, Running>,
    /// Shards whose maintenance failed, and when they may be claimed again.
    backoff: HashMap<ShardKey, Instant>,
    /// Tables whose prefix is pinned, and when to look again.
    gc_backoff: HashMap<String, Instant>,
}

impl Compactor {
    pub fn new(meta: MetaStore, store: Arc<dyn ObjectStore>, cfg: CompactorConfig) -> Self {
        Self {
            meta,
            store,
            cfg,
            running: HashMap::new(),
            backoff: HashMap::new(),
            gc_backoff: HashMap::new(),
        }
    }

    /// Claims and maintains shards until `cancel` fires. Losing the lease
    /// (etcd unreachable) stops every shard and starts over with a new one.
    pub async fn run(mut self, cancel: CancellationToken) -> anyhow::Result<()> {
        while !cancel.is_cancelled() {
            let lease = match self.meta.grant_lease(self.cfg.lease_ttl).await {
                Ok(l) => l,
                Err(e) => {
                    tracing::warn!(error = %e, "cannot get a lease from etcd; retrying");
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = tokio::time::sleep(self.cfg.scan_interval) => continue,
                    }
                }
            };
            let lost = self.with_lease(lease, &cancel).await;
            self.stop_all().await;
            let _ = self.meta.revoke_lease(lease).await;
            if let Some(e) = lost {
                tracing::warn!(error = %e, "compactor lease lost; released every shard");
            }
        }
        Ok(())
    }

    /// Runs scans under `lease` until it is lost (returns why) or `cancel`.
    async fn with_lease(&mut self, lease: i64, cancel: &CancellationToken) -> Option<MetaError> {
        let keeper = {
            let meta = self.meta.clone();
            let every = (self.cfg.lease_ttl / 3).max(Duration::from_millis(100));
            async move { meta.keep_alive(lease, every).await }
        };
        tokio::pin!(keeper);
        let mut tick = tokio::time::interval(self.cfg.scan_interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return None,
                e = &mut keeper => return Some(e),
                _ = tick.tick() => {}
            }
            if let Err(e) = self.scan_shards(lease).await {
                tracing::warn!(error = %e, "shard scan failed");
            }
            if let Err(e) = self.scan_gc(lease).await {
                tracing::warn!(error = %e, "table GC scan failed");
            }
        }
    }

    async fn stop_all(&mut self) {
        for (_, r) in self.running.drain() {
            r.cancel.cancel();
            let _ = r.task.await;
            let _ = self.meta.delete(&r.claim_key).await;
        }
        metrics::SHARDS_CLAIMED.set(0);
    }

    fn claim(&self) -> CompactorClaim {
        CompactorClaim {
            compactor_id: self.cfg.compactor_id.clone(),
            claimed_at_ms: now_ms(),
        }
    }

    /// Reaps finished shard tasks, lets go of shards that went away, and
    /// claims unowned ones up to `max_shards`.
    async fn scan_shards(&mut self, lease: i64) -> Result<(), MetaError> {
        let keys = self.meta.keys().clone();
        let shards: BTreeMap<ShardKey, ShardRecord> = self
            .meta
            .list::<ShardRecord>(&keys.shards())
            .await?
            .into_iter()
            .map(|v| ((v.value.table_id.clone(), v.value.shard_id), v.value))
            .collect();

        // Finished on their own: an S3 error, or fenced by another compactor.
        let done: Vec<ShardKey> = self
            .running
            .iter()
            .filter(|(_, r)| r.task.is_finished())
            .map(|(k, _)| k.clone())
            .collect();
        for k in done {
            let r = self.running.remove(&k).expect("listed");
            match r.task.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(table_id = %k.0, shard = k.1, error = %e,
                        "shard maintenance stopped; releasing it for a while");
                    metrics::MAINTENANCE_ERRORS.inc();
                }
                Err(e) => tracing::error!(table_id = %k.0, shard = k.1, error = %e, "task failed"),
            }
            self.backoff
                .insert(k, Instant::now() + self.cfg.retry_after);
            let _ = self.meta.delete(&r.claim_key).await;
        }

        // Gone: stop. A `DELETING` shard is still maintained until every node
        // released it (then the controller deletes its record): a node closing
        // it flushes, and at `l0_max_ssts` that flush waits for a compaction.
        let gone: Vec<ShardKey> = self
            .running
            .keys()
            .filter(|k| !shards.contains_key(*k))
            .cloned()
            .collect();
        for k in gone {
            let r = self.running.remove(&k).expect("listed");
            r.cancel.cancel();
            let _ = r.task.await;
            let _ = self.meta.delete(&r.claim_key).await;
            tracing::info!(table_id = %k.0, shard = k.1, "shard gone; stopped maintaining it");
        }

        let now = Instant::now();
        self.backoff.retain(|_, until| *until > now);
        let claimed: std::collections::HashSet<String> = self
            .meta
            .list::<CompactorClaim>(&format!("{}shards/", keys.compactors()))
            .await?
            .into_iter()
            .map(|v| v.key)
            .collect();
        for (k, s) in &shards {
            if self.running.len() >= self.cfg.max_shards {
                break;
            }
            if self.running.contains_key(k) || self.backoff.contains_key(k) {
                continue;
            }
            let claim_key = keys.compactor_shard(&k.0, k.1);
            if claimed.contains(&claim_key) {
                continue;
            }
            let won = self
                .meta
                .txn()
                .when_absent(&claim_key)
                .put_leased(&claim_key, &self.claim(), lease)
                .commit()
                .await?;
            if !won {
                continue;
            }
            let prefix = shard_prefix(&s.tenant_id, &s.table_id, s.shard_id);
            let cancel = CancellationToken::new();
            let task = tokio::spawn({
                let (store, cfg, cancel) = (
                    Arc::clone(&self.store),
                    self.cfg.maintenance.clone(),
                    cancel.clone(),
                );
                async move { run_shard_maintenance(store, &prefix, &cfg, cancel).await }
            });
            tracing::info!(table_id = %k.0, shard = k.1, "maintaining shard");
            self.running.insert(
                k.clone(),
                Running {
                    cancel,
                    task,
                    claim_key,
                },
            );
        }
        metrics::SHARDS_CLAIMED.set(self.running.len() as i64);
        Ok(())
    }

    /// Deletes the S3 prefixes of deleted tables (module docs).
    async fn scan_gc(&mut self, lease: i64) -> Result<(), MetaError> {
        let keys = self.meta.keys().clone();
        let queue = self.meta.list::<GcRecord>(&keys.gc_queue()).await?;
        metrics::GC_QUEUE.set(queue.len() as i64);
        let now = Instant::now();
        self.gc_backoff.retain(|_, until| *until > now);
        let grace_ms = self.cfg.table_gc_grace.as_millis() as i64;
        for rec in queue {
            let g = &rec.value;
            if now_ms() < g.deleted_at_ms.saturating_add(grace_ms)
                || self.gc_backoff.contains_key(&g.table_id)
            {
                continue;
            }
            // A compactor (this one or another) still maintaining one of the
            // table's shards would write into the prefix being deleted; its
            // next scan finds the shard gone and drops the claim.
            let maintained = format!("{}shards/{}/", keys.compactors(), g.table_id);
            if !self
                .meta
                .list::<CompactorClaim>(&maintained)
                .await?
                .is_empty()
            {
                continue;
            }
            let claim_key = keys.compactor_gc(&g.table_id);
            let won = self
                .meta
                .txn()
                .when_absent(&claim_key)
                .put_leased(&claim_key, &self.claim(), lease)
                .commit()
                .await?;
            if !won {
                continue;
            }
            let r = delete_table_prefix(&self.store, &g.s3_prefix, &self.cfg.maintenance).await;
            match r {
                Ok(GcOutcome::Deleted { objects }) => {
                    // Only the record we read: a table re-created under the
                    // same id is impossible (UUIDv7), but be exact anyway.
                    let _ = self
                        .meta
                        .txn()
                        .when_unchanged(&rec.key, rec.mod_revision)
                        .delete(&rec.key)
                        .commit()
                        .await?;
                    metrics::GC_TABLES_DELETED.inc();
                    metrics::GC_OBJECTS_DELETED.inc_by(objects as u64);
                    tracing::info!(tenant = %g.tenant_id, table = %g.table_name,
                        table_id = %g.table_id, objects, "deleted table data from S3");
                }
                Ok(GcOutcome::Pinned { shards }) => {
                    tracing::info!(table_id = %g.table_id, ?shards,
                        "table data pinned by live checkpoints; keeping it");
                    self.gc_backoff
                        .insert(g.table_id.clone(), now + self.cfg.pinned_retry);
                }
                Err(e) => {
                    tracing::warn!(table_id = %g.table_id, error = %e, "table GC failed; will retry");
                    metrics::MAINTENANCE_ERRORS.inc();
                    self.gc_backoff
                        .insert(g.table_id.clone(), now + self.cfg.retry_after);
                }
            }
            let _ = self.meta.delete(&claim_key).await;
        }
        Ok(())
    }
}

/// What [`delete_table_prefix`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GcOutcome {
    /// Everything under the prefix is gone.
    Deleted { objects: usize },
    /// These shards hold live checkpoints and were kept.
    Pinned { shards: Vec<String> },
}

/// Deletes a table's S3 prefix unless live checkpoints pin a shard (module docs).
pub async fn delete_table_prefix(
    store: &Arc<dyn ObjectStore>,
    table_prefix: &str,
    cfg: &MaintenanceConfig,
) -> anyhow::Result<GcOutcome> {
    let base = table_prefix.trim_end_matches('/');
    let shards_dir = ObjectPath::from(format!("{base}/shards"));
    let listing = store.list_with_delimiter(Some(&shards_dir)).await?;
    let now_ms = now_ms();
    let mut pinned = vec![];
    let mut objects = 0;
    for dir in listing.common_prefixes {
        let prefix = dir.to_string();
        let manifests = ObjectPath::from(format!("{prefix}/manifest"));
        let has_manifest = store.list(Some(&manifests)).next().await.is_some();
        if !has_manifest {
            continue;
        }
        let admin = shard_admin(Arc::clone(store), &prefix, &cfg.ttl_purge);
        let live = admin
            .list_checkpoints(None)
            .await?
            .into_iter()
            .any(|c| is_pin(&c, now_ms));
        if live {
            // Keep what checkpoints reference; drop the rest.
            admin.run_gc_once(cfg.gc_options()).await?;
            pinned.push(prefix);
        } else {
            objects += admin.delete_db(true).await?.len();
        }
    }
    if !pinned.is_empty() {
        return Ok(GcOutcome::Pinned { shards: pinned });
    }
    objects += delete_prefix(store, &ObjectPath::from(base)).await?;
    Ok(GcOutcome::Deleted { objects })
}

/// Deletes every object under `prefix`; returns how many.
pub async fn delete_prefix(
    store: &Arc<dyn ObjectStore>,
    prefix: &ObjectPath,
) -> anyhow::Result<usize> {
    let locations = store.list(Some(prefix)).map_ok(|m| m.location).boxed();
    let deleted: Vec<_> = store.delete_stream(locations).try_collect().await?;
    Ok(deleted.len())
}
