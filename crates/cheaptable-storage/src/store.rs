//! Per-shard `slatedb::Db` lifecycle (spec FR-3, §10.2).
//!
//! # Applied position
//! SlateDB's own WAL is disabled (FR-3.1): the shard's NVMe journal
//! (`cheaptable-wal`) is the only log. Every applied WAL frame writes its
//! `(epoch, lsn)` under [`APPLIED_POSITION_KEY`] in the *same* `WriteBatch` as its
//! mutations, so whatever L0 SSTable carries a frame's data also carries its
//! position. After a crash or cold S3 recovery, reading that key gives the last LSN
//! already in S3 (`manifest.flushed_lsn` in the spec): WAL replay starts after it,
//! and `TRUNCATE` may reclaim everything at or below it.
//!
//! The key `0x00 0x00 ...` can never collide with entity keys: the key codec
//! always follows a `0x00` byte with `0xFF` (escape) or `0x01` (terminator).
//!
//! # TTL
//! Enforced lazily on reads: expired entities are filtered out. SlateDB's own TTL is
//! deliberately *not* used: a later merge operand may extend an entity's
//! `expires_at`, so SlateDB dropping the base on its own clock would change merge
//! results. Compaction purges expired entities physically ([`crate::compaction`]).
//!
//! # Parking
//! An idle shard's `Db` is closed (flushing its MemTable to S3) by
//! [`ShardStore::maybe_park`] and reopened lazily by the next read or write (FR-3.7).
//!
//! # Epoch claims (FR-3.3, FR-4.2)
//! Opening a SlateDB writer fences every earlier one, whatever shard epoch it
//! runs at: on its own, a stale owner reopening a parked shard would fence the
//! new owner. So a store opened [`with_epoch`](ShardStore::with_epoch) first
//! records `claims/<epoch>` under the shard prefix (create-only, like
//! SlateDB's manifests) and refuses to open while a higher claim exists, and
//! checks again once open (closing again if it lost a race). A writer fenced
//! by SlateDB is permanently [`StorageError::Fenced`] only if a higher claim
//! exists; fenced by a stale writer that slipped in, it reports
//! [`StorageError::Superseded`] and the caller reopens (replaying its WAL).
//! [`ShardStore::claim_new`] tells an HA primary whether its epoch was ever
//! opened before.

use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use cheaptable_core::key::{decode_key, encode_key, partition_range};
use cheaptable_core::merge::{MergeOperand, encode_ops, resolve};
use cheaptable_core::value::{StoredValue, encode_value};
use slatedb::config::{DurabilityLevel, ReadOptions, Settings, WriteOptions};
use slatedb::db_cache::DbCache;
use slatedb::object_store::path::Path as ObjectPath;
use slatedb::object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use slatedb::{CompactorBuilder, Db, WriteBatch};
use tokio::sync::{Mutex, RwLock, RwLockReadGuard};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cache::cache_id;
use crate::compaction::TtlPurge;
use crate::merge::CheapTableMergeOperator;
use crate::{Result, StorageError};

/// Reserved SlateDB key holding the last applied WAL [`Position`].
pub const APPLIED_POSITION_KEY: &[u8] = b"\x00\x00applied_position";

/// Most entities one [`ShardStore::query`] page returns (FR-5.3).
pub const MAX_PAGE_ENTITIES: usize = 1000;
/// Soft cap on one page's encoded entity bytes (FR-5.3); a page always holds at
/// least one entity.
pub const MAX_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// A WAL frame's identity: `(Epoch, LSN)`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Position {
    pub epoch: u64,
    pub lsn: u64,
}

impl Position {
    fn encode(self) -> [u8; 16] {
        let mut b = [0; 16];
        b[..8].copy_from_slice(&self.epoch.to_le_bytes());
        b[8..].copy_from_slice(&self.lsn.to_le_bytes());
        b
    }

    fn decode(b: &[u8]) -> Result<Self> {
        let b: &[u8; 16] = b.try_into().map_err(|_| StorageError::CorruptPosition)?;
        Ok(Self {
            epoch: u64::from_le_bytes(b[..8].try_into().expect("8 bytes")),
            lsn: u64::from_le_bytes(b[8..].try_into().expect("8 bytes")),
        })
    }
}

/// One resolved write. The node turns client operations into mutations (checking
/// preconditions against current state) before they are framed into the WAL.
#[derive(Debug, Clone, PartialEq)]
pub enum Mutation {
    /// Insert / Update / InsertOrReplace: the full new entity.
    Put {
        pk: String,
        rk: String,
        value: StoredValue,
    },
    /// Merge / InsertOrMerge.
    Merge {
        pk: String,
        rk: String,
        operand: MergeOperand,
    },
    Delete {
        pk: String,
        rk: String,
    },
}

/// One page of a partition range query.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Page {
    /// `(RowKey, entity)` in RowKey order.
    pub entities: Vec<(String, StoredValue)>,
    /// Inclusive start RowKey of the next page; `None` when the range is exhausted.
    pub next_rk: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ShardStoreConfig {
    /// MemTable size that triggers an L0 flush (FR-3.2).
    pub memtable_flush_bytes: usize,
    /// Oldest unflushed write's age that triggers an L0 flush (FR-3.2).
    pub memtable_flush_age: Duration,
    /// Close the `Db` after this long without reads or writes (FR-3.7).
    pub idle_park_after: Duration,
    /// SlateDB manifest poll interval: detects fencing and compaction output (FR-3.7).
    pub manifest_poll_interval: Duration,
    /// Unflushed bytes before SlateDB applies write backpressure.
    pub max_unflushed_bytes: usize,
    /// Run SlateDB's compactor and garbage collector in-process (the default).
    /// `false` leaves both to a `cheaptable-compactor` (FR-3.5).
    pub embedded_compaction: bool,
    /// TTL purge during embedded compaction.
    pub ttl_purge: TtlPurge,
}

impl Default for ShardStoreConfig {
    fn default() -> Self {
        Self {
            memtable_flush_bytes: 32 * 1024 * 1024,
            memtable_flush_age: Duration::from_secs(30),
            idle_park_after: Duration::from_secs(300),
            manifest_poll_interval: Duration::from_secs(1),
            max_unflushed_bytes: 256 * 1024 * 1024,
            embedded_compaction: true,
            ttl_purge: TtlPurge::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardState {
    Parked,
    Open,
    Fenced,
}

/// Width of the epoch in claim object names, so they list in epoch order.
const CLAIM_DIGITS: usize = 20;

struct Open {
    db: Db,
    /// Last applied position; the lock also serialises applies into LSN order.
    applied: Mutex<Position>,
    flusher: JoinHandle<()>,
    /// Stops the age flusher between flushes: aborting it mid-`flush()` can
    /// leave SlateDB's own close flush waiting forever.
    stop_flusher: CancellationToken,
}

/// How long closing SlateDB may take before the close fails (and the caller
/// retries or reports it) instead of hanging the shard's release.
const DB_CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// Handle to one shard's embedded SlateDB instance.
pub struct ShardStore {
    prefix: String,
    object_store: Arc<dyn ObjectStore>,
    cache: Option<Arc<dyn DbCache>>,
    config: ShardStoreConfig,
    inner: RwLock<Option<Open>>,
    fenced: AtomicBool,
    /// Fenced by a writer that holds no higher claim; reopen to recover.
    superseded: AtomicBool,
    /// Shard epoch this store writes at; 0 = no claims (tests, tools).
    epoch: u64,
    clock: Instant,
    last_access_ms: AtomicU64,
    /// Clock ms of the oldest write not yet flushed by the age flusher; 0 = clean.
    dirty_since_ms: Arc<AtomicU64>,
    /// Approximate bytes applied since the last flush (per-tenant MemTable caps).
    unflushed_bytes: Arc<AtomicU64>,
}

impl ShardStore {
    /// Creates a parked handle; the `Db` opens on first use or [`Self::open`].
    pub fn new(
        object_store: Arc<dyn ObjectStore>,
        prefix: impl Into<String>,
        cache: Option<Arc<dyn DbCache>>,
        config: ShardStoreConfig,
    ) -> Self {
        Self {
            prefix: prefix.into(),
            object_store,
            cache,
            config,
            inner: RwLock::new(None),
            fenced: AtomicBool::new(false),
            superseded: AtomicBool::new(false),
            epoch: 0,
            clock: Instant::now(),
            last_access_ms: AtomicU64::new(0),
            dirty_since_ms: Arc::new(AtomicU64::new(0)),
            unflushed_bytes: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Writes at shard epoch `epoch`, fenced by epoch claims (module docs).
    pub fn with_epoch(mut self, epoch: u64) -> Self {
        self.epoch = epoch;
        self
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    fn claims_prefix(&self) -> ObjectPath {
        ObjectPath::from(format!("{}claims", self.prefix_slash()))
    }

    fn prefix_slash(&self) -> String {
        let p = self.prefix.trim_end_matches('/');
        if p.is_empty() {
            String::new()
        } else {
            format!("{p}/")
        }
    }

    fn claim_path(&self, epoch: u64) -> ObjectPath {
        ObjectPath::from(format!(
            "{}claims/{epoch:0width$}",
            self.prefix_slash(),
            width = CLAIM_DIGITS
        ))
    }

    /// The highest epoch any writer claimed for this shard (0 if none).
    pub async fn max_claim(&self) -> Result<u64> {
        use futures::TryStreamExt;
        let prefix = self.claims_prefix();
        let metas: Vec<_> = self.object_store.list(Some(&prefix)).try_collect().await?;
        Ok(metas
            .iter()
            .filter_map(|m| m.location.filename()?.parse::<u64>().ok())
            .max()
            .unwrap_or(0))
    }

    /// Records the claim for this store's epoch. `Ok(true)` if this call
    /// created it, `Ok(false)` if it existed: a writer opened at this epoch
    /// before (an HA primary must then not write new frames at it).
    pub async fn claim_new(&self) -> Result<bool> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        let body = PutPayload::from(format!("{}\n", self.epoch));
        match self
            .object_store
            .put_opts(&self.claim_path(self.epoch), body, opts)
            .await
        {
            Ok(_) => Ok(true),
            Err(slatedb::object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Fails with [`StorageError::Fenced`] (for good) if a higher epoch claimed
    /// the shard.
    async fn check_claims(&self) -> Result<()> {
        let max = self.max_claim().await?;
        if max > self.epoch {
            self.fenced.store(true, Ordering::Release);
            tracing::warn!(prefix = %self.prefix, epoch = self.epoch, claimed = max,
                "a newer owner claimed this shard; not writing to it");
            return Err(StorageError::Fenced);
        }
        Ok(())
    }

    /// Removes claims below this store's epoch (best effort).
    async fn prune_claims(&self) {
        use futures::TryStreamExt;
        let prefix = self.claims_prefix();
        let Ok(metas) = self
            .object_store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
        else {
            return;
        };
        for m in metas {
            let old = m
                .location
                .filename()
                .and_then(|n| n.parse::<u64>().ok())
                .is_some_and(|e| e < self.epoch);
            if old {
                let _ = self.object_store.delete(&m.location).await;
            }
        }
    }

    pub fn config(&self) -> &ShardStoreConfig {
        &self.config
    }

    /// Approximate bytes written since the last flush to S3 (the MemTable).
    pub fn unflushed_bytes(&self) -> u64 {
        self.unflushed_bytes.load(Ordering::Relaxed)
    }

    /// Fenced by a writer that holds no higher claim (see the module docs).
    pub fn is_superseded(&self) -> bool {
        self.superseded.load(Ordering::Acquire)
    }

    pub async fn state(&self) -> ShardState {
        if self.fenced.load(Ordering::Acquire) {
            ShardState::Fenced
        } else if self.inner.read().await.is_some() {
            ShardState::Open
        } else {
            ShardState::Parked
        }
    }

    /// Opens the `Db` if parked and returns the applied position: the last LSN in S3
    /// right after a cold open. Replay the WAL from `lsn + 1`.
    pub async fn open(&self) -> Result<Position> {
        let open = self.open_guard().await?;
        Ok(*open.applied.lock().await)
    }

    /// Applies one WAL frame's mutations atomically, in a single `WriteBatch`.
    ///
    /// Frames must arrive in LSN order. A frame at or below the applied LSN is
    /// skipped (`Ok(false)`), making WAL replay idempotent; a gap is an error.
    pub async fn apply(&self, pos: Position, mutations: &[Mutation]) -> Result<bool> {
        let open = self.open_guard().await?;
        let mut applied = open.applied.lock().await;
        if pos.lsn <= applied.lsn {
            return Ok(false);
        }
        if pos.lsn != applied.lsn + 1 {
            return Err(StorageError::LsnGap {
                expected: applied.lsn + 1,
                got: pos.lsn,
            });
        }
        if pos.epoch < applied.epoch {
            return Err(StorageError::StaleEpoch {
                got: pos.epoch,
                applied: applied.epoch,
            });
        }
        let mut batch = WriteBatch::new();
        let mut bytes = 0usize;
        for m in mutations {
            match m {
                Mutation::Put { pk, rk, value } => {
                    let (k, v) = (encode_key(pk, rk)?, encode_value(value)?);
                    bytes += k.len() + v.len();
                    batch.put(k, v);
                }
                Mutation::Merge { pk, rk, operand } => {
                    let (k, v) = (
                        encode_key(pk, rk)?,
                        encode_ops(std::slice::from_ref(operand))?,
                    );
                    bytes += k.len() + v.len();
                    batch.merge(k, v);
                }
                Mutation::Delete { pk, rk } => {
                    let k = encode_key(pk, rk)?;
                    bytes += k.len();
                    batch.delete(k);
                }
            }
        }
        batch.put(APPLIED_POSITION_KEY, pos.encode());
        let r = open
            .db
            .write_with_options(batch, &WriteOptions::default())
            .await;
        self.check(r).await?;
        *applied = pos;
        self.unflushed_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        let _ = self.dirty_since_ms.compare_exchange(
            0,
            self.now_ms().max(1),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        Ok(true)
    }

    /// Point read with lazy TTL: an entity expired at `now_ms` is not found.
    pub async fn get(&self, pk: &str, rk: &str, now_ms: i64) -> Result<Option<StoredValue>> {
        let key = encode_key(pk, rk)?;
        let open = self.open_guard().await?;
        let raw = self.check(open.db.get(&key).await).await?;
        Ok(match raw {
            Some(b) => resolve(&b)?.filter(|v| !v.is_expired(now_ms)),
            None => None,
        })
    }

    /// Ordered RowKey range scan within one PartitionKey, skipping deleted and
    /// expired entities. `limit` is clamped to `1..=MAX_PAGE_ENTITIES`.
    pub async fn query(
        &self,
        pk: &str,
        start: Bound<&str>,
        end: Bound<&str>,
        limit: usize,
        now_ms: i64,
    ) -> Result<Page> {
        let (pstart, pend) = partition_range(pk)?;
        let enc = |rk: &str| encode_key(pk, rk);
        let lo = match start {
            Bound::Unbounded => Bound::Included(pstart),
            Bound::Included(rk) => Bound::Included(enc(rk)?),
            Bound::Excluded(rk) => Bound::Excluded(enc(rk)?),
        };
        let hi = match end {
            Bound::Unbounded => Bound::Excluded(pend),
            Bound::Included(rk) => Bound::Included(enc(rk)?),
            Bound::Excluded(rk) => Bound::Excluded(enc(rk)?),
        };
        if range_is_empty(&lo, &hi) {
            return Ok(Page::default());
        }
        let limit = limit.clamp(1, MAX_PAGE_ENTITIES);

        let open = self.open_guard().await?;
        let mut it = self.check(open.db.scan((lo, hi)).await).await?;
        let mut page = Page::default();
        let mut bytes = 0usize;
        while let Some(kv) = self.check(it.next().await).await? {
            let (_, rk) = decode_key(&kv.key)?;
            let full = page.entities.len() >= limit
                || (!page.entities.is_empty() && bytes + kv.value.len() > MAX_PAGE_BYTES);
            if full {
                page.next_rk = Some(rk.to_owned());
                break;
            }
            let Some(v) = resolve(&kv.value)? else {
                continue;
            };
            if v.is_expired(now_ms) {
                continue;
            }
            bytes += kv.value.len();
            page.entities.push((rk.to_owned(), v));
        }
        Ok(page)
    }

    /// Last applied position (in memory; may not be in S3 yet).
    pub async fn applied_position(&self) -> Result<Position> {
        self.open().await
    }

    /// Last position durably in S3: the WAL may be truncated up to its LSN (FR-3.4).
    pub async fn flushed_position(&self) -> Result<Position> {
        let open = self.open_guard().await?;
        let r = read_position(&open.db, DurabilityLevel::Remote).await;
        self.check_any(r).await
    }

    /// Like [`Self::flushed_position`], but for background maintenance: returns
    /// `None` instead of reopening a parked shard, and does not count as an access,
    /// so polling it never keeps an idle shard from parking.
    pub async fn flushed_position_if_open(&self) -> Result<Option<Position>> {
        let g = self.inner.read().await;
        let Some(open) = g.as_ref() else {
            return Ok(None);
        };
        let r = read_position(&open.db, DurabilityLevel::Remote).await;
        self.check_any(r).await.map(Some)
    }

    /// Flushes the MemTable to an L0 SSTable now and returns a position that is
    /// durable in S3 afterwards.
    pub async fn flush(&self) -> Result<Position> {
        let open = self.open_guard().await?;
        let pos = *open.applied.lock().await;
        self.dirty_since_ms.store(0, Ordering::Release);
        self.unflushed_bytes.store(0, Ordering::Relaxed);
        self.check(open.db.flush().await).await?;
        Ok(pos)
    }

    /// Closes the `Db`, flushing the MemTable to S3. The next operation reopens it.
    pub async fn park(&self) -> Result<()> {
        let mut g = self.inner.write().await;
        let Some(open) = g.take() else {
            return Ok(());
        };
        // Let an in-flight age flush finish, then stop the task.
        open.stop_flusher.cancel();
        let _ = open.flusher.await;
        self.dirty_since_ms.store(0, Ordering::Release);
        self.unflushed_bytes.store(0, Ordering::Relaxed);
        tracing::debug!(prefix = %self.prefix, "parking shard");
        match tokio::time::timeout(DB_CLOSE_TIMEOUT, open.db.close()).await {
            Ok(r) => self.check(r).await,
            Err(_) => {
                tracing::error!(prefix = %self.prefix, "closing SlateDB timed out");
                Err(StorageError::CloseTimeout)
            }
        }
    }

    /// Parks the shard if it has been idle for `idle_park_after`. Returns whether it
    /// parked. The node calls this periodically for every shard it hosts.
    pub async fn maybe_park(&self) -> Result<bool> {
        let idle = self
            .now_ms()
            .saturating_sub(self.last_access_ms.load(Ordering::Acquire));
        if idle < self.config.idle_park_after.as_millis() as u64 {
            return Ok(false);
        }
        // Skip if an operation holds the shard; it is not idle.
        let Ok(g) = self.inner.try_read() else {
            return Ok(false);
        };
        if g.is_none() {
            return Ok(false);
        }
        drop(g);
        self.park().await?;
        Ok(true)
    }

    /// Closes the shard for good (same as [`Self::park`]).
    pub async fn close(&self) -> Result<()> {
        self.park().await
    }

    fn now_ms(&self) -> u64 {
        self.clock.elapsed().as_millis() as u64
    }

    fn touch(&self) {
        self.last_access_ms.store(self.now_ms(), Ordering::Release);
    }

    async fn check<T>(&self, r: std::result::Result<T, slatedb::Error>) -> Result<T> {
        match r {
            Ok(v) => Ok(v),
            Err(e) => Err(self.slate_err(e).await),
        }
    }

    async fn check_any<T>(&self, r: Result<T>) -> Result<T> {
        match r {
            Err(StorageError::Slate(e)) => Err(self.slate_err(e).await),
            r => r,
        }
    }

    /// Classifies a SlateDB error. Fenced: for good if a higher epoch claimed
    /// the shard (or claims are off), else superseded by a stale writer.
    async fn slate_err(&self, e: slatedb::Error) -> StorageError {
        if !StorageError::is_fenced(&e) {
            return StorageError::Slate(e);
        }
        if self.epoch == 0 {
            self.fenced.store(true, Ordering::Release);
            return StorageError::Fenced;
        }
        match self.max_claim().await {
            Ok(max) if max > self.epoch => {
                self.fenced.store(true, Ordering::Release);
                StorageError::Fenced
            }
            Ok(_) => {
                tracing::warn!(prefix = %self.prefix, epoch = self.epoch,
                    "a stale writer fenced this shard's SlateDB handle; it must be reopened");
                self.superseded.store(true, Ordering::Release);
                StorageError::Superseded
            }
            Err(_) => StorageError::Slate(e),
        }
    }

    async fn open_guard(&self) -> Result<RwLockReadGuard<'_, Open>> {
        loop {
            if self.fenced.load(Ordering::Acquire) {
                return Err(StorageError::Fenced);
            }
            if self.superseded.load(Ordering::Acquire) {
                return Err(StorageError::Superseded);
            }
            let g = self.inner.read().await;
            if let Ok(g) = RwLockReadGuard::try_map(g, Option::as_ref) {
                self.touch();
                return Ok(g);
            }
            let mut w = self.inner.write().await;
            if w.is_none() {
                *w = Some(self.open_db().await?);
            }
        }
    }

    async fn open_db(&self) -> Result<Open> {
        let mut settings = Settings {
            wal_enabled: false,
            l0_sst_size_bytes: self.config.memtable_flush_bytes,
            manifest_poll_interval: self.config.manifest_poll_interval,
            max_unflushed_bytes: self.config.max_unflushed_bytes,
            ..Settings::default()
        };
        // The compactor comes from the builder below (with the TTL purge
        // filter), or from a remote compactor.
        let compactor_options = settings.compactor_options.take();
        if !self.config.embedded_compaction {
            settings.garbage_collector_options = None;
        }
        let path = self.prefix.trim_end_matches('/').to_owned();
        // Object-store calls by API, cache hits and misses, compaction:
        // into the process's Prometheus registry.
        let mut b = Db::builder(path.clone(), Arc::clone(&self.object_store))
            .with_settings(settings)
            .with_merge_operator(Arc::new(CheapTableMergeOperator))
            .with_metrics_recorder(cheaptable_obs::metrics::SlateRecorder::new(path.clone()));
        if self.config.embedded_compaction {
            let compactor = CompactorBuilder::new(path, Arc::clone(&self.object_store))
                .with_options(compactor_options.unwrap_or_default())
                .with_compaction_filter_supplier(Arc::new(self.config.ttl_purge.clone()));
            b = b.with_compactor_builder(compactor);
        }
        if let Some(c) = &self.cache {
            b = b.with_db_cache(Arc::clone(c), cache_id(&self.prefix));
        }
        if self.epoch > 0 {
            // Claim the epoch, and never open under a newer owner.
            self.claim_new().await?;
            self.check_claims().await?;
        }
        let built = b.build().await;
        let db = self.check(built).await?;
        if self.epoch > 0 {
            // A newer owner claimed while we opened: ours fenced it (it
            // recovers by reopening, as its claim is the highest); let go.
            if let Err(e) = self.check_claims().await {
                let _ = db.close().await;
                return Err(e);
            }
            self.prune_claims().await;
        }
        let applied = match read_position(&db, DurabilityLevel::Memory).await {
            Ok(p) => p,
            Err(e) => {
                let _ = db.close().await;
                return Err(self.check_any::<()>(Err(e)).await.unwrap_err());
            }
        };
        tracing::debug!(prefix = %self.prefix, ?applied, "opened shard");
        let stop_flusher = CancellationToken::new();
        let flusher = tokio::spawn(age_flusher(
            db.clone(),
            stop_flusher.clone(),
            Arc::clone(&self.dirty_since_ms),
            Arc::clone(&self.unflushed_bytes),
            self.clock,
            self.config.memtable_flush_age,
        ));
        Ok(Open {
            db,
            applied: Mutex::new(applied),
            flusher,
            stop_flusher,
        })
    }
}

impl Drop for ShardStore {
    fn drop(&mut self) {
        if let Some(open) = self.inner.get_mut().take() {
            open.flusher.abort();
        }
    }
}

async fn read_position(db: &Db, level: DurabilityLevel) -> Result<Position> {
    let opts = ReadOptions::default().with_durability_filter(level);
    match db.get_with_options(APPLIED_POSITION_KEY, &opts).await? {
        Some(b) => Position::decode(&b),
        None => Ok(Position::default()),
    }
}

fn range_is_empty(lo: &Bound<Vec<u8>>, hi: &Bound<Vec<u8>>) -> bool {
    match (lo, hi) {
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Excluded(b))
        | (Bound::Excluded(a), Bound::Included(b)) => a >= b,
        _ => false,
    }
}

/// Flushes the MemTable once its oldest unflushed write is `age` old (FR-3.2).
/// The size trigger is SlateDB's own `l0_sst_size_bytes`.
async fn age_flusher(
    db: Db,
    stop: CancellationToken,
    dirty_since_ms: Arc<AtomicU64>,
    unflushed_bytes: Arc<AtomicU64>,
    clock: Instant,
    age: Duration,
) {
    let tick = (age / 4).max(Duration::from_millis(10));
    let age_ms = age.as_millis() as u64;
    let mut t = tokio::time::interval(tick);
    t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        // Stops only between flushes, never inside one.
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = t.tick() => {}
        }
        let since = dirty_since_ms.load(Ordering::Acquire);
        let now = clock.elapsed().as_millis() as u64;
        if since == 0 || now.saturating_sub(since) < age_ms {
            continue;
        }
        dirty_since_ms.store(0, Ordering::Release);
        unflushed_bytes.store(0, Ordering::Relaxed);
        if let Err(e) = db.flush().await {
            if matches!(e.kind(), slatedb::ErrorKind::Closed(_)) {
                return;
            }
            tracing::warn!(error = %e, "age-triggered memtable flush failed");
            let _ = dirty_since_ms.compare_exchange(0, since, Ordering::AcqRel, Ordering::Acquire);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn position_roundtrip() {
        let p = Position { epoch: 3, lsn: 99 };
        assert_eq!(Position::decode(&p.encode()).unwrap(), p);
        assert!(Position::decode(b"short").is_err());
    }

    #[test]
    fn reserved_key_never_collides() {
        // Entity keys never contain 0x00 0x00, and sort after the reserved key.
        let k = encode_key("\0", "\0").unwrap();
        assert!(!k.windows(2).any(|w| w == [0, 0]));
        assert!(APPLIED_POSITION_KEY < k.as_slice());
    }

    #[test]
    fn empty_ranges() {
        let a = || b"a".to_vec();
        let b = || b"b".to_vec();
        assert!(range_is_empty(&Bound::Included(b()), &Bound::Included(a())));
        assert!(range_is_empty(&Bound::Included(a()), &Bound::Excluded(a())));
        assert!(!range_is_empty(
            &Bound::Included(a()),
            &Bound::Included(a())
        ));
        assert!(!range_is_empty(
            &Bound::Excluded(a()),
            &Bound::Excluded(b())
        ));
    }
}
