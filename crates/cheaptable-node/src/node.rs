//! The set of shards a node hosts. Static mode opens them from a
//! [`StaticConfig`] at start; cluster mode ([`crate::cluster`]) opens and closes
//! them as the control plane assigns them.
//!
//! A shard is hosted at most one way at a time: as a [`Shard`] (Non-HA owner
//! or HA primary) or as a [`BackupShard`] (HA backup, WAL only). Both use the
//! shard's one WAL directory, so a backup becomes the primary (and back) by
//! closing one and opening the other, under the shard's transition lock.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use cheaptable_core::shard::{ShardRange, split_ranges};
use cheaptable_storage::{ShardStore, ShardStoreConfig, shard_prefix};
use cheaptable_wal::WalConfig;
use slatedb::db_cache::DbCache;
use slatedb::db_cache::foyer::{FoyerCache, FoyerCacheOptions};
use slatedb::object_store::ObjectStore;
use tokio::task::JoinHandle;

use crate::backup::BackupShard;
use crate::config::{StaticConfig, WalSync};
use crate::error::{NodeError, Result};
use crate::replication::{PeerDirectory, ReplConfig};
use crate::shard::{HaSpec, Shard, ShardSpec};

#[derive(Clone)]
pub struct NodeOptions {
    /// Root of the per-shard WAL directories: `<root>/<table_id>/<shard_id>`.
    pub wal_root: PathBuf,
    pub wal_config: WalConfig,
    pub store_config: ShardStoreConfig,
    /// How often [`Shard::maintain`] runs (WAL truncation, idle parking).
    pub maintenance_interval: Duration,
    /// HA replication (primary fan-out, read lease).
    pub repl: ReplConfig,
    /// A client write gets `UNAVAILABLE` (outcome unknown) after this long;
    /// the write itself carries on.
    pub write_timeout: Duration,
    /// How long a request routed at an epoch this node does not serve yet
    /// waits for the shard to open at it (see [`crate::routing`]).
    pub route_wait: Duration,
    /// Data-plane requests running at once; beyond it they queue per tenant
    /// and are let in fairly ([`crate::admission`]).
    pub max_inflight: usize,
    /// Mutual TLS on the node's listeners and to its peers; plain text when unset.
    pub tls: Option<Arc<cheaptable_net::InternalTls>>,
}

impl NodeOptions {
    pub fn new(wal_root: impl Into<PathBuf>) -> Self {
        Self {
            wal_root: wal_root.into(),
            wal_config: WalConfig::default(),
            store_config: ShardStoreConfig::default(),
            maintenance_interval: Duration::from_secs(1),
            repl: ReplConfig::default(),
            write_timeout: Duration::from_secs(10),
            route_wait: Duration::from_secs(1),
            max_inflight: 512,
            tls: None,
        }
    }
}

/// What a node needs to host one shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardParams {
    pub tenant_id: String,
    /// The table's name, as clients address it (REST paths, the proxy's shard
    /// map); the table id for a static config.
    pub table_name: String,
    pub table_id: String,
    pub range: ShardRange,
    pub epoch: u64,
    pub sync: WalSync,
    pub default_ttl_ms: u64,
    /// Overrides the node's idle-park timeout.
    pub idle_park_after: Option<Duration>,
    /// HA primary: its backups. `None`: Non-HA owner.
    pub replicas: Option<Vec<String>>,
    /// HA primary: backups joining (learners), with whom each replaces.
    pub learners: Vec<crate::primary::Learner>,
    /// The tenant's own block cache size; `None`: the node's shared cache.
    pub cache_bytes: Option<u64>,
}

type ShardKey = (String, u32);

pub struct Node {
    shards: RwLock<HashMap<ShardKey, Arc<Shard>>>,
    backups: RwLock<HashMap<ShardKey, Arc<BackupShard>>>,
    /// Serializes opening / closing / fencing each shard.
    transitions: Mutex<HashMap<ShardKey, Arc<tokio::sync::Mutex<()>>>>,
    peers: Arc<PeerDirectory>,
    killed: AtomicBool,
    object_store: Arc<dyn ObjectStore>,
    cache: Option<Arc<dyn DbCache>>,
    opts: NodeOptions,
    maintenance: Mutex<Option<JoinHandle<()>>>,
    /// Set in cluster mode: the id `NodeControl` callers must name.
    node_id: OnceLock<String>,
    /// Shards released through `NodeControl.ReleaseShards`.
    release_floor: Mutex<HashMap<ShardKey, Floor>>,
    /// Bumped whenever a shard starts being served (requests wait on it).
    opened: tokio::sync::watch::Sender<u64>,
    /// The epoch each shard was last closed at, so a request routed at it is
    /// refused at once instead of waiting for a reopen that will not come.
    closed: Mutex<HashMap<ShardKey, u64>>,
    admission: Arc<crate::admission::Admission>,
    /// Per-tenant MemTable caps (bytes), and one flusher per tenant at a time.
    memtable_caps: Mutex<HashMap<String, u64>>,
    /// Tenants' own block caches (`max_cache_bytes`), by tenant.
    tenant_caches: Mutex<HashMap<String, TenantCache>>,
    cap_flushes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

/// A tenant's own block cache and its size in bytes.
type TenantCache = (u64, Arc<dyn DbCache>);

/// A released shard is not opened below `epoch`, unless a read of etcd that
/// started after `at + hold` still assigns it below `epoch`: the controller
/// never committed the move.
#[derive(Debug, Clone, Copy)]
struct Floor {
    epoch: u64,
    at: Instant,
    hold: Duration,
}

/// Outcome of [`Node::release_shard`].
#[derive(Debug, PartialEq, Eq)]
pub enum Released {
    /// Stopped serving and flushed to S3.
    Flushed,
    /// Not hosted below the epoch: nothing to do.
    NotHosted,
}

impl Node {
    /// A node hosting no shards yet.
    pub fn new(
        object_store: Arc<dyn ObjectStore>,
        cache: Option<Arc<dyn DbCache>>,
        opts: NodeOptions,
    ) -> Arc<Node> {
        let every = opts.maintenance_interval;
        let max_inflight = opts.max_inflight;
        let node = Arc::new(Node {
            shards: RwLock::new(HashMap::new()),
            backups: RwLock::new(HashMap::new()),
            transitions: Mutex::new(HashMap::new()),
            peers: Arc::new(PeerDirectory::new(opts.tls.clone())),
            killed: AtomicBool::new(false),
            object_store,
            cache,
            opts,
            maintenance: Mutex::new(None),
            node_id: OnceLock::new(),
            release_floor: Mutex::new(HashMap::new()),
            opened: tokio::sync::watch::Sender::new(0),
            admission: crate::admission::Admission::new(max_inflight),
            memtable_caps: Mutex::new(HashMap::new()),
            tenant_caches: Mutex::new(HashMap::new()),
            cap_flushes: Mutex::new(HashMap::new()),
            closed: Mutex::new(HashMap::new()),
        });
        node.spawn_maintenance(every);
        node
    }

    /// Opens and recovers every shard in a static config.
    pub async fn open(
        config: StaticConfig,
        object_store: Arc<dyn ObjectStore>,
        cache: Option<Arc<dyn DbCache>>,
        opts: NodeOptions,
    ) -> anyhow::Result<Arc<Node>> {
        config.validate()?;
        let node = Node::new(object_store, cache, opts);
        for t in config.tables {
            let ranges = split_ranges(t.shard_count)?;
            let ids: Vec<u32> = match &t.shards {
                Some(ids) => ids.clone(),
                None => (0..t.shard_count).collect(),
            };
            for id in ids {
                let params = ShardParams {
                    tenant_id: t.tenant_id.clone(),
                    table_name: t.table_id.clone(),
                    table_id: t.table_id.clone(),
                    range: ranges[id as usize],
                    epoch: t.epoch,
                    sync: t.wal_sync,
                    default_ttl_ms: t.default_ttl_ms(),
                    idle_park_after: t.idle_park_after(),
                    replicas: None,
                    learners: vec![],
                    cache_bytes: None,
                };
                node.open_shard(params)
                    .await
                    .map_err(|e| anyhow::anyhow!("opening {}/{id}: {e}", t.table_id))?;
            }
        }
        Ok(node)
    }

    /// Names the node (cluster mode). Only the first call has an effect.
    pub fn set_node_id(&self, id: &str) {
        let _ = self.node_id.set(id.to_owned());
    }

    pub fn node_id(&self) -> Option<&str> {
        self.node_id.get().map(String::as_str)
    }

    /// Replication addresses of other nodes (cluster mode fills it).
    pub fn peers(&self) -> &Arc<PeerDirectory> {
        &self.peers
    }

    async fn lock_key(&self, key: &ShardKey) -> tokio::sync::OwnedMutexGuard<()> {
        let m = Arc::clone(
            self.transitions
                .lock()
                .unwrap()
                .entry(key.clone())
                .or_default(),
        );
        m.lock_owned().await
    }

    /// Crash simulation (tests): stop serving, replicating and acknowledging
    /// at once; nothing is flushed. RPCs fail `UNAVAILABLE` from now on.
    pub async fn kill(&self) {
        self.killed.store(true, Ordering::Release);
        if let Some(h) = self.maintenance.lock().unwrap().take() {
            h.abort();
        }
        let shards: Vec<_> = self
            .shards
            .write()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        for s in &shards {
            s.kill();
        }
        let backups: Vec<_> = self
            .backups
            .write()
            .unwrap()
            .drain()
            .map(|(_, b)| b)
            .collect();
        for b in backups {
            let _ = b.close().await;
        }
    }

    pub fn is_killed(&self) -> bool {
        self.killed.load(Ordering::Acquire)
    }

    /// The lowest epoch the shard may be opened at, if it was released.
    pub fn release_floor(&self, table_id: &str, shard_id: u32) -> Option<u64> {
        self.release_floor
            .lock()
            .unwrap()
            .get(&(table_id.to_owned(), shard_id))
            .map(|f| f.epoch)
    }

    /// Whether the release's hold is over (`now`), so a read of etcd started
    /// from now on can tell whether the move was committed.
    pub fn release_hold_over(&self, table_id: &str, shard_id: u32, now: Instant) -> bool {
        self.release_floor
            .lock()
            .unwrap()
            .get(&(table_id.to_owned(), shard_id))
            .is_some_and(|f| now >= f.at + f.hold)
    }

    /// Lifts a release whose move was never committed: `read_started` is when
    /// a read of etcd that still assigns the shard below the floor began. Only
    /// a read that began after the hold counts.
    pub fn lift_release(&self, table_id: &str, shard_id: u32, read_started: Instant) -> bool {
        let mut floors = self.release_floor.lock().unwrap();
        let key = (table_id.to_owned(), shard_id);
        match floors.get(&key) {
            Some(f) if read_started >= f.at + f.hold => {
                floors.remove(&key);
                true
            }
            _ => false,
        }
    }

    fn below_floor(&self, key: &ShardKey, epoch: u64) -> bool {
        self.release_floor
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|f| epoch < f.epoch)
    }

    /// Graceful handover, before the controller writes the move to etcd: stop
    /// serving the shard below `new_epoch` (in-flight writes finish, later ones
    /// fail) and flush it to S3, as one step. If the flush fails the shard is
    /// served again and the error returned. A released shard is not opened
    /// below `new_epoch` again until [`Self::lift_release`]. Idempotent; a
    /// repeated call renews the hold.
    pub async fn release_shard(
        &self,
        table_id: &str,
        shard_id: u32,
        new_epoch: u64,
        hold: Duration,
    ) -> Result<Released> {
        let key = (table_id.to_owned(), shard_id);
        let previous = {
            // Set before looking at the shard: an open racing this call either
            // sees the floor or inserts a shard the close below finds.
            let mut floors = self.release_floor.lock().unwrap();
            let previous = floors.get(&key).copied();
            let epoch = previous.map_or(new_epoch, |f| f.epoch.max(new_epoch));
            floors.insert(
                key.clone(),
                Floor {
                    epoch,
                    at: Instant::now(),
                    hold,
                },
            );
            previous
        };
        let hosted_below = {
            let mut map = self.shards.write().unwrap();
            match map.get(&key) {
                Some(sh) if sh.epoch < new_epoch => map.remove(&key),
                _ => None,
            }
        };
        let Some(sh) = hosted_below else {
            return Ok(Released::NotHosted);
        };
        self.note_closed(&key, sh.epoch);
        let Err(e) = sh.close().await else {
            return Ok(Released::Flushed);
        };
        // Not flushed: undo. Serve the shard again (its WAL kept every frame not
        // in S3) and lift the floor this call set.
        {
            let mut floors = self.release_floor.lock().unwrap();
            match previous {
                Some(f) => floors.insert(key.clone(), f),
                None => floors.remove(&key),
            };
        }
        if let Err(re) = self.open_shard(sh.params()).await {
            tracing::error!(table = %table_id, shard = shard_id, error = %re,
                "reopening a shard whose release failed; the node reopens it when it can");
        }
        Err(e)
    }

    /// Fair admission of data-plane requests across tenants.
    /// The block cache for a shard of `tenant`: its own one of `bytes` (spec
    /// §8.3; RAM, shared by its shards on this node), else the node's.
    fn cache_for(&self, tenant: &str, bytes: Option<u64>) -> Option<Arc<dyn DbCache>> {
        let Some(bytes) = bytes else {
            return self.cache.clone();
        };
        let mut caches = self.tenant_caches.lock().unwrap();
        match caches.get(tenant) {
            // A resized cap takes effect for shards opened from now on.
            Some((b, c)) if *b == bytes => Some(Arc::clone(c)),
            _ => {
                let c: Arc<dyn DbCache> = Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
                    max_capacity: bytes,
                    ..FoyerCacheOptions::default()
                }));
                caches.insert(tenant.to_owned(), (bytes, Arc::clone(&c)));
                Some(c)
            }
        }
    }

    /// Size of `tenant`'s own block cache on this node, if it has one.
    pub fn tenant_cache_bytes(&self, tenant: &str) -> Option<u64> {
        self.tenant_caches
            .lock()
            .unwrap()
            .get(tenant)
            .map(|(b, _)| *b)
    }

    /// Sets (or with `None` lifts) `tenant`'s MemTable cap on this node.
    pub fn set_memtable_cap(&self, tenant: &str, cap: Option<u64>) {
        let mut caps = self.memtable_caps.lock().unwrap();
        match cap {
            Some(c) => caps.insert(tenant.to_owned(), c),
            None => caps.remove(tenant),
        };
    }

    /// Unflushed bytes `tenant`'s shards hold on this node.
    pub fn tenant_unflushed_bytes(&self, tenant: &str) -> u64 {
        self.shards()
            .iter()
            .filter(|s| s.tenant_id == tenant)
            .map(|s| s.store().unflushed_bytes())
            .sum()
    }

    /// Keeps `tenant` under its MemTable cap (spec §8.3): while its shards
    /// hold more unflushed bytes than the cap, flushes the largest to S3.
    /// The tenant's writers wait for that; other tenants are not affected.
    pub async fn enforce_memtable_cap(&self, tenant: &str) {
        let Some(cap) = self.memtable_caps.lock().unwrap().get(tenant).copied() else {
            return;
        };
        if self.tenant_unflushed_bytes(tenant) <= cap {
            return;
        }
        let lock = Arc::clone(
            self.cap_flushes
                .lock()
                .unwrap()
                .entry(tenant.to_owned())
                .or_default(),
        );
        let _one = lock.lock().await;
        loop {
            let mut shards: Vec<_> = self
                .shards()
                .into_iter()
                .filter(|s| s.tenant_id == tenant)
                .map(|s| (s.store().unflushed_bytes(), s))
                .collect();
            let total: u64 = shards.iter().map(|(b, _)| b).sum();
            if total <= cap {
                return;
            }
            shards.sort_by_key(|(b, _)| std::cmp::Reverse(*b));
            let Some((bytes, largest)) = shards.into_iter().next().filter(|(b, _)| *b > 0) else {
                return;
            };
            metrics::CAP_FLUSHES.with_label_values(&[tenant]).inc();
            tracing::debug!(tenant, table = %largest.table_id, shard = largest.shard_id(),
                bytes, cap, "MemTable cap reached: flushing early");
            if let Err(e) = largest.store().flush().await {
                tracing::warn!(tenant, error = %e, "MemTable cap flush failed");
                return;
            }
        }
    }

    pub fn admission(&self) -> &Arc<crate::admission::Admission> {
        &self.admission
    }

    pub fn options(&self) -> &NodeOptions {
        &self.opts
    }

    /// Changes whenever a shard starts being served.
    pub fn subscribe_shards(&self) -> tokio::sync::watch::Receiver<u64> {
        self.opened.subscribe()
    }

    fn note_closed(&self, key: &ShardKey, epoch: u64) {
        let mut closed = self.closed.lock().unwrap();
        let e = closed.entry(key.clone()).or_default();
        *e = (*e).max(epoch);
    }

    /// The epoch the shard was last closed at here, if it was.
    pub fn closed_at(&self, table_id: &str, shard_id: u32) -> Option<u64> {
        self.closed
            .lock()
            .unwrap()
            .get(&(table_id.to_owned(), shard_id))
            .copied()
    }

    /// The newest epoch this node knows the shard at without serving it: as
    /// a backup, or the epoch it released the shard for. 0: none.
    pub fn newer_epoch(&self, table_id: &str, shard_id: u32) -> u64 {
        let backup = self
            .backup(table_id, shard_id)
            .map_or(0, |b| b.accepted_epoch());
        backup.max(self.release_floor(table_id, shard_id).unwrap_or(0))
    }

    pub fn wal_root(&self) -> &Path {
        &self.opts.wal_root
    }

    pub fn wal_dir(&self, table_id: &str, shard_id: u32) -> PathBuf {
        self.opts.wal_root.join(table_id).join(shard_id.to_string())
    }

    /// Opens and recovers a shard (S3 state, then local WAL replay) and starts
    /// serving it. Fails if the node already hosts it.
    pub async fn open_shard(&self, p: ShardParams) -> Result<Arc<Shard>> {
        let key = (p.table_id.clone(), p.range.shard_id);
        let _t = self.lock_key(&key).await;
        if self.is_killed() {
            return Err(NodeError::Unavailable("node is down".into()));
        }
        if self.below_floor(&key, p.epoch) {
            return Err(released_err(&key, p.epoch));
        }
        if self.shards.read().unwrap().contains_key(&key) {
            return Err(NodeError::Unavailable(format!(
                "shard {}/{} is already open",
                p.table_id, p.range.shard_id
            )));
        }
        let mut store_config = self.opts.store_config.clone();
        if let Some(d) = p.idle_park_after {
            store_config.idle_park_after = d;
        }
        // Promotion: the backup's journal becomes the primary's.
        let backup = self.backups.write().unwrap().remove(&key);
        if let Some(b) = backup {
            b.close().await?;
        }
        let store = ShardStore::new(
            Arc::clone(&self.object_store),
            shard_prefix(&p.tenant_id, &p.table_id, p.range.shard_id),
            self.cache_for(&p.tenant_id, p.cache_bytes),
            store_config,
        )
        .with_epoch(p.epoch);
        let ha = match p.replicas {
            Some(replicas) => Some(HaSpec {
                node_id: self
                    .node_id()
                    .ok_or_else(|| NodeError::Unavailable("HA needs cluster mode".into()))?
                    .to_owned(),
                replicas,
                learners: p.learners.clone(),
                peers: Arc::clone(&self.peers),
                config: self.opts.repl.clone(),
            }),
            None => None,
        };
        let spec = ShardSpec {
            tenant_id: p.tenant_id,
            table_name: p.table_name,
            table_id: p.table_id,
            range: p.range,
            epoch: p.epoch,
            sync: p.sync,
            default_ttl_ms: p.default_ttl_ms,
            wal_dir: self.wal_dir(&key.0, key.1),
            wal_config: self.opts.wal_config.clone(),
            ha,
            cache_bytes: p.cache_bytes,
        };
        let shard = Shard::open(spec, store).await?;
        let (inserted, released) = {
            let mut map = self.shards.write().unwrap();
            let released = self.below_floor(&key, shard.epoch);
            let fresh = !released && !map.contains_key(&key);
            if fresh {
                map.insert(key.clone(), Arc::clone(&shard));
            }
            (fresh, released)
        };
        if released {
            // Released while opening; ours never served.
            let _ = shard.close().await;
            return Err(released_err(&key, shard.epoch));
        }
        if !inserted {
            // Lost a race with another open of the same shard; ours never served.
            let _ = shard.close().await;
            return Err(NodeError::Unavailable(format!(
                "shard {}/{} is already open",
                key.0, key.1
            )));
        }
        self.opened.send_modify(|n| *n += 1);
        Ok(shard)
    }

    /// Stops serving a shard, then closes it: waits for in-flight writes, flushes
    /// to S3, truncates the WAL. `None` if the node does not host it.
    pub async fn close_shard(&self, table_id: &str, shard_id: u32) -> Option<Result<()>> {
        let key = (table_id.to_owned(), shard_id);
        let _t = self.lock_key(&key).await;
        let shard = self.shards.write().unwrap().remove(&key)?;
        self.note_closed(&key, shard.epoch);
        Some(shard.close().await)
    }

    pub fn backup(&self, table_id: &str, shard_id: u32) -> Option<Arc<BackupShard>> {
        self.backups
            .read()
            .unwrap()
            .get(&(table_id.to_owned(), shard_id))
            .cloned()
    }

    /// Every shard this node is a backup of.
    pub fn backups(&self) -> Vec<Arc<BackupShard>> {
        self.backups.read().unwrap().values().cloned().collect()
    }

    /// Hosts the shard as an HA backup (WAL only), accepting `epoch`. The node
    /// must not host it as a primary; an existing backup is kept.
    pub async fn open_backup(
        &self,
        table_id: &str,
        shard_id: u32,
        epoch: u64,
    ) -> Result<Arc<BackupShard>> {
        let key = (table_id.to_owned(), shard_id);
        let _t = self.lock_key(&key).await;
        self.open_backup_locked(&key, epoch).await
    }

    async fn open_backup_locked(&self, key: &ShardKey, epoch: u64) -> Result<Arc<BackupShard>> {
        if self.is_killed() {
            return Err(NodeError::Unavailable("node is down".into()));
        }
        if self.shards.read().unwrap().contains_key(key) {
            return Err(NodeError::Unavailable(format!(
                "shard {}/{} is open as a primary",
                key.0, key.1
            )));
        }
        if let Some(b) = self.backup(&key.0, key.1) {
            if epoch > b.accepted_epoch() {
                b.fence(epoch).await?;
            }
            return Ok(b);
        }
        let b = BackupShard::open(
            &key.0,
            key.1,
            self.wal_dir(&key.0, key.1),
            self.opts.wal_config.clone(),
            epoch,
        )
        .await?;
        self.backups
            .write()
            .unwrap()
            .insert(key.clone(), Arc::clone(&b));
        Ok(b)
    }

    /// Stops being a backup of the shard (its WAL stays on disk).
    pub async fn close_backup(&self, table_id: &str, shard_id: u32) -> Option<Result<()>> {
        let key = (table_id.to_owned(), shard_id);
        let _t = self.lock_key(&key).await;
        let b = self.backups.write().unwrap().remove(&key)?;
        Some(b.close().await)
    }

    /// Failover (`FenceAndQueryTail`): from now on nothing below `new_epoch`
    /// is accepted for the shard here; returns the last durable frame of the
    /// local log. A primary stops serving; a node holding only the WAL
    /// directory (or nothing) opens it as a backup.
    pub async fn fence_shard(
        &self,
        table_id: &str,
        shard_id: u32,
        new_epoch: u64,
    ) -> Result<cheaptable_wal::Position> {
        let key = (table_id.to_owned(), shard_id);
        let _t = self.lock_key(&key).await;
        let primary = self.shard(table_id, shard_id);
        if let Some(sh) = primary {
            if sh.epoch >= new_epoch {
                return Err(NodeError::StaleEpoch { current: sh.epoch });
            }
            return sh.fence(new_epoch).await;
        }
        let b = self.open_backup_locked(&key, new_epoch).await?;
        b.fence(new_epoch).await
    }

    /// Deletes a shard's local WAL directory (the node no longer owns the shard).
    pub fn remove_wal(&self, table_id: &str, shard_id: u32) -> std::io::Result<()> {
        let dir = self.wal_dir(table_id, shard_id);
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        // Drop the table directory once its last shard is gone.
        let _ = std::fs::remove_dir(self.opts.wal_root.join(table_id));
        Ok(())
    }

    /// Shards with a WAL directory on this node, hosted or not.
    pub fn local_wal_dirs(&self) -> Vec<(String, u32)> {
        let mut out = vec![];
        let Ok(tables) = std::fs::read_dir(&self.opts.wal_root) else {
            return out;
        };
        for t in tables.flatten() {
            let Ok(table_id) = t.file_name().into_string() else {
                continue;
            };
            let Ok(shards) = std::fs::read_dir(t.path()) else {
                continue;
            };
            for s in shards.flatten() {
                if let Some(id) = s.file_name().to_str().and_then(|n| n.parse().ok()) {
                    out.push((table_id.clone(), id));
                }
            }
        }
        out
    }

    pub fn shard(&self, table_id: &str, shard_id: u32) -> Option<Arc<Shard>> {
        self.shards
            .read()
            .unwrap()
            .get(&(table_id.to_owned(), shard_id))
            .cloned()
    }

    /// Every hosted shard.
    pub fn shards(&self) -> Vec<Arc<Shard>> {
        self.shards.read().unwrap().values().cloned().collect()
    }

    fn spawn_maintenance(self: &Arc<Self>, every: Duration) {
        let weak = Arc::downgrade(self);
        let h = tokio::spawn(async move {
            let mut t = tokio::time::interval(every);
            t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                t.tick().await;
                let Some(node) = weak.upgrade() else { return };
                for s in node.shards() {
                    match s.maintain().await {
                        Ok(_) | Err(NodeError::ShardClosed { .. }) => {}
                        Err(e) => {
                            tracing::warn!(table = %s.table_id, shard = s.shard_id(), error = %e,
                                "shard maintenance failed");
                        }
                    }
                }
            }
        });
        *self.maintenance.lock().unwrap() = Some(h);
    }

    /// Graceful shutdown: flush every shard to S3 and close its WAL.
    pub async fn shutdown(&self) -> Result<()> {
        if let Some(h) = self.maintenance.lock().unwrap().take() {
            h.abort();
        }
        let shards: Vec<_> = self
            .shards
            .write()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        let backups: Vec<_> = self
            .backups
            .write()
            .unwrap()
            .drain()
            .map(|(_, b)| b)
            .collect();
        for b in backups {
            let _ = b.close().await;
        }
        let mut first_err = None;
        for s in shards {
            if let Err(e) = s.close().await {
                tracing::error!(table = %s.table_id, shard = s.shard_id(), error = %e,
                    "closing shard failed");
                first_err.get_or_insert(e);
            }
        }
        if let Some(c) = &self.cache
            && let Err(e) = c.close().await
        {
            tracing::warn!(error = %e, "closing block cache failed");
        }
        first_err.map_or(Ok(()), Err)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(h) = self.maintenance.get_mut().unwrap().take() {
            h.abort();
        }
    }
}

fn released_err(key: &ShardKey, epoch: u64) -> NodeError {
    NodeError::Unavailable(format!(
        "shard {}/{} was released to another node; not opening it at epoch {epoch}",
        key.0, key.1
    ))
}

#[cfg(test)]
mod tests {
    use slatedb::object_store::local::LocalFileSystem;

    use super::*;

    fn params(epoch: u64) -> ShardParams {
        ShardParams {
            tenant_id: "t1".into(),
            table_name: "tbl".into(),
            table_id: "tbl".into(),
            range: split_ranges(1).unwrap()[0],
            epoch,
            sync: WalSync::Fsync,
            default_ttl_ms: 0,
            idle_park_after: None,
            replicas: None,
            learners: vec![],
            cache_bytes: None,
        }
    }

    #[tokio::test]
    async fn released_shard_is_closed_and_not_reopened_below_the_new_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let s3 = dir.path().join("s3");
        std::fs::create_dir_all(&s3).unwrap();
        let os: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&s3).unwrap());
        let node = Node::new(os, None, NodeOptions::new(dir.path().join("wal")));
        let sh = node.open_shard(params(1)).await.unwrap();
        let hold = Duration::from_millis(200);

        let asked = Instant::now();
        assert_eq!(
            node.release_shard("tbl", 0, 2, hold).await.unwrap(),
            Released::Flushed
        );
        assert!(node.shard("tbl", 0).is_none());
        assert!(sh.is_closed().await);
        assert_eq!(node.release_floor("tbl", 0), Some(2));
        // Idempotent; the floor never goes down.
        assert_eq!(
            node.release_shard("tbl", 0, 1, hold).await.unwrap(),
            Released::NotHosted
        );
        assert_eq!(node.release_floor("tbl", 0), Some(2));
        assert!(node.open_shard(params(1)).await.is_err());

        // A read of etcd from before the hold ended cannot lift it.
        assert!(!node.release_hold_over("tbl", 0, asked));
        assert!(!node.lift_release("tbl", 0, asked));
        tokio::time::sleep(hold * 2).await;
        let now = Instant::now();
        assert!(node.release_hold_over("tbl", 0, now));
        // One begun after it (still assigning the shard here) does.
        assert!(node.lift_release("tbl", 0, now));
        assert_eq!(node.release_floor("tbl", 0), None);
        node.open_shard(params(1)).await.unwrap();

        // A call for a move to the epoch the shard is already at does nothing.
        node.release_shard("tbl", 0, 1, hold).await.unwrap();
        assert!(node.shard("tbl", 0).is_some());
        node.shutdown().await.unwrap();
    }
}

mod metrics {
    use std::sync::LazyLock;

    use cheaptable_obs::metrics::counter_vec;
    use cheaptable_obs::metrics::prometheus::IntCounterVec;

    pub static CAP_FLUSHES: LazyLock<IntCounterVec> = LazyLock::new(|| {
        counter_vec(
            "ct_memtable_cap_flushes_total",
            "Early flushes because a tenant reached its MemTable cap on this node",
            &["tenant"],
        )
    });
}
