//! Cluster mode (spec §4.2, §5.1, FR-4.1): the node registers in etcd, follows
//! its shard assignments, and reports what it hosts.
//!
//! * **Registration:** `nodes/<node_id>` under a lease (`lease_ttl`, 3 s; renewed
//!   every `renew_every`, 1 s). Once the lease is lost the node registers again
//!   under a new one as soon as etcd answers.
//! * **etcd loss does not stop the node.** A node cannot tell "etcd is down"
//!   from "I am cut off from etcd", and stopping in the first case turns an etcd
//!   outage into a full data-plane outage while protecting nothing: no shard can
//!   move without an etcd write. So the node keeps serving what it hosts and lets
//!   go of a shard only when (a) a *fresh* view of `shards/` says it no longer
//!   owns it, or (b) SlateDB reports that another writer claimed the shard
//!   (`Fenced`). Once renewals stall the cached assignments are distrusted:
//!   nothing is opened, reopened or reported until a new snapshot of `shards/`.
//!   A fenced shard is never reopened at the epoch it was fenced at (reopening
//!   would fence the new owner in turn) and its WAL is dropped.
//!
//!   A graceful drain works whether or not the node reaches etcd: the
//!   controller writes the move only after the node confirmed over its API port
//!   that it stopped serving and flushed. Only a *forced* drain (the operator
//!   accepting loss, e.g. the node is unreachable) moves shards of a node that
//!   may still be serving: it keeps acknowledging writes from stale routes until
//!   SlateDB fences it (its next manifest poll after the new owner opens), and
//!   those writes are lost. TODO(valkvork): stop the node's instance before a
//!   forced move. Other hardening options are listed in docs/build-plan.md.
//! * **Assignments:** a watch on `shards/` keeps every record naming this node.
//!   The node serves a shard when it is the primary (or Non-HA owner) and the
//!   shard is `CREATING` or `ACTIVE`, at the record's epoch; an HA primary
//!   reports `READY` once its WAL tail is replicated. As an HA backup it keeps
//!   the shard's WAL ([`crate::backup`]); while a shard is `FENCING` every log
//!   member, the old primary included, holds its WAL that way and serves
//!   nothing. A primary that already opened at its epoch reports `NEEDS_EPOCH`
//!   so the controller moves it to a new one. A `MOVING` shard is opened only
//!   after the controller confirms the previous primary released it.
//! * **Peers:** a watch on `nodes/` keeps every node's replication address.
//! * **Release:** a shard the node no longer owns is closed (in-flight writes
//!   finish, the MemTable is flushed to S3), its WAL directory is deleted, and its
//!   report withdrawn: that withdrawal is what lets the new primary open it. If
//!   the flush fails while the new primary waits for this node (`MOVING`,
//!   `handoff_from` = this node), the WAL is kept and the release retried by
//!   reopening and closing again. If nobody waits (the shard was handed over
//!   without this node, or the table deleted) the WAL is dropped instead:
//!   reopening could fence the new owner.
//! * **Released for a drain:** a graceful drain first asks the node on its API
//!   port to stop serving and flush shards (`NodeControl.ReleaseShards`, see
//!   [`crate::node_control`]), then commits the move. A released shard is not
//!   reopened below the new epoch, unless a read of etcd begun after the
//!   release's hold still assigns it here (the move was never committed).
//! * **Reports:** `reports/<node_id>/<table_id>/<shard_id>` under the node's
//!   lease, so they vanish if the node dies. The controller's `CreateTable` saga
//!   waits for them.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cheaptable_core::shard::ShardRange;
use cheaptable_meta::{
    MetaError, MetaStore, NodeCapacity, NodeRecord, NodeState, Pool, ReportState, Role,
    ShardRecord, ShardReport, ShardState, WatchEvent, now_ms,
};
use tokio::sync::{Notify, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::config::WalSync;
use crate::node::{Node, ShardParams};

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub node_id: String,
    pub az: String,
    /// DataPlane address published for the proxy, `host:port`.
    pub grpc_addr: String,
    pub wal_addr: String,
    pub pool: Pool,
    pub dedicated_tenant_id: Option<String>,
    pub max_shards: u32,
    pub max_primaries: u32,
    /// Overrides the size of the WAL file system.
    pub nvme_total_bytes: Option<u64>,
    pub lease_ttl: Duration,
    pub renew_every: Duration,
    /// Reconcile at least this often (retries, failed-shard reopen).
    pub resync_every: Duration,
}

impl ClusterConfig {
    pub fn new(
        node_id: impl Into<String>,
        az: impl Into<String>,
        grpc_addr: impl Into<String>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            az: az.into(),
            grpc_addr: grpc_addr.into(),
            wal_addr: String::new(),
            pool: Pool::Shared,
            dedicated_tenant_id: None,
            max_shards: 512,
            max_primaries: 256,
            nvme_total_bytes: None,
            lease_ttl: Duration::from_secs(3),
            renew_every: Duration::from_secs(1),
            resync_every: Duration::from_secs(2),
        }
    }
}

type Key = (String, u32);

struct Shared {
    node: Arc<Node>,
    meta: MetaStore,
    cfg: ClusterConfig,
    started_at_ms: i64,
    /// Current lease; `None` until registered.
    lease: watch::Sender<Option<i64>>,
    /// Records naming this node, by etcd key; `None` until the first snapshot.
    assignments: Mutex<Option<HashMap<String, ShardRecord>>>,
    /// `assignments` is fresh when `synced >= want_sync`. A stalled or lost
    /// lease bumps `want_sync` (shards may have moved meanwhile); the watch task stores the
    /// value it saw before each `shards/` snapshot into `synced`.
    want_sync: AtomicU64,
    synced: AtomicU64,
    /// Makes the watch task take a new snapshot.
    resync: Notify,
    /// When the latest `shards/` snapshot was requested.
    snapshot_at: Mutex<Option<Instant>>,
    wake: Notify,
}

/// A node's membership in the cluster. Dropping it without [`Self::shutdown`]
/// leaves the lease to expire.
pub struct ClusterAgent {
    shared: Arc<Shared>,
    stop: watch::Sender<bool>,
    lease_task: JoinHandle<()>,
    tasks: Vec<JoinHandle<()>>,
}

impl ClusterAgent {
    /// Registers the node and starts following its assignments.
    pub async fn start(
        node: Arc<Node>,
        meta: MetaStore,
        cfg: ClusterConfig,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            cheaptable_meta::valid_segment(&cfg.node_id),
            "invalid node id {:?}",
            cfg.node_id
        );
        anyhow::ensure!(!cfg.az.is_empty(), "the node's AZ is required");
        node.set_node_id(&cfg.node_id);
        let shared = Arc::new(Shared {
            node,
            meta,
            cfg,
            started_at_ms: now_ms(),
            lease: watch::Sender::new(None),
            assignments: Mutex::new(None),
            want_sync: AtomicU64::new(0),
            synced: AtomicU64::new(0),
            resync: Notify::new(),
            snapshot_at: Mutex::new(None),
            wake: Notify::new(),
        });
        let lease = shared.register().await?;
        tracing::info!(node = %shared.cfg.node_id, az = %shared.cfg.az, lease, "registered");
        let (stop, rx) = watch::channel(false);
        let lease_task = tokio::spawn(lease_loop(Arc::clone(&shared), lease, rx.clone()));
        let tasks = vec![
            tokio::spawn(watch_loop(Arc::clone(&shared), rx.clone())),
            tokio::spawn(peers_loop(Arc::clone(&shared), rx.clone())),
            tokio::spawn(reconcile_loop(Arc::clone(&shared), rx)),
        ];
        Ok(Self {
            shared,
            stop,
            lease_task,
            tasks,
        })
    }

    pub fn node_id(&self) -> &str {
        &self.shared.cfg.node_id
    }

    /// Graceful shutdown: stop following assignments, flush and close every shard
    /// (it keeps its reports meanwhile, so no new primary opens a shard before
    /// its flush), then revoke the lease: the node and its reports disappear.
    pub async fn shutdown(self) -> crate::Result<()> {
        let _ = self.stop.send(true);
        for t in self.tasks {
            let _ = t.await;
        }
        let lease = *self.shared.lease.borrow();
        if let Some(lease) = lease {
            let rec = self.shared.record(NodeState::Stopping);
            let key = self.shared.meta.keys().node(&self.shared.cfg.node_id);
            let _ = self.shared.meta.put(&key, &rec, Some(lease)).await;
        }
        let closed = self.shared.node.shutdown().await;
        let _ = self.lease_task.await;
        if let Some(lease) = lease
            && let Err(e) = self.shared.meta.revoke_lease(lease).await
        {
            tracing::warn!(error = %e, "revoking the node lease failed; it will expire");
        }
        closed
    }

    /// Simulated crash for tests: stop everything without closing shards or
    /// revoking the lease (it expires after `lease_ttl`).
    pub async fn abort(self) {
        let _ = self.stop.send(true);
        self.lease_task.abort();
        for t in self.tasks {
            t.abort();
        }
    }
}

impl Shared {
    fn record(&self, state: NodeState) -> NodeRecord {
        let (total, free) = disk_stats(self.node.wal_root());
        NodeRecord {
            node_id: self.cfg.node_id.clone(),
            az: self.cfg.az.clone(),
            grpc_addr: self.cfg.grpc_addr.clone(),
            wal_addr: if self.cfg.wal_addr.is_empty() {
                self.cfg.grpc_addr.clone()
            } else {
                self.cfg.wal_addr.clone()
            },
            pool: self.cfg.pool,
            dedicated_tenant_id: self.cfg.dedicated_tenant_id.clone(),
            state,
            capacity: NodeCapacity {
                nvme_total_bytes: self.cfg.nvme_total_bytes.unwrap_or(total),
                // With an override, what the file system has used counts against it.
                nvme_free_bytes: match self.cfg.nvme_total_bytes {
                    Some(t) => t.saturating_sub(total.saturating_sub(free)),
                    None => free,
                },
                max_shards: self.cfg.max_shards,
                max_primaries: self.cfg.max_primaries,
            },
            started_at_ms: self.started_at_ms,
            version: env!("CARGO_PKG_VERSION").into(),
        }
    }

    /// Grants a lease and publishes the node record under it.
    async fn register(&self) -> Result<i64, MetaError> {
        let lease = self.meta.grant_lease(self.cfg.lease_ttl).await?;
        let key = self.meta.keys().node(&self.cfg.node_id);
        self.meta
            .put(&key, &self.record(NodeState::Ready), Some(lease))
            .await?;
        self.lease.send_replace(Some(lease));
        self.wake.notify_one();
        Ok(lease)
    }
}

/// Renews the lease and registers again once it is lost; never stops the
/// node (see the module docs). Refreshes the node record (free NVMe) every 30 s.
async fn lease_loop(s: Arc<Shared>, mut lease: i64, mut stop: watch::Receiver<bool>) {
    let mut last_ok = Instant::now();
    let mut warned = false;
    let mut last_record = Instant::now();
    let mut keeper = None;
    let mut tick = tokio::time::interval(s.cfg.renew_every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stop.changed() => return,
        }
        if keeper.is_none() {
            keeper = s.meta.client().lease_keep_alive(lease).await.ok();
        }
        let renewed = match keeper.as_mut() {
            Some((k, st)) => {
                let r = tokio::time::timeout(s.cfg.renew_every, async {
                    k.keep_alive().await?;
                    st.message().await
                })
                .await;
                match r {
                    Ok(Ok(Some(resp))) if resp.ttl() > 0 => Some(true),
                    Ok(Ok(Some(_))) => Some(false), // expired
                    _ => None,
                }
            }
            None => None,
        };
        match renewed {
            Some(true) => {
                last_ok = Instant::now();
                if warned {
                    warned = false;
                    tracing::info!(node = %s.cfg.node_id, "etcd lease renewed again");
                    s.resync.notify_one();
                }
                if last_record.elapsed() > Duration::from_secs(30) {
                    last_record = Instant::now();
                    let key = s.meta.keys().node(&s.cfg.node_id);
                    let _ = s
                        .meta
                        .put(&key, &s.record(NodeState::Ready), Some(lease))
                        .await;
                }
                continue;
            }
            Some(false) => last_ok = Instant::now() - s.cfg.lease_ttl,
            None => keeper = None,
        }
        if !warned && last_ok.elapsed() >= s.cfg.lease_ttl / 3 {
            // etcd may expire the lease before this node's clock says so: from
            // the first stalled renewal on, distrust the cached assignments.
            s.want_sync.fetch_add(1, Ordering::AcqRel);
            warned = true;
            tracing::warn!(node = %s.cfg.node_id,
                "cannot renew the etcd lease; still serving the shards this node hosts");
        }
        if last_ok.elapsed() >= s.cfg.lease_ttl {
            // The lease is gone (or will be before a renewal could land).
            s.want_sync.fetch_add(1, Ordering::AcqRel);
            match s.register().await {
                Ok(l) => {
                    tracing::warn!(node = %s.cfg.node_id, lease = l, "re-registered under a new lease");
                    lease = l;
                    keeper = None;
                    last_ok = Instant::now();
                    warned = false;
                    s.resync.notify_one();
                }
                Err(e) => tracing::debug!(error = %e, "re-registration failed"),
            }
        }
    }
}

/// Keeps the node's [`crate::PeerDirectory`] filled with every node's
/// replication address. Entries are never removed: a peer whose lease lapsed
/// may still be up.
async fn peers_loop(s: Arc<Shared>, mut stop: watch::Receiver<bool>) {
    let prefix = s.meta.keys().nodes();
    let peers = Arc::clone(s.node.peers());
    let learn = |n: &NodeRecord| {
        let addr = if n.wal_addr.is_empty() {
            &n.grpc_addr
        } else {
            &n.wal_addr
        };
        peers.set(&n.node_id, addr);
    };
    loop {
        let run = async {
            let snap = s.meta.snapshot(&prefix).await?;
            for kv in &snap.kvs {
                if let Ok(v) = kv.decode::<NodeRecord>() {
                    learn(&v.value);
                }
            }
            s.wake.notify_one();
            let mut w = s.meta.watch(&prefix, snap.revision + 1).await?;
            loop {
                for ev in w.next().await? {
                    if let WatchEvent::Put(kv) = ev
                        && let Ok(v) = kv.decode::<NodeRecord>()
                    {
                        learn(&v.value);
                    }
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), MetaError>(())
        };
        tokio::select! {
            r = run => if let Err(e) = r {
                tracing::debug!(error = %e, "node watch failed; resyncing");
            },
            _ = stop.changed() => return,
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = stop.changed() => return,
        }
    }
}

/// Keeps `assignments` equal to the records naming this node.
async fn watch_loop(s: Arc<Shared>, mut stop: watch::Receiver<bool>) {
    let prefix = s.meta.keys().shards();
    let me = s.cfg.node_id.clone();
    let relevant = |r: &ShardRecord| r.members().any(|m| m == me);
    loop {
        let run = async {
            let generation = s.want_sync.load(Ordering::Acquire);
            let started = Instant::now();
            let snap = s.meta.snapshot(&prefix).await?;
            let mut map = HashMap::new();
            for kv in &snap.kvs {
                match kv.decode::<ShardRecord>() {
                    Ok(v) if relevant(&v.value) => {
                        map.insert(kv.key.clone(), v.value);
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "skipping shard record"),
                }
            }
            *s.assignments.lock().unwrap() = Some(map);
            *s.snapshot_at.lock().unwrap() = Some(started);
            s.synced.fetch_max(generation, Ordering::AcqRel);
            s.wake.notify_one();
            let mut w = s.meta.watch(&prefix, snap.revision + 1).await?;
            loop {
                let events = w.next().await?;
                {
                    let mut g = s.assignments.lock().unwrap();
                    let map = g.get_or_insert_default();
                    for ev in events {
                        match ev {
                            WatchEvent::Put(kv) => match kv.decode::<ShardRecord>() {
                                Ok(v) if relevant(&v.value) => {
                                    map.insert(kv.key, v.value);
                                }
                                _ => {
                                    map.remove(&kv.key);
                                }
                            },
                            WatchEvent::Delete { key, .. } => {
                                map.remove(&key);
                            }
                        }
                    }
                }
                s.wake.notify_one();
            }
            #[allow(unreachable_code)]
            Ok::<(), MetaError>(())
        };
        tokio::select! {
            r = run => if let Err(e) = r {
                tracing::warn!(error = %e, "shard watch failed; resyncing");
            },
            _ = s.resync.notified() => continue,
            _ = stop.changed() => return,
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = stop.changed() => return,
        }
    }
}

/// What this node should do with a shard.
#[derive(Clone)]
enum Desire {
    /// Serve it: Non-HA owner or HA primary.
    Host(ShardRecord),
    /// Keep its WAL as an HA backup (also every log member while `FENCING`).
    Backup(ShardRecord),
}

fn params(r: &ShardRecord) -> ShardParams {
    ShardParams {
        tenant_id: r.tenant_id.clone(),
        table_name: r.table_name.clone(),
        table_id: r.table_id.clone(),
        range: ShardRange {
            shard_id: r.shard_id,
            hash_start: r.hash_start,
            hash_end: r.hash_end,
        },
        epoch: r.epoch,
        sync: match r.wal_sync {
            cheaptable_meta::WalSync::Fsync => WalSync::Fsync,
            cheaptable_meta::WalSync::Buffered => WalSync::Buffered,
        },
        default_ttl_ms: r.default_ttl_sec.saturating_mul(1000),
        idle_park_after: Some(Duration::from_secs(r.idle_park_after_seconds)),
        replicas: r.ha_mode.is_ha().then(|| r.replicas.clone()),
        learners: learners(r),
        cache_bytes: r.max_cache_bytes,
    }
}

fn desire(r: &ShardRecord, me: &str) -> Option<Desire> {
    match (r.role_of(me), r.state) {
        (Some(Role::Primary | Role::NonHaOwner), ShardState::Creating | ShardState::Active) => {
            Some(Desire::Host(r.clone()))
        }
        (Some(Role::Backup), ShardState::Creating | ShardState::Active | ShardState::Moving) => {
            Some(Desire::Backup(r.clone()))
        }
        (Some(_), ShardState::Fencing) if r.ha_mode.is_ha() => Some(Desire::Backup(r.clone())),
        _ => None,
    }
}

/// State owned by the reconcile task.
#[derive(Default)]
struct Local {
    /// Reports published under `lease`.
    reports: HashMap<Key, ShardReport>,
    lease: Option<i64>,
    /// Shards whose close failed: the WAL still holds frames not in S3.
    pending_release: HashMap<Key, ShardParams>,
    /// Open failures: when to try again.
    retry_at: HashMap<Key, (Instant, u32)>,
    /// Shards another writer claimed (SlateDB `Fenced`), by the epoch this node
    /// held: never reopened at that epoch.
    fenced: HashMap<Key, u64>,
}

impl Local {
    fn backoff(&mut self, key: &Key) {
        let n = self.retry_at.get(key).map_or(0, |(_, n)| *n) + 1;
        let backoff = Duration::from_millis(250 * (1 << n.min(6)));
        self.retry_at
            .insert(key.clone(), (Instant::now() + backoff, n));
    }

    fn waiting(&self, key: &Key) -> bool {
        self.retry_at
            .get(key)
            .is_some_and(|(at, _)| Instant::now() < *at)
    }
}

async fn reconcile_loop(s: Arc<Shared>, mut stop: watch::Receiver<bool>) {
    let mut local = Local::default();
    loop {
        tokio::select! {
            _ = s.wake.notified() => {}
            _ = tokio::time::sleep(s.cfg.resync_every) => {}
            _ = stop.changed() => return,
        }
        reconcile(&s, &mut local).await;
    }
}

async fn reconcile(s: &Arc<Shared>, local: &mut Local) {
    let node = &s.node;
    let lease = *s.lease.borrow();
    let Some(lease) = lease else {
        return; // not registered yet
    };
    if local.lease != Some(lease) {
        // Reports under an older lease are gone with it.
        local.reports.clear();
        local.lease = Some(lease);
    }
    let Some(assigned) = s.assignments.lock().unwrap().clone() else {
        return; // not synced yet
    };
    // After a lost lease the cached view may predate a move: until a new
    // snapshot only close shards (never open, reopen, delete WALs or report).
    let fresh = s.synced.load(Ordering::Acquire) >= s.want_sync.load(Ordering::Acquire);
    let me = s.cfg.node_id.as_str();
    // Shards whose new primary waits for this node to flush and withdraw.
    let awaited: HashSet<Key> = assigned
        .values()
        .filter(|r| r.state == ShardState::Moving && r.handoff_from.as_deref() == Some(me))
        .map(|r| (r.table_id.clone(), r.shard_id))
        .collect();
    let mut desired: HashMap<Key, Desire> = HashMap::new();
    for r in assigned.values() {
        if let Some(d) = desire(r, me) {
            desired.insert((r.table_id.clone(), r.shard_id), d);
        }
    }
    let hosts = |k: &Key| matches!(desired.get(k), Some(Desire::Host(_)));

    // 0. Drop shards another writer claimed. Their WAL tail can never reach S3.
    for sh in node.shards() {
        if !sh.is_fenced().await {
            continue;
        }
        let key = (sh.table_id.clone(), sh.shard_id());
        tracing::error!(table = %sh.table_id, shard = sh.shard_id(), epoch = sh.epoch,
            "another node took over this shard; dropping it and any writes not yet in S3");
        let _ = node.close_shard(&key.0, key.1).await;
        local.fenced.insert(key.clone(), sh.epoch);
        local.pending_release.remove(&key);
        if desired.contains_key(&key) {
            // Still a log member (e.g. now a backup): keep the WAL.
            continue;
        }
        finish_release(s, local, &key).await;
    }

    // 1. Close what this node must not serve (any more, or at this epoch). A
    //    shard it now backs up (demoted, or FENCING) keeps its WAL.
    let mut closing = JoinSet::new();
    for sh in node.shards() {
        let key = (sh.table_id.clone(), sh.shard_id());
        let keep = match desired.get(&key) {
            Some(Desire::Host(r)) => r.epoch == sh.epoch && sh.failure().is_none(),
            _ => false,
        };
        if keep {
            continue;
        }
        let releasing = !desired.contains_key(&key);
        let p = sh.params();
        if let Some(why) = sh.failure() {
            tracing::warn!(table = %sh.table_id, shard = sh.shard_id(), %why, "closing failed shard");
        }
        let node = Arc::clone(node);
        closing.spawn(async move {
            let r = node.close_shard(&key.0, key.1).await;
            (key, p, releasing, r)
        });
    }
    while let Some(Ok((key, p, releasing, r))) = closing.join_next().await {
        match r {
            Some(Ok(())) | None => {
                if releasing {
                    finish_release(s, local, &key).await;
                }
            }
            Some(Err(e)) if is_fenced(&e) => {
                tracing::error!(table = %key.0, shard = key.1,
                    "another node took over this shard; dropping writes not yet in S3");
                local.fenced.insert(key.clone(), p.epoch);
                if releasing {
                    finish_release(s, local, &key).await;
                }
            }
            Some(Err(e)) if releasing && fresh && !awaited.contains(&key) => {
                // Nobody waits for this flush: the shard was handed over without
                // this node, or deleted. Reopening to retry could fence the new owner.
                tracing::error!(table = %key.0, shard = key.1, error = %e,
                    "closing a released shard failed and no node waits for it; dropping its WAL");
                finish_release(s, local, &key).await;
            }
            Some(Err(e)) => {
                tracing::error!(table = %key.0, shard = key.1, error = %e,
                    "closing shard failed; keeping its WAL");
                if releasing {
                    local.pending_release.insert(key.clone(), p);
                    report(
                        s,
                        local,
                        &key,
                        failed_report(me, &key, 0, Role::Primary, &e.to_string()),
                    )
                    .await;
                }
            }
        }
    }
    // 1b. Stop backing up shards this node is no longer a member of.
    for b in node.backups() {
        let key = (b.table_id.clone(), b.shard_id);
        if desired.contains_key(&key) {
            continue;
        }
        if let Some(Err(e)) = node.close_backup(&key.0, key.1).await {
            tracing::warn!(table = %key.0, shard = key.1, error = %e, "closing backup failed");
        }
        if fresh {
            finish_release(s, local, &key).await;
        }
    }

    if !fresh {
        return;
    }

    // 2. Retry releases whose flush failed: reopen from the WAL, close again.
    for (key, p) in std::mem::take(&mut local.pending_release) {
        if desired.contains_key(&key) {
            continue; // a member again: the WAL stays
        }
        if !awaited.contains(&key) {
            tracing::error!(table = %key.0, shard = key.1,
                "no node waits for this release any more; dropping its WAL");
            finish_release(s, local, &key).await;
            continue;
        }
        let r = match node.open_shard(p.clone()).await {
            Ok(_) => node.close_shard(&key.0, key.1).await.unwrap_or(Ok(())),
            Err(e) => Err(e),
        };
        match r {
            Ok(()) => finish_release(s, local, &key).await,
            Err(e) if is_fenced(&e) => {
                local.fenced.insert(key.clone(), p.epoch);
                finish_release(s, local, &key).await;
            }
            Err(e) => {
                tracing::warn!(table = %key.0, shard = key.1, error = %e, "release still failing");
                local.pending_release.insert(key, p);
            }
        }
    }

    // 3. Delete WAL directories of shards this node neither hosts nor holds.
    let hosted: HashSet<Key> = node
        .shards()
        .iter()
        .map(|sh| (sh.table_id.clone(), sh.shard_id()))
        .chain(
            node.backups()
                .iter()
                .map(|b| (b.table_id.clone(), b.shard_id)),
        )
        .collect();
    for key in node.local_wal_dirs() {
        if !desired.contains_key(&key)
            && !hosted.contains(&key)
            && !local.pending_release.contains_key(&key)
        {
            tracing::info!(table = %key.0, shard = key.1, "removing WAL of a shard this node no longer owns");
            if let Err(e) = node.remove_wal(&key.0, key.1) {
                tracing::warn!(error = %e, "removing WAL directory failed");
            }
        }
    }

    // 4. Open what this node must serve, and back up what it must hold.
    local
        .fenced
        .retain(|k, e| matches!(desired.get(k), Some(Desire::Host(r)) if r.epoch <= *e));
    let mut opening = JoinSet::new();
    for (key, d) in &desired {
        let r = match d {
            Desire::Host(r) => r,
            Desire::Backup(r) => {
                if node
                    .backup(&key.0, key.1)
                    .is_some_and(|b| b.accepted_epoch() >= r.epoch)
                    || local.waiting(key)
                {
                    continue;
                }
                let node = Arc::clone(node);
                let (key, r) = (key.clone(), r.clone());
                opening.spawn(async move {
                    let res = node.open_backup(&key.0, key.1, r.epoch).await.map(|_| ());
                    (key, r, res)
                });
                continue;
            }
        };
        if node
            .release_floor(&key.0, key.1)
            .is_some_and(|f| r.epoch < f)
        {
            // Released for a drain. Still assigned here after the hold, by a read
            // of etcd that began after it: the move was never committed.
            let read = *s.snapshot_at.lock().unwrap();
            if read.is_some_and(|t| node.lift_release(&key.0, key.1, t)) {
                tracing::warn!(table = %r.table_name, shard = r.shard_id,
                    "a drain released this shard but never moved it; serving it again");
            } else {
                if node.release_hold_over(&key.0, key.1, Instant::now()) {
                    s.resync.notify_one(); // a read that can tell
                }
                continue;
            }
        }
        if local.fenced.contains_key(key) {
            // Assigned at the epoch another writer fenced: never open it again.
            if !local
                .reports
                .get(key)
                .is_some_and(|c| c.state == ReportState::Failed)
            {
                let why = format!("fenced by another writer at epoch {}", r.epoch);
                tracing::error!(table = %r.table_name, shard = r.shard_id, "{why}; not reopening");
                let role = r.role_of(me).unwrap_or(Role::Primary);
                report(s, local, key, failed_report(me, key, r.epoch, role, &why)).await;
            }
            continue;
        }
        if r.role_of(me).is_some_and(|role| role != Role::Backup) {
            node.set_memtable_cap(&r.tenant_id, r.max_memtable_bytes);
        }
        if let Some(sh) = node.shard(&key.0, key.1) {
            // Settings that apply live.
            let ttl = r.default_ttl_sec.saturating_mul(1000);
            if sh.default_ttl_ms() != ttl {
                sh.set_default_ttl_ms(ttl);
            }
            sh.set_replicas(&r.replicas, &learners(r));
            continue;
        }
        if local.waiting(key) {
            continue;
        }
        let node = Arc::clone(node);
        let (key, r) = (key.clone(), r.clone());
        opening.spawn(async move {
            let res = node.open_shard(params(&r)).await.map(|sh| {
                tracing::info!(table = %r.table_name, shard = r.shard_id, epoch = r.epoch,
                    replayed = sh.recovery.replayed, ha = sh.is_ha(), "hosting shard");
            });
            (key, r, res)
        });
    }
    while let Some(Ok((key, r, res))) = opening.join_next().await {
        let role = r.role_of(me).unwrap_or(Role::Primary);
        match res {
            Ok(()) => {
                local.retry_at.remove(&key);
            }
            Err(crate::error::NodeError::NeedsEpoch { epoch }) => {
                local.backoff(&key);
                tracing::warn!(table = %r.table_name, shard = r.shard_id, epoch,
                    "this primary already opened at its epoch; asking for a failover");
                let mut rep = ready_report(me, &key, epoch, role, 0);
                rep.state = ReportState::NeedsEpoch;
                report(s, local, &key, rep).await;
            }
            Err(e) => {
                local.backoff(&key);
                tracing::warn!(table = %r.table_name, shard = r.shard_id, error = %e,
                    ?role, "opening shard failed");
                report(
                    s,
                    local,
                    &key,
                    failed_report(me, &key, r.epoch, role, &e.to_string()),
                )
                .await;
            }
        }
    }

    // 5. Reports: READY for every shard served (an HA primary once ready) and
    //    every backup held.
    let mut want: HashMap<Key, ShardReport> = HashMap::new();
    for sh in node.shards() {
        let key = (sh.table_id.clone(), sh.shard_id());
        let Some(Desire::Host(r)) = desired.get(&key) else {
            continue;
        };
        if !sh.is_ready() {
            continue;
        }
        let role = r.role_of(me).unwrap_or(Role::Primary);
        let mut rep = ready_report(me, &key, sh.epoch, role, sh.applied_lsn());
        rep.caught_up = sh.replicator().map(|r| r.caught_up()).unwrap_or_default();
        want.insert(key.clone(), rep);
    }
    for b in node.backups() {
        let key = (b.table_id.clone(), b.shard_id);
        let Some(Desire::Backup(r)) = desired.get(&key) else {
            continue;
        };
        let lsn = b.position().await.map_or(0, |p| p.lsn);
        want.insert(
            key.clone(),
            ready_report(me, &key, r.epoch, Role::Backup, lsn),
        );
    }
    for (key, rep) in &want {
        let same = local.reports.get(key).is_some_and(|cur| {
            (cur.epoch, cur.role, cur.state, &cur.caught_up)
                == (rep.epoch, rep.role, rep.state, &rep.caught_up)
        });
        if !same {
            report(s, local, key, rep.clone()).await;
        }
    }
    // Withdraw reports for shards neither served, backed up, failing to open
    // (or asking for a new epoch), nor waiting for a release retry.
    let stale: Vec<Key> = local
        .reports
        .keys()
        .filter(|k| {
            !want.contains_key(*k)
                && !local.pending_release.contains_key(*k)
                && !local.fenced.contains_key(*k)
                && !(desired.contains_key(*k) && local.retry_at.contains_key(*k))
                && !(hosts(k) && node.shard(&k.0, k.1).is_some())
        })
        .cloned()
        .collect();
    for key in stale {
        withdraw(s, local, &key).await;
    }
}

fn is_fenced(e: &crate::error::NodeError) -> bool {
    matches!(
        e,
        crate::error::NodeError::Storage(cheaptable_storage::StorageError::Fenced)
    )
}

/// The shard is closed (flushed, or its tail abandoned): drop its WAL and
/// withdraw its report.
async fn finish_release(s: &Shared, local: &mut Local, key: &Key) {
    if let Err(e) = s.node.remove_wal(&key.0, key.1) {
        tracing::warn!(table = %key.0, shard = key.1, error = %e, "removing WAL directory failed");
    }
    local.retry_at.remove(key);
    tracing::info!(table = %key.0, shard = key.1, "released shard");
    withdraw(s, local, key).await;
}

fn learners(r: &ShardRecord) -> Vec<crate::primary::Learner> {
    r.joining
        .iter()
        .map(|j| (j.node_id.clone(), j.replaces.clone()))
        .collect()
}

fn ready_report(me: &str, key: &Key, epoch: u64, role: Role, applied_lsn: u64) -> ShardReport {
    ShardReport {
        node_id: me.to_owned(),
        table_id: key.0.clone(),
        shard_id: key.1,
        epoch,
        role,
        state: ReportState::Ready,
        applied_lsn,
        caught_up: vec![],
        error: None,
        updated_at_ms: now_ms(),
    }
}

fn failed_report(me: &str, key: &Key, epoch: u64, role: Role, error: &str) -> ShardReport {
    ShardReport {
        state: ReportState::Failed,
        error: Some(error.to_owned()),
        ..ready_report(me, key, epoch, role, 0)
    }
}

async fn report(s: &Shared, local: &mut Local, key: &Key, rep: ShardReport) {
    let Some(lease) = local.lease else { return };
    let k = s.meta.keys().report(&s.cfg.node_id, &key.0, key.1);
    match s.meta.put(&k, &rep, Some(lease)).await {
        Ok(_) => {
            local.reports.insert(key.clone(), rep);
        }
        Err(e) => tracing::warn!(key = %k, error = %e, "publishing shard report failed"),
    }
}

async fn withdraw(s: &Shared, local: &mut Local, key: &Key) {
    let k = s.meta.keys().report(&s.cfg.node_id, &key.0, key.1);
    match s.meta.delete(&k).await {
        Ok(_) => {
            local.reports.remove(key);
        }
        Err(e) => tracing::warn!(key = %k, error = %e, "withdrawing shard report failed"),
    }
}

/// `(total, free)` bytes of the file system holding `path` (0s if unknown).
pub fn disk_stats(path: &Path) -> (u64, u64) {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let mut p = path.to_path_buf();
        while !p.exists() {
            if !p.pop() {
                return (0, 0);
            }
        }
        let Ok(c) = std::ffi::CString::new(p.as_os_str().as_bytes()) else {
            return (0, 0);
        };
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `c` is a valid NUL-terminated path and `st` a valid out pointer.
        if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
            return (0, 0);
        }
        let frsize = st.f_frsize as u64;
        (st.f_blocks as u64 * frsize, st.f_bavail as u64 * frsize)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        (0, 0)
    }
}
