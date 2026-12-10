//! One hosted shard: Non-HA owner or HA primary (spec §3, §10.1, FR-2, FR-3).
//!
//! # Write pipeline
//! 1. Take the PartitionKey's lock (striped). It is held until step 5, so a
//!    read-check-write on one entity is serialized with every other write to its
//!    partition, in WAL order.
//! 2. Read the current entities and [plan](crate::ops::plan) the mutations
//!    (Insert/If-Match/size checks). An EGT is planned as a whole: any failure
//!    aborts it before anything is logged.
//! 3. Under the shard's sequencer lock: assign the next LSN, build the CTWL frame,
//!    and queue it on the WAL ([`Wal::submit_raw`]). LSN order = WAL order.
//! 4. `FSYNC`: wait for the frame's `fdatasync`. `BUFFERED`: don't; a background
//!    task watches the sync and fails the shard if it errors. HA: the frame also
//!    goes to both backups ([`Replicator`]); wait for the local `fdatasync` *and*
//!    one backup's (FR-2.2).
//! 5. Apply the frame to SlateDB as one `WriteBatch`, in LSN order (each write waits
//!    for its predecessor's apply), then acknowledge.
//!
//! In `FSYNC` mode nothing becomes visible to readers before it is durable on NVMe.
//! A WAL or apply failure leaves a hole in the LSN sequence, so it *fails* the
//! shard: every later request gets `Unavailable` until the shard is reopened,
//! which recovers from disk (the cluster agent does that; static mode needs a
//! restart).
//!
//! # Closing
//! Every operation holds the shard's gate for reading; [`Shard::close`] takes it
//! for writing, so it waits for in-flight writes to be applied, and afterwards
//! every operation fails with [`NodeError::ShardClosed`]. Nothing can reopen the
//! parked SlateDB handle of a closed shard, which matters once another node owns
//! the shard.
//!
//! # Recovery
//! [`Shard::open`] opens SlateDB (its applied position is the last LSN in S3), opens
//! the WAL from there, and replays every frame above it. With an intact NVMe
//! nothing acknowledged is lost; with a wiped one, the shard restarts from S3
//! and loses at most the un-flushed tail (spec §3.1).
//!
//! # WAL truncation
//! [`Shard::maintain`] truncates the WAL up to the LSN durable in S3 and parks the
//! shard when idle. An HA primary passes the point on to its backups.
//!
//! # HA primary
//! Only frames on two disks may reach SlateDB (and so S3): a failover winner
//! has every such frame, so S3 never gets ahead of the log that survives.
//!
//! * **Opening.** A primary writes new frames at an epoch only in its first
//!   open at that epoch ([`ShardStore::claim_new`]); a reopen (restart,
//!   failure) fails with [`NodeError::NeedsEpoch`] and the controller fails the
//!   shard over to a new epoch. Frames found in the local WAL above S3 are not
//!   replayed straight away: they go to the backups first, followed by a
//!   *promotion marker* (an empty frame at the new epoch). Once a backup has
//!   fsynced the marker the tail is applied and the shard turns ready. (As in
//!   Raft, a new primary counts nothing from an older epoch as committed until
//!   a frame of its own epoch is.)
//! * **Serving** requires a backup to have confirmed the epoch within the read
//!   lease (see [`crate::primary`]); otherwise requests fail `Unavailable`.
//! * **Fencing.** [`Shard::fence`] (failover) and a backup reporting a newer
//!   epoch make every request fail with `STALE_EPOCH`.

use std::ops::Bound;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use cheaptable_core::entity::{EgtOpRef, MAX_EGT_BYTES, validate_egt};
use cheaptable_core::shard::{ShardRange, partition_hash};
use cheaptable_core::value::StoredValue;
use cheaptable_storage::{
    Mutation, Page, Position, ShardState, ShardStore, decode_batch, encode_batch,
};
use cheaptable_wal::{DurableAck, Frame, FrameFlags, Wal, WalConfig};
use tokio::sync::{OwnedMutexGuard, RwLock, RwLockReadGuard, watch};

use crate::config::WalSync;
use crate::error::{NodeError, Result};
use crate::ops::{OpError, WriteOp, plan, validate};
use crate::primary::{ReplError, Replicator, ReplicatorSpec};
use crate::replication::{PeerDirectory, ReplConfig};

const PK_LOCK_STRIPES: usize = 256;

/// How long [`Shard::close`] waits for in-flight writes before failing them
/// (an HA write can wait for a backup indefinitely).
const CLOSE_WAIT: Duration = Duration::from_secs(5);

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

fn encode(f: &Frame) -> Bytes {
    let mut buf = BytesMut::with_capacity(f.encoded_len());
    f.encode(&mut buf);
    buf.freeze()
}

/// A shard's identity and settings, for [`Shard::open_ha`].
struct Parts {
    tenant_id: String,
    table_name: String,
    table_id: String,
    range: ShardRange,
    epoch: u64,
    sync: WalSync,
    default_ttl_ms: u64,
    cache_bytes: Option<u64>,
}

#[allow(clippy::too_many_arguments)]
fn spec_parts(
    tenant_id: &str,
    table_name: &str,
    table_id: &str,
    range: ShardRange,
    epoch: u64,
    sync: WalSync,
    default_ttl_ms: u64,
    cache_bytes: Option<u64>,
) -> Parts {
    Parts {
        tenant_id: tenant_id.to_owned(),
        table_name: table_name.to_owned(),
        table_id: table_id.to_owned(),
        range,
        epoch,
        sync,
        default_ttl_ms,
        cache_bytes,
    }
}

/// Everything needed to open one shard.
pub struct ShardSpec {
    pub tenant_id: String,
    pub table_name: String,
    pub table_id: String,
    pub range: ShardRange,
    pub epoch: u64,
    pub sync: WalSync,
    pub default_ttl_ms: u64,
    pub wal_dir: PathBuf,
    pub wal_config: WalConfig,
    /// HA primary: replicate to these backups.
    pub ha: Option<HaSpec>,
    /// The tenant's own block cache size, if it has one (kept for reopens).
    pub cache_bytes: Option<u64>,
}

/// What an HA primary needs beyond a Non-HA owner.
pub struct HaSpec {
    pub node_id: String,
    pub replicas: Vec<String>,
    /// Joining backups and whom they replace.
    pub learners: Vec<crate::primary::Learner>,
    pub peers: Arc<PeerDirectory>,
    pub config: ReplConfig,
}

#[derive(Debug, Clone, Default)]
struct Applied {
    lsn: u64,
    failed: Option<Arc<str>>,
}

/// What recovery did, for logs and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryInfo {
    /// Last LSN found in S3.
    pub s3_lsn: u64,
    /// Frames replayed from the WAL.
    pub replayed: usize,
    /// The WAL ended in a torn frame that was cut off.
    pub torn_tail: bool,
}

pub struct Shard {
    /// The tenant's own block cache size, if any.
    cache_bytes: Option<u64>,
    pub tenant_id: String,
    pub table_name: String,
    pub table_id: String,
    pub range: ShardRange,
    pub epoch: u64,
    pub sync: WalSync,
    default_ttl_ms: AtomicU64,
    /// `true` once closed; see the module docs.
    gate: RwLock<bool>,
    wal: Wal,
    store: ShardStore,
    /// Next LSN to assign; held only while building + queueing a frame.
    seq: Mutex<Sequencer>,
    applied: watch::Sender<Applied>,
    pk_locks: Vec<Arc<tokio::sync::Mutex<()>>>,
    etag_clock: AtomicU64,
    truncated_lsn: AtomicU64,
    pub recovery: RecoveryInfo,
    /// HA primary only.
    repl: Option<Arc<Replicator>>,
    /// Serving (an HA primary turns ready once its WAL tail is replicated).
    ready: watch::Sender<bool>,
    /// Non-zero once fenced for a failover at that epoch.
    fenced_at: AtomicU64,
}

struct Sequencer {
    next_lsn: u64,
    last_ts: u64,
}

impl Shard {
    /// Opens the shard and recovers it: S3 state, then WAL replay. An HA
    /// primary replays in the background (see the module docs) and serves once
    /// [`Self::is_ready`].
    pub async fn open(spec: ShardSpec, store: ShardStore) -> Result<Arc<Shard>> {
        if spec.ha.is_some() && !store.claim_new().await? {
            return Err(NodeError::NeedsEpoch { epoch: spec.epoch });
        }
        let s3 = store.open().await?;
        if s3.epoch > spec.epoch {
            return Err(NodeError::StaleEpoch { current: s3.epoch });
        }
        let (wal, rec) = Wal::open(&spec.wal_dir, spec.wal_config.clone(), s3.lsn).await?;
        if rec.last.epoch > spec.epoch {
            let _ = wal.close().await;
            return Err(NodeError::StaleEpoch {
                current: rec.last.epoch,
            });
        }
        // Reject any frame from an older epoch from now on (FR-4.2).
        wal.fence(spec.epoch).await?;
        if let Some(ha) = spec.ha {
            return Self::open_ha(
                spec_parts(
                    &spec.tenant_id,
                    &spec.table_name,
                    &spec.table_id,
                    spec.range,
                    spec.epoch,
                    spec.sync,
                    spec.default_ttl_ms,
                    spec.cache_bytes,
                ),
                ha,
                store,
                wal,
                rec,
                s3,
            )
            .await;
        }
        let replayed = rec.frames.len();
        for f in &rec.frames {
            let muts = decode_batch(&f.payload)?;
            let pos = Position {
                epoch: f.header.epoch,
                lsn: f.header.lsn,
            };
            store.apply(pos, &muts).await?;
        }
        let applied = store.applied_position().await?;
        if applied.lsn + 1 != rec.next_lsn {
            return Err(NodeError::Unavailable(format!(
                "recovery mismatch: applied LSN {} but WAL continues at {}",
                applied.lsn, rec.next_lsn
            )));
        }
        let recovery = RecoveryInfo {
            s3_lsn: s3.lsn,
            replayed,
            torn_tail: rec.torn_tail,
        };
        tracing::info!(
            table = %spec.table_id, shard = spec.range.shard_id, epoch = spec.epoch,
            ?recovery, next_lsn = rec.next_lsn, wal = wal.backend(), "shard recovered"
        );
        Ok(Arc::new(Shard {
            cache_bytes: spec.cache_bytes,
            tenant_id: spec.tenant_id,
            table_name: spec.table_name,
            table_id: spec.table_id,
            range: spec.range,
            epoch: spec.epoch,
            sync: spec.sync,
            default_ttl_ms: AtomicU64::new(spec.default_ttl_ms),
            gate: RwLock::new(false),
            wal,
            store,
            seq: Mutex::new(Sequencer {
                next_lsn: rec.next_lsn,
                last_ts: 0,
            }),
            applied: watch::Sender::new(Applied {
                lsn: applied.lsn,
                failed: None,
            }),
            pk_locks: (0..PK_LOCK_STRIPES)
                .map(|_| Arc::new(tokio::sync::Mutex::new(())))
                .collect(),
            etag_clock: AtomicU64::new(now_us()),
            truncated_lsn: AtomicU64::new(s3.lsn),
            recovery,
            repl: None,
            ready: watch::Sender::new(true),
            fenced_at: AtomicU64::new(0),
        }))
    }

    async fn open_ha(
        p: Parts,
        ha: HaSpec,
        store: ShardStore,
        wal: Wal,
        rec: cheaptable_wal::Recovery,
        s3: Position,
    ) -> Result<Arc<Shard>> {
        let marker = rec.next_lsn;
        let tail = rec
            .frames
            .iter()
            .map(|f| (f.header.lsn, encode(f)))
            .collect();
        let repl = Replicator::start(
            ReplicatorSpec {
                table_id: p.table_id.clone(),
                shard_id: p.range.shard_id,
                epoch: p.epoch,
                node_id: ha.node_id,
                replicas: ha.replicas,
                learners: ha.learners,
                flushed_lsn: s3.lsn,
                tail,
                last_lsn: marker - 1,
            },
            wal.clone(),
            ha.peers,
            ha.config,
        );
        // The promotion marker: an empty frame at this epoch after the tail.
        let ts = now_ms() as u64;
        let payload = Bytes::from(encode_batch(&[]).map_err(NodeError::Storage)?);
        let frame = Frame::new(
            FrameFlags(FrameFlags::CHECKPOINT_MARKER),
            p.epoch,
            marker,
            ts,
            payload,
        );
        let bytes = encode(&frame);
        let ack = match wal.submit_raw(p.epoch, marker, bytes.clone()) {
            Ok(a) => a,
            Err(e) => {
                repl.stop();
                let _ = wal.close().await;
                return Err(e.into());
            }
        };
        repl.push(marker, bytes);
        let recovery = RecoveryInfo {
            s3_lsn: s3.lsn,
            replayed: rec.frames.len(),
            torn_tail: rec.torn_tail,
        };
        tracing::info!(table = %p.table_id, shard = p.range.shard_id, epoch = p.epoch,
            ?recovery, marker, wal = wal.backend(), "HA primary opened; replicating its tail");
        let shard = Arc::new(Shard {
            cache_bytes: p.cache_bytes,
            tenant_id: p.tenant_id,
            table_name: p.table_name,
            table_id: p.table_id,
            range: p.range,
            epoch: p.epoch,
            sync: p.sync,
            default_ttl_ms: AtomicU64::new(p.default_ttl_ms),
            gate: RwLock::new(false),
            wal,
            store,
            seq: Mutex::new(Sequencer {
                next_lsn: marker + 1,
                last_ts: ts,
            }),
            applied: watch::Sender::new(Applied {
                lsn: s3.lsn,
                failed: None,
            }),
            pk_locks: (0..PK_LOCK_STRIPES)
                .map(|_| Arc::new(tokio::sync::Mutex::new(())))
                .collect(),
            etag_clock: AtomicU64::new(now_us()),
            truncated_lsn: AtomicU64::new(s3.lsn),
            recovery,
            repl: Some(repl),
            ready: watch::Sender::new(false),
            fenced_at: AtomicU64::new(0),
        });
        tokio::spawn(Arc::clone(&shard).recover_tail(rec.frames, marker, ack));
        Ok(shard)
    }

    /// HA open, in the background: once a backup holds the promotion marker
    /// (and so the whole tail), apply the tail and turn ready.
    async fn recover_tail(self: Arc<Self>, frames: Vec<Frame>, marker: u64, ack: DurableAck) {
        let Ok(_open) = self.enter().await else {
            return;
        };
        let r: std::result::Result<(), String> = async {
            ack.wait()
                .await
                .map_err(|e| format!("WAL append of the promotion marker failed: {e}"))?;
            self.wait_quorum(marker)
                .await
                .map_err(|e| format!("replicating the WAL tail: {e}"))?;
            for f in frames.iter() {
                let muts = decode_batch(&f.payload).map_err(|e| e.to_string())?;
                let pos = Position {
                    epoch: f.header.epoch,
                    lsn: f.header.lsn,
                };
                self.store
                    .apply(pos, &muts)
                    .await
                    .map_err(|e| e.to_string())?;
                self.applied.send_modify(|a| a.lsn = f.header.lsn);
            }
            let pos = Position {
                epoch: self.epoch,
                lsn: marker,
            };
            self.store
                .apply(pos, &[])
                .await
                .map_err(|e| e.to_string())?;
            self.applied.send_modify(|a| a.lsn = marker);
            let repl = self.repl.as_ref().expect("HA");
            while !repl.lease_valid() {
                if let Some(why) = self.failure() {
                    return Err(why.to_string());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        }
        .await;
        match r {
            Ok(()) => {
                tracing::info!(table = %self.table_id, shard = self.shard_id(), epoch = self.epoch,
                    replayed = frames.len(), "HA primary ready");
                self.ready.send_replace(true);
            }
            Err(why) if self.failure().is_some() || self.fenced_at.load(Ordering::Acquire) > 0 => {
                tracing::debug!(table = %self.table_id, shard = self.shard_id(), %why,
                    "HA primary stopped before it was ready");
            }
            Err(why) => {
                self.fail(why);
            }
        }
    }

    pub fn shard_id(&self) -> u32 {
        self.range.shard_id
    }

    /// Whether `pk` hashes into this shard's range.
    pub fn owns(&self, pk: &str) -> bool {
        self.range.contains(partition_hash(pk))
    }

    /// Last LSN applied to the MemTable (and acknowledged, in `FSYNC` mode durable).
    pub fn applied_lsn(&self) -> u64 {
        self.applied.borrow().lsn
    }

    pub fn store(&self) -> &ShardStore {
        &self.store
    }

    /// The table's default TTL changed (UpdateTable); applies to later writes.
    pub fn set_default_ttl_ms(&self, ms: u64) {
        self.default_ttl_ms.store(ms, Ordering::Relaxed);
    }

    pub fn default_ttl_ms(&self) -> u64 {
        self.default_ttl_ms.load(Ordering::Relaxed)
    }

    /// Why the shard failed, if it did; it must be reopened to recover.
    pub fn failure(&self) -> Option<Arc<str>> {
        self.applied.borrow().failed.clone()
    }

    /// What reopening this shard as it is takes.
    pub fn params(&self) -> crate::node::ShardParams {
        crate::node::ShardParams {
            tenant_id: self.tenant_id.clone(),
            table_name: self.table_name.clone(),
            table_id: self.table_id.clone(),
            range: self.range,
            epoch: self.epoch,
            sync: self.sync,
            default_ttl_ms: self.default_ttl_ms(),
            idle_park_after: Some(self.store.config().idle_park_after),
            replicas: self.repl.as_ref().map(|r| r.replicas()),
            learners: self.repl.as_ref().map(|r| r.learners()).unwrap_or_default(),
            cache_bytes: self.cache_bytes,
        }
    }

    /// An HA primary (as opposed to a Non-HA owner).
    pub fn is_ha(&self) -> bool {
        self.repl.is_some()
    }

    /// Serving: always for a Non-HA owner; for an HA primary once its WAL tail
    /// is replicated and applied.
    pub fn is_ready(&self) -> bool {
        *self.ready.borrow()
    }

    pub async fn wait_ready(&self) -> Result<()> {
        let mut rx = self.ready.subscribe();
        let mut applied = self.applied.subscribe();
        tokio::select! {
            r = rx.wait_for(|r| *r) => r.map(|_| ()).map_err(|_| NodeError::Unavailable("shard dropped".into())),
            _ = applied.wait_for(|a| a.failed.is_some()) => Err(self.check_healthy().err().unwrap_or_else(|| NodeError::Unavailable("shard failed".into()))),
        }
    }

    /// The HA replicator, if any.
    pub fn replicator(&self) -> Option<&Arc<Replicator>> {
        self.repl.as_ref()
    }

    /// The backup set changed (same epoch): healing or a drained backup;
    /// `learners` are joining backups, not counted yet.
    pub fn set_replicas(&self, ids: &[String], learners: &[crate::primary::Learner]) {
        let mut want = learners.to_vec();
        want.sort();
        if let Some(r) = &self.repl
            && (r.replicas() != sorted(ids) || r.learners() != want)
        {
            tracing::info!(table = %self.table_id, shard = self.shard_id(), replicas = ?ids,
                ?learners, "backup set changed");
            r.set_members(ids, learners);
        }
    }

    pub fn wal(&self) -> &Wal {
        &self.wal
    }

    /// Failover (`FenceAndQueryTail`): stop serving for good, reject frames
    /// below `new_epoch`, and return the last durable frame of the local log.
    pub async fn fence(&self, new_epoch: u64) -> Result<cheaptable_wal::Position> {
        self.fenced_at.fetch_max(new_epoch, Ordering::AcqRel);
        if let Some(r) = &self.repl {
            r.stop();
        }
        self.stop_waiters(format!("fenced at epoch {new_epoch}"));
        Ok(self.wal.fence(new_epoch).await?)
    }

    /// Crash simulation (tests): stop replicating and serving at once,
    /// without flushing anything.
    pub fn kill(&self) {
        if let Some(r) = &self.repl {
            r.stop();
        }
        self.stop_waiters("node killed".into());
    }

    /// Fails waiting writes without logging a shard failure.
    fn stop_waiters(&self, why: String) {
        let why: Arc<str> = why.into();
        self.applied.send_if_modified(|a| {
            if a.failed.is_none() {
                a.failed = Some(why);
                true
            } else {
                false
            }
        });
    }

    /// A newer owner claimed the shard's SlateDB manifest: this handle can
    /// never write again, and reopening would fence that owner in turn. (A
    /// handle fenced by a stale writer instead fails the shard, which is
    /// reopened at the same epoch.)
    pub async fn is_fenced(&self) -> bool {
        if self.store.is_superseded() && self.failure().is_none() {
            self.fail("SlateDB handle fenced by a stale writer; reopening");
        }
        self.store.state().await == cheaptable_storage::ShardState::Fenced
    }

    pub async fn is_closed(&self) -> bool {
        *self.gate.read().await
    }

    /// Holds off [`Self::close`] for the guard's lifetime.
    async fn enter(&self) -> Result<RwLockReadGuard<'_, bool>> {
        let g = self.gate.read().await;
        if *g {
            return Err(NodeError::ShardClosed {
                current: self.epoch,
            });
        }
        Ok(g)
    }

    fn check_healthy(&self) -> Result<()> {
        let fenced = self.fenced_at.load(Ordering::Acquire);
        if fenced > 0 {
            return Err(NodeError::StaleEpoch { current: fenced });
        }
        if let Some(e) = self.repl.as_ref().and_then(|r| r.fenced_by()) {
            return Err(NodeError::StaleEpoch { current: e });
        }
        match &self.applied.borrow().failed {
            Some(why) => Err(NodeError::Unavailable(why.to_string())),
            None => Ok(()),
        }
    }

    /// An HA primary serves only once ready and while a backup confirms its
    /// epoch (read lease).
    fn check_serving(&self) -> Result<()> {
        self.check_healthy()?;
        if let Some(r) = &self.repl {
            if !self.is_ready() {
                return Err(NodeError::Unavailable(
                    "primary is replicating its WAL tail".into(),
                ));
            }
            if !r.lease_valid() {
                return Err(NodeError::Unavailable(
                    "no backup confirmed this primary's epoch recently".into(),
                ));
            }
        }
        Ok(())
    }

    async fn wait_quorum(&self, lsn: u64) -> Result<()> {
        let repl = self.repl.as_ref().expect("HA");
        let mut rx = self.applied.subscribe();
        tokio::select! {
            r = repl.wait_quorum(lsn) => r.map_err(|e| match e {
                ReplError::Fenced(current) => NodeError::StaleEpoch { current },
                ReplError::Stopped => self.check_healthy().err()
                    .unwrap_or_else(|| NodeError::Unavailable("replication stopped".into())),
            }),
            _ = rx.wait_for(|a| a.failed.is_some()) => Err(self.check_healthy().err()
                .unwrap_or_else(|| NodeError::Unavailable("shard failed".into()))),
        }
    }

    /// Marks the shard failed and wakes every waiter.
    fn fail(&self, why: impl std::fmt::Display) -> NodeError {
        let why: Arc<str> = why.to_string().into();
        self.applied.send_if_modified(|a| {
            if a.failed.is_none() {
                tracing::error!(table = %self.table_id, shard = self.shard_id(), %why, "shard failed");
                a.failed = Some(Arc::clone(&why));
                true
            } else {
                false
            }
        });
        NodeError::Unavailable(why.to_string())
    }

    async fn lock_pk(&self, pk: &str) -> OwnedMutexGuard<()> {
        let i = (partition_hash(pk) as usize) % PK_LOCK_STRIPES;
        Arc::clone(&self.pk_locks[i]).lock_owned().await
    }

    /// A fresh ETag: unique per shard, increasing, and greater than `current`.
    fn next_etag(&self, current: Option<u64>) -> u64 {
        let floor = now_us().max(current.map_or(0, |c| c.saturating_add(1)));
        let mut prev = self.etag_clock.load(Ordering::Relaxed);
        loop {
            let next = floor.max(prev + 1);
            match self.etag_clock.compare_exchange_weak(
                prev,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next,
                Err(p) => prev = p,
            }
        }
    }

    /// Executes writes: a single point operation (`egt == false`, one op) or an
    /// Entity Group Transaction. Returns each op's new ETag (`None` for deletes).
    ///
    /// Not cancel-safe once the frame is queued; callers run it in its own task.
    pub async fn write(self: &Arc<Self>, ops: Vec<WriteOp>, egt: bool) -> Result<Vec<Option<u64>>> {
        let _open = self.enter().await?;
        self.check_serving()?;
        let Some(first) = ops.first() else {
            return Err(OpError::Invalid("no operations".into()).into());
        };
        let batch_err = |index: usize, source: OpError| {
            if egt {
                NodeError::Batch { index, source }
            } else {
                NodeError::Op(source)
            }
        };
        if egt {
            let refs: Vec<_> = ops
                .iter()
                .map(|o| EgtOpRef {
                    partition_key: &o.pk,
                    row_key: &o.rk,
                    encoded_bytes: 0,
                })
                .collect();
            validate_egt(&refs).map_err(|e| OpError::Invalid(e.to_string()))?;
        } else if ops.len() != 1 {
            return Err(OpError::Invalid("expected one operation".into()).into());
        }
        for (i, o) in ops.iter().enumerate() {
            validate(o).map_err(|e| batch_err(i, e))?;
        }
        let pk = first.pk.clone();
        if !self.owns(&pk) {
            return Err(NodeError::WrongShard {
                shard_id: self.shard_id(),
            });
        }

        let _pk_guard = self.lock_pk(&pk).await;
        let now = now_ms();
        let mut muts = Vec::with_capacity(ops.len());
        let mut etags = Vec::with_capacity(ops.len());
        for (i, op) in ops.into_iter().enumerate() {
            let cur = self.store.get(&op.pk, &op.rk, now).await?;
            let etag = self.next_etag(cur.as_ref().map(|v| v.etag));
            let p = plan(op, cur.as_ref(), etag, now, self.default_ttl_ms())
                .map_err(|e| batch_err(i, e))?;
            muts.push(p.mutation);
            etags.push(p.etag);
        }
        let flags = if egt {
            FrameFlags(FrameFlags::EGT_ATOMIC_BATCH)
        } else {
            FrameFlags::default()
        };
        self.commit(muts, flags).await?;
        Ok(etags)
    }

    /// Logs one frame and applies it (steps 3–5 of the pipeline).
    async fn commit(self: &Arc<Self>, muts: Vec<Mutation>, flags: FrameFlags) -> Result<u64> {
        let payload = Bytes::from(encode_batch(&muts).map_err(NodeError::Storage)?);
        if payload.len() > MAX_EGT_BYTES + 64 * 1024 {
            return Err(OpError::Invalid("batch payload exceeds 4 MB".into()).into());
        }
        let (lsn, ack) = {
            let mut seq = self.seq.lock().expect("sequencer poisoned");
            self.check_healthy()?;
            let lsn = seq.next_lsn;
            let ts = (now_ms() as u64).max(seq.last_ts);
            let frame = Frame::new(flags, self.epoch, lsn, ts, payload);
            let mut buf = BytesMut::with_capacity(frame.encoded_len());
            frame.encode(&mut buf);
            let bytes = buf.freeze();
            let ack = self
                .wal
                .submit_raw(self.epoch, lsn, bytes.clone())
                .map_err(|e| self.fail(format!("WAL submit failed: {e}")))?;
            if let Some(r) = &self.repl {
                r.push(lsn, bytes);
            }
            seq.next_lsn += 1;
            seq.last_ts = ts;
            (lsn, ack)
        };
        match self.sync {
            _ if self.repl.is_some() => {
                let (local, quorum) = tokio::join!(ack.wait(), self.wait_quorum(lsn));
                if let Err(e) = local {
                    return Err(self.fail(format!("WAL append of LSN {lsn} failed: {e}")));
                }
                if let Err(e) = quorum {
                    // Later frames must not apply before this one: stop here.
                    self.stop_waiters(format!("LSN {lsn} was not replicated: {e}"));
                    return Err(e);
                }
            }
            WalSync::Fsync => {
                if let Err(e) = ack.wait().await {
                    return Err(self.fail(format!("WAL append of LSN {lsn} failed: {e}")));
                }
            }
            WalSync::Buffered => {
                let me = Arc::clone(self);
                tokio::spawn(async move {
                    if let Err(e) = ack.wait().await {
                        me.fail(format!("background WAL sync of LSN {lsn} failed: {e}"));
                    }
                });
            }
        }
        self.apply_in_order(lsn, &muts).await?;
        Ok(lsn)
    }

    async fn apply_in_order(&self, lsn: u64, muts: &[Mutation]) -> Result<()> {
        let mut rx = self.applied.subscribe();
        let state = rx
            .wait_for(|a| a.failed.is_some() || a.lsn + 1 >= lsn)
            .await
            .map_err(|_| NodeError::Unavailable("shard closed".into()))?
            .clone();
        if let Some(why) = state.failed {
            return Err(NodeError::Unavailable(why.to_string()));
        }
        let pos = Position {
            epoch: self.epoch,
            lsn,
        };
        if let Err(e) = self.store.apply(pos, muts).await {
            return Err(self.fail(format!("apply of LSN {lsn} failed: {e}")));
        }
        self.applied.send_modify(|a| a.lsn = lsn);
        Ok(())
    }

    /// Point read with lazy TTL.
    pub async fn get(&self, pk: &str, rk: &str) -> Result<Option<StoredValue>> {
        let _open = self.enter().await?;
        self.check_serving()?;
        Ok(self.store.get(pk, rk, now_ms()).await?)
    }

    /// RowKey range `[start, end)` within one partition, starting at `start`.
    pub async fn query(
        &self,
        pk: &str,
        start: Bound<&str>,
        end: Bound<&str>,
        limit: usize,
    ) -> Result<Page> {
        let _open = self.enter().await?;
        self.check_serving()?;
        Ok(self.store.query(pk, start, end, limit, now_ms()).await?)
    }

    /// Periodic housekeeping: truncate the WAL up to what is durable in S3, then
    /// park the shard if idle. Returns the WAL truncation point.
    pub async fn maintain(&self) -> Result<u64> {
        let _open = self.enter().await?;
        // Read the applied LSN *before* the state: if the store is parked now, every
        // apply that finished before this read went into a Db that has since been
        // closed, i.e. flushed to S3.
        let applied = self.applied_lsn();
        let flushed = match self.store.flushed_position_if_open().await? {
            Some(p) => p.lsn,
            None if self.store.state().await == ShardState::Parked => applied,
            None => 0,
        };
        if flushed > self.truncated_lsn.load(Ordering::Acquire) {
            self.wal.truncate(flushed).await?;
            self.truncated_lsn.store(flushed, Ordering::Release);
            if let Some(r) = &self.repl {
                r.set_flushed(flushed);
            }
        }
        if !self.is_ready() {
            return Ok(flushed); // recovering: the tail apply needs the Db open
        }
        self.store.maybe_park().await?;
        Ok(flushed)
    }

    /// Flushes the MemTable to S3 now (tests, graceful shutdown).
    pub async fn flush(&self) -> Result<u64> {
        let _open = self.enter().await?;
        Ok(self.store.flush().await?.lsn)
    }

    /// Graceful close: wait for in-flight operations, flush to S3, truncate the
    /// WAL, stop the journal. Afterwards every operation fails with
    /// [`NodeError::ShardClosed`]. A second call does nothing.
    ///
    /// On error the WAL keeps every frame not known to be in S3: reopening the
    /// shard from the same WAL directory recovers them.
    pub async fn close(&self) -> Result<()> {
        let mut closed = match tokio::time::timeout(CLOSE_WAIT, self.gate.write()).await {
            Ok(g) => g,
            Err(_) => {
                // Writes stuck waiting for a backup: fail them. Their frames
                // stay in the WAL, unapplied, for whoever opens it next.
                if let Some(r) = &self.repl {
                    r.stop();
                }
                self.stop_waiters("shard closing; write not replicated".into());
                self.gate.write().await
            }
        };
        if *closed {
            return Ok(());
        }
        *closed = true;
        let applied = self.applied_lsn();
        let stored = self.store.close().await;
        if let Some(r) = &self.repl {
            r.stop();
        }
        if stored.is_ok() && self.applied.borrow().failed.is_none() {
            self.wal.truncate(applied).await?;
        }
        let wal = self.wal.clone().close().await;
        stored?;
        wal?;
        Ok(())
    }
}

impl Drop for Shard {
    fn drop(&mut self) {
        if let Some(r) = &self.repl {
            r.stop();
        }
    }
}

fn sorted(ids: &[String]) -> Vec<String> {
    let mut v = ids.to_vec();
    v.sort();
    v.dedup();
    v
}
