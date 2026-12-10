//! HA primary fan-out (spec FR-1.3, FR-2.2, §10.3): one [`Replicator`] per
//! primary shard streams every WAL frame to both backups and tracks what each
//! has `fdatasync`ed.
//!
//! # Streams
//! One task per backup holds a `ReplicateBatch` stream. On (re)connect the
//! backup reports the last frame of its log, `(epoch, lsn)`. Every primary
//! opens at a given epoch at most once (the S3 epoch claim, see
//! `cheaptable_storage::store`), so `(epoch, lsn)` names one frame: if the
//! primary's log holds the same frame and nothing after it is in S3 yet, the
//! stream resumes after it; otherwise the backup is reset to the primary's S3
//! point and fed from there. Frames come from memory (a bounded buffer) or,
//! for a backup that fell behind, from the WAL on disk.
//!
//! # Quorum
//! [`Replicator::quorum`] is the highest LSN some backup has fsynced (each
//! backup's log is a prefix of the primary's, so it holds everything below).
//! The shard applies a frame to SlateDB, and acknowledges it, only once it is
//! durable locally and `quorum >= lsn`: 2 of 3 disks in different AZs.
//!
//! # Joining backups
//! A backup `L` that replaces backup `X` first joins as a learner: it gets
//! every frame like a backup, but does not count for the read lease (the
//! controller does not fence it in a failover). Until the controller swaps it
//! in, a frame counts as acknowledged by a backup only if the other backup
//! `B` has it, or both `X` and `L` do (joint quorum: `max(B, min(X, L))`, as
//! logs are prefixes of the primary's). So every acknowledged write is on a
//! majority of both `{P, B, X}` and `{P, B, L}`, and neither a failover
//! during the change nor the swap loses one. A learner that has everything
//! acknowledged is reported caught up ([`Replicator::caught_up`]); the
//! controller swaps it in then.
//!
//! # Read lease
//! Heartbeats go out every `heartbeat`; a backup echoes the id (the send time)
//! after checking it has not been fenced above this epoch. The primary serves
//! only while some backup confirmed its epoch within `read_lease`. The
//! controller waits at least that long after fencing the backups before it
//! promotes another member, so a deposed primary has stopped serving reads by
//! then (writes it cannot get acknowledged at all).
//!
//! A backup that answers `STALE_EPOCH` proves a newer epoch exists: the
//! replicator records it and the shard stops serving.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use cheaptable_proto::v1 as pb;
use cheaptable_wal::{TailReader, Wal};
use pb::replicate_request::Msg;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use crate::replication::{MAX_MESSAGE_BYTES, PeerDirectory, ReplConfig, current_epoch};

/// A joining backup and the backup it replaces.
pub type Learner = (String, String);

/// What a primary shard's replicator needs to start.
pub struct ReplicatorSpec {
    pub table_id: String,
    pub shard_id: u32,
    pub epoch: u64,
    pub node_id: String,
    pub replicas: Vec<String>,
    /// Joining backups (learners): streamed to, counted jointly with the
    /// backup each replaces (see the module docs).
    pub learners: Vec<Learner>,
    /// Highest LSN durable in S3: a reset backup starts after it.
    pub flushed_lsn: u64,
    /// Frames above `flushed_lsn` already in the local WAL, encoded, in order.
    pub tail: Vec<(u64, Bytes)>,
    /// LSN of the last frame in the local WAL.
    pub last_lsn: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplError {
    #[error("replication stopped")]
    Stopped,
    #[error("a backup is at epoch {0}: this primary was replaced")]
    Fenced(u64),
}

#[derive(Default)]
struct PeerStats {
    /// Highest LSN the backup fsynced, as part of this primary's log.
    acked: AtomicU64,
    /// Send time (ms on the replicator's clock) of the latest heartbeat the
    /// backup echoed; 0 = none.
    confirmed_ms: AtomicU64,
    connected: AtomicBool,
}

struct Peer {
    stats: Arc<PeerStats>,
    task: JoinHandle<()>,
}

/// A frame queued for the backups, with the trace context of its write.
type Queued = (u64, Bytes, String);

#[derive(Default)]
struct Buffer {
    frames: VecDeque<Queued>,
    bytes: usize,
}

impl Buffer {
    fn first(&self) -> Option<u64> {
        self.frames.front().map(|f| f.0)
    }

    fn get(&self, lsn: u64) -> Option<&Queued> {
        let first = self.first()?;
        let i = lsn.checked_sub(first)? as usize;
        self.frames.get(i)
    }

    fn pop_through(&mut self, lsn: u64) {
        while self.first().is_some_and(|f| f <= lsn) {
            if let Some((_, b, _)) = self.frames.pop_front() {
                self.bytes -= b.len();
            }
        }
    }
}

/// Fan-out of one primary shard's WAL to its backups.
pub struct Replicator {
    table_id: String,
    shard_id: u32,
    epoch: u64,
    node_id: String,
    wal: Wal,
    peers_dir: Arc<PeerDirectory>,
    cfg: ReplConfig,
    clock: Instant,
    buf: Mutex<Buffer>,
    last_lsn: watch::Sender<u64>,
    quorum: watch::Sender<u64>,
    flushed: watch::Sender<u64>,
    /// A backup knows a newer epoch.
    fenced: watch::Sender<Option<u64>>,
    stopped: watch::Sender<bool>,
    peers: Mutex<HashMap<String, Peer>>,
    /// Learners, by node, with the backup each replaces (module docs).
    learners: Mutex<HashMap<String, String>>,
}

/// Why a stream ended.
enum End {
    Stopped,
    Fenced(u64),
    Retry(String),
}

impl Replicator {
    pub fn start(
        spec: ReplicatorSpec,
        wal: Wal,
        peers_dir: Arc<PeerDirectory>,
        cfg: ReplConfig,
    ) -> Arc<Replicator> {
        let mut buf = Buffer::default();
        for (lsn, b) in spec.tail {
            buf.bytes += b.len();
            buf.frames.push_back((lsn, b, String::new()));
        }
        let r = Arc::new(Replicator {
            table_id: spec.table_id,
            shard_id: spec.shard_id,
            epoch: spec.epoch,
            node_id: spec.node_id,
            wal,
            peers_dir,
            cfg,
            clock: Instant::now(),
            buf: Mutex::new(buf),
            last_lsn: watch::Sender::new(spec.last_lsn),
            quorum: watch::Sender::new(spec.flushed_lsn),
            flushed: watch::Sender::new(spec.flushed_lsn),
            fenced: watch::Sender::new(None),
            stopped: watch::Sender::new(false),
            peers: Mutex::new(HashMap::new()),
            learners: Mutex::new(Default::default()),
        });
        r.set_members(&spec.replicas, &spec.learners);
        r
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    fn now_ms(&self) -> u64 {
        self.clock.elapsed().as_millis() as u64 + 1
    }

    /// Queues frame `lsn` for every backup. Call in LSN order (under the
    /// shard's sequencer lock), in the span of the write: its trace context
    /// travels with the frame.
    pub fn push(&self, lsn: u64, frame: Bytes) {
        let trace = cheaptable_obs::trace::current_traceparent().unwrap_or_default();
        {
            let mut b = self.buf.lock().unwrap();
            b.bytes += frame.len();
            b.frames.push_back((lsn, frame, trace));
            while b.bytes > self.cfg.buffer_bytes && b.frames.len() > 1 {
                if let Some((_, f, _)) = b.frames.pop_front() {
                    b.bytes -= f.len();
                }
            }
        }
        self.last_lsn.send_replace(lsn);
        self.record_lag();
    }

    fn labels(&self) -> [String; 2] {
        [self.table_id.clone(), self.shard_id.to_string()]
    }

    /// Frames written but not yet fsynced on any backup.
    fn record_lag(&self) {
        let lag = self.last_lsn.borrow().saturating_sub(*self.quorum.borrow());
        let l = self.labels();
        metrics::QUORUM_LAG
            .with_label_values(&[l[0].as_str(), l[1].as_str()])
            .set(lag as i64);
    }

    /// The backup set changed (healing, drain): streams to removed nodes stop,
    /// new ones start. Only `replicas` count towards the quorum and the read
    /// lease; `learners` are streamed to.
    pub fn set_members(self: &Arc<Self>, replicas: &[String], learners: &[Learner]) {
        *self.learners.lock().unwrap() = learners
            .iter()
            .filter(|(l, _)| !replicas.contains(l))
            .cloned()
            .collect();
        let ids: Vec<String> = replicas
            .iter()
            .cloned()
            .chain(learners.iter().map(|(l, _)| l.clone()))
            .collect();
        let ids = &ids;
        let mut peers = self.peers.lock().unwrap();
        peers.retain(|id, p| {
            let keep = ids.contains(id);
            if !keep {
                p.task.abort();
            }
            keep
        });
        for id in ids {
            if *id == self.node_id || peers.contains_key(id) {
                continue;
            }
            let stats = Arc::new(PeerStats::default());
            let task = tokio::spawn(Arc::clone(self).run_peer(id.clone(), Arc::clone(&stats)));
            peers.insert(id.clone(), Peer { stats, task });
        }
    }

    /// Voting backups, sorted.
    pub fn replicas(&self) -> Vec<String> {
        let learners = self.learners.lock().unwrap().clone();
        let mut v: Vec<String> = self
            .peers
            .lock()
            .unwrap()
            .keys()
            .filter(|k| !learners.contains_key(*k))
            .cloned()
            .collect();
        v.sort();
        v
    }

    /// Joining backups `(node, replaces)`, sorted.
    pub fn learners(&self) -> Vec<Learner> {
        let mut v: Vec<Learner> = self
            .learners
            .lock()
            .unwrap()
            .iter()
            .map(|(l, x)| (l.clone(), x.clone()))
            .collect();
        v.sort();
        v
    }

    /// Learners that hold everything acknowledged (connected and fsynced up
    /// to the quorum): ready to be swapped in.
    pub fn caught_up(&self) -> Vec<String> {
        let learners = self.learners.lock().unwrap().clone();
        let q = self.quorum();
        let peers = self.peers.lock().unwrap();
        let mut v: Vec<String> = learners
            .keys()
            .filter(|l| {
                peers.get(*l).is_some_and(|p| {
                    p.stats.connected.load(Ordering::Acquire)
                        && p.stats.acked.load(Ordering::Acquire) >= q
                })
            })
            .cloned()
            .collect();
        v.sort();
        v
    }

    /// Highest LSN fsynced on at least one backup.
    pub fn quorum(&self) -> u64 {
        *self.quorum.borrow()
    }

    /// `(backup, fsynced LSN, connected)` for each backup.
    pub fn progress(&self) -> Vec<(String, u64, bool)> {
        self.peers
            .lock()
            .unwrap()
            .iter()
            .map(|(id, p)| {
                (
                    id.clone(),
                    p.stats.acked.load(Ordering::Acquire),
                    p.stats.connected.load(Ordering::Acquire),
                )
            })
            .collect()
    }

    /// Resolves once some backup fsynced `lsn`.
    pub async fn wait_quorum(&self, lsn: u64) -> Result<(), ReplError> {
        let mut q = self.quorum.subscribe();
        let mut stopped = self.stopped.subscribe();
        let mut fenced = self.fenced.subscribe();
        loop {
            if let Some(e) = *fenced.borrow() {
                return Err(ReplError::Fenced(e));
            }
            if *stopped.borrow() {
                return Err(ReplError::Stopped);
            }
            if *q.borrow_and_update() >= lsn {
                return Ok(());
            }
            tokio::select! {
                r = q.changed() => if r.is_err() { return Err(ReplError::Stopped) },
                _ = stopped.changed() => {}
                _ = fenced.changed() => {}
            }
        }
    }

    /// Whether some backup confirmed this primary's epoch within the read lease.
    pub fn lease_valid(&self) -> bool {
        let learners = self.learners.lock().unwrap().clone();
        let latest = self
            .peers
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _)| !learners.contains_key(*id))
            .map(|(_, p)| p.stats.confirmed_ms.load(Ordering::Acquire))
            .max()
            .unwrap_or(0);
        latest > 0 && self.now_ms().saturating_sub(latest) < self.cfg.read_lease.as_millis() as u64
    }

    /// A newer epoch a backup reported, if any.
    pub fn fenced_by(&self) -> Option<u64> {
        *self.fenced.borrow()
    }

    fn fence(&self, epoch: u64) {
        self.fenced.send_if_modified(|f| {
            if f.is_none() {
                tracing::warn!(table = %self.table_id, shard = self.shard_id, ours = self.epoch,
                    theirs = epoch, "a backup is at a newer epoch: this primary was replaced");
                *f = Some(epoch);
                true
            } else {
                false
            }
        });
    }

    /// S3 now holds every frame up to `lsn`: backups may reclaim them, and a
    /// reset backup starts after it.
    pub fn set_flushed(&self, lsn: u64) {
        let raised = self.flushed.send_if_modified(|f| {
            if lsn > *f {
                *f = lsn;
                true
            } else {
                false
            }
        });
        if raised {
            self.buf.lock().unwrap().pop_through(lsn);
        }
    }

    /// Stops every stream; quorum waiters fail.
    pub fn stop(&self) {
        let l = self.labels();
        let _ = metrics::QUORUM_LAG.remove_label_values(&[l[0].as_str(), l[1].as_str()]);
        self.stopped.send_replace(true);
        for p in self.peers.lock().unwrap().values() {
            p.task.abort();
        }
    }

    fn recompute(&self) {
        let (max, min) = {
            let learners = self.learners.lock().unwrap().clone();
            let peers = self.peers.lock().unwrap();
            let acked = |id: &str| {
                peers
                    .get(id)
                    .map_or(0, |p| p.stats.acked.load(Ordering::Acquire))
            };
            let (mut max, mut min) = (0, None::<u64>);
            for (id, p) in peers.iter() {
                let a = p.stats.acked.load(Ordering::Acquire);
                min = Some(min.map_or(a, |m| m.min(a)));
                if learners.contains_key(id) {
                    continue;
                }
                // A backup being replaced counts only for what its
                // replacement also has (joint quorum).
                let eff = learners
                    .iter()
                    .filter(|(_, x)| *x == id)
                    .fold(a, |e, (l, _)| e.min(acked(l)));
                max = max.max(eff);
            }
            (max, min.unwrap_or(0))
        };
        self.quorum.send_if_modified(|q| {
            if max > *q {
                *q = max;
                true
            } else {
                false
            }
        });
        self.record_lag();
        // Every backup has these: no stream needs them from memory.
        self.buf.lock().unwrap().pop_through(min);
    }

    async fn run_peer(self: Arc<Self>, peer: String, stats: Arc<PeerStats>) {
        let mut backoff = self.cfg.retry;
        let mut last_err = String::new();
        loop {
            if *self.stopped.borrow() {
                return;
            }
            let started = Instant::now();
            match self.session(&peer, &stats).await {
                End::Stopped => return,
                End::Fenced(e) => {
                    stats.connected.store(false, Ordering::Release);
                    self.fence(e);
                    return;
                }
                End::Retry(why) => {
                    stats.connected.store(false, Ordering::Release);
                    if why != last_err {
                        tracing::info!(table = %self.table_id, shard = self.shard_id, %peer,
                            error = %why, "replication stream to backup down; retrying");
                        last_err = why;
                    }
                }
            }
            if started.elapsed() > Duration::from_secs(5) {
                backoff = self.cfg.retry;
            }
            let mut stopped = self.stopped.subscribe();
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = stopped.changed() => return,
            }
            backoff = (backoff * 2).min(Duration::from_secs(1));
        }
    }

    /// The epoch of frame `lsn` in this primary's log, if it is still there.
    async fn epoch_at(&self, lsn: u64) -> Option<u64> {
        if lsn == 0 || lsn > *self.last_lsn.borrow() {
            return None;
        }
        if let Some(b) = self.buf.lock().unwrap().get(lsn) {
            return frame_epoch(&b.1);
        }
        let durable = self.wal.durable_position().lsn;
        if lsn > durable {
            return None;
        }
        let mut r = self.wal.reader(lsn);
        let frames = tokio::task::spawn_blocking(move || r.read(lsn, 1))
            .await
            .ok()?
            .ok()?;
        frames
            .first()
            .filter(|f| f.header.lsn == lsn)
            .map(|f| f.header.epoch)
    }

    async fn session(&self, peer: &str, stats: &Arc<PeerStats>) -> End {
        if self.peers_dir.is_cut() {
            return End::Retry("cut off from peers".into());
        }
        let Some(addr) = self.peers_dir.get(peer) else {
            return End::Retry(format!("no address for {peer}"));
        };
        let ch = match self.peers_dir.endpoint(&addr) {
            Ok(e) => e,
            Err(e) => return End::Retry(e.to_string()),
        }
        .connect_timeout(self.cfg.connect_timeout)
        .tcp_nodelay(true)
        .http2_keep_alive_interval(Duration::from_secs(1))
        .keep_alive_timeout(Duration::from_secs(2))
        .connect()
        .await;
        let ch = match ch {
            Ok(c) => c,
            Err(e) => return End::Retry(format!("connect {addr}: {e}")),
        };
        let mut client = pb::replication_client::ReplicationClient::new(ch)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        let (tx, rx) = mpsc::channel::<pb::ReplicateRequest>(1024);
        let open = pb::ReplicateRequest {
            msg: Some(Msg::Open(pb::ReplicateOpen {
                table_id: self.table_id.clone(),
                shard_id: self.shard_id,
                epoch: self.epoch,
                primary_node_id: self.node_id.clone(),
                backup_node_id: peer.to_owned(),
            })),
        };
        if tx.send(open).await.is_err() {
            return End::Retry("stream closed".into());
        }
        let resp = match client.replicate_batch(ReceiverStream::new(rx)).await {
            Ok(r) => r,
            Err(s) => return self.status_end(&s),
        };
        let mut acks = resp.into_inner();
        let ack = |r: Result<Option<pb::ReplicateAck>, tonic::Status>| match r {
            Ok(Some(a)) => Ok(a),
            Ok(None) => Err(End::Retry("backup closed the stream".into())),
            Err(s) => Err(self.status_end(&s)),
        };
        let hello = match tokio::time::timeout(self.cfg.connect_timeout * 5, acks.message()).await {
            Ok(r) => match ack(r) {
                Ok(a) => a,
                Err(e) => return e,
            },
            Err(_) => return End::Retry("no answer to open".into()),
        };
        // Resume after the backup's last frame if it is ours and not in S3
        // yet; otherwise reset it to our S3 point.
        let flushed = *self.flushed.borrow();
        let (be, bl) = (hello.last_epoch, hello.fsynced_lsn);
        let resume = bl >= flushed && bl > 0 && self.epoch_at(bl).await == Some(be);
        let next = if resume {
            bl + 1
        } else {
            let reset = pb::ReplicateRequest {
                msg: Some(Msg::Reset(pb::ReplicateReset {
                    start_lsn: flushed + 1,
                })),
            };
            if tx.send(reset).await.is_err() {
                return End::Retry("stream closed".into());
            }
            match tokio::time::timeout(self.cfg.connect_timeout * 10, acks.message()).await {
                Ok(r) => {
                    if let Err(e) = ack(r) {
                        return e;
                    }
                }
                Err(_) => return End::Retry("no answer to reset".into()),
            }
            flushed + 1
        };
        tracing::debug!(table = %self.table_id, shard = self.shard_id, %peer, resume, next,
            backup_last = ?(be, bl), "replication stream up");
        stats.acked.store(next - 1, Ordering::Release);
        stats.connected.store(true, Ordering::Release);
        self.recompute();

        let reader = async {
            loop {
                match ack(acks.message().await) {
                    Ok(a) => {
                        if a.epoch != self.epoch {
                            return End::Retry(format!("ack for epoch {}", a.epoch));
                        }
                        stats.acked.fetch_max(a.fsynced_lsn, Ordering::AcqRel);
                        if a.heartbeat_id != 0 {
                            stats
                                .confirmed_ms
                                .fetch_max(a.heartbeat_id, Ordering::AcqRel);
                        }
                        self.recompute();
                    }
                    Err(e) => return e,
                }
            }
        };
        let writer = self.pump(&tx, next);
        let mut stopped = self.stopped.subscribe();
        tokio::select! {
            e = reader => e,
            e = writer => e,
            _ = stopped.wait_for(|s| *s) => End::Stopped,
        }
    }

    /// Sends frames from `next` on, heartbeats and truncation notices.
    async fn pump(&self, tx: &mpsc::Sender<pb::ReplicateRequest>, mut next: u64) -> End {
        let closed = || End::Retry("stream closed".into());
        let mut last = self.last_lsn.subscribe();
        let mut flushed = self.flushed.subscribe();
        let mut hb = tokio::time::interval(self.cfg.heartbeat);
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut reader: Option<TailReader> = None;
        loop {
            if self.peers_dir.is_cut() {
                return End::Retry("cut off from peers".into());
            }
            let available = *last.borrow_and_update();
            if next <= available {
                let frames = match self.frames_from(next, &mut reader).await {
                    Ok(f) => f,
                    Err(e) => return e,
                };
                if frames.is_empty() {
                    // Not durable locally yet: wait for the writer.
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
                for (lsn, frame, traceparent) in frames {
                    let m = pb::ReplicateRequest {
                        msg: Some(Msg::Frame(pb::ReplicateFrame {
                            table_id: String::new(),
                            shard_id: 0,
                            // The epoch it was written at: a new primary
                            // re-sends its predecessors' frames as they are.
                            epoch: frame_epoch(&frame).unwrap_or(self.epoch),
                            lsn,
                            frame: frame.to_vec(),
                            traceparent,
                        })),
                    };
                    if tx.send(m).await.is_err() {
                        return closed();
                    }
                    next = lsn + 1;
                }
                // Keep heartbeats flowing under sustained load.
                if hb_ready(&mut hb) && !self.send_heartbeat(tx).await {
                    return closed();
                }
                continue;
            }
            tokio::select! {
                _ = last.changed() => {}
                _ = hb.tick() => {
                    if !self.send_heartbeat(tx).await {
                        return closed();
                    }
                }
                _ = flushed.changed() => {
                    let f = *flushed.borrow_and_update();
                    let m = pb::ReplicateRequest {
                        msg: Some(Msg::Truncate(pb::ReplicateTruncate { flushed_lsn: f })),
                    };
                    if tx.send(m).await.is_err() {
                        return closed();
                    }
                }
            }
        }
    }

    fn status_end(&self, s: &tonic::Status) -> End {
        match current_epoch(s) {
            Some(e) if e > self.epoch => End::Fenced(e),
            _ => End::Retry(format!("{}: {}", s.code(), s.message())),
        }
    }

    async fn send_heartbeat(&self, tx: &mpsc::Sender<pb::ReplicateRequest>) -> bool {
        let m = pb::ReplicateRequest {
            msg: Some(Msg::Heartbeat(pb::ReplicateHeartbeat { id: self.now_ms() })),
        };
        tx.send(m).await.is_ok()
    }

    /// Frames from `next` on: from memory, else from the WAL on disk.
    async fn frames_from(
        &self,
        next: u64,
        reader: &mut Option<TailReader>,
    ) -> Result<Vec<Queued>, End> {
        {
            let b = self.buf.lock().unwrap();
            if b.first().is_some_and(|f| f <= next) {
                let mut out = vec![];
                let mut bytes = 0;
                let mut lsn = next;
                while let Some((_, f, t)) = b.get(lsn) {
                    bytes += f.len();
                    out.push((lsn, f.clone(), t.clone()));
                    lsn += 1;
                    if bytes >= self.cfg.batch_bytes {
                        break;
                    }
                }
                *reader = None;
                return Ok(out);
            }
        }
        let durable = self.wal.durable_position().lsn;
        if durable < next {
            return Ok(vec![]);
        }
        let mut r = match reader.take() {
            Some(r) if r.next_lsn() == next => r,
            _ => self.wal.reader(next),
        };
        let max = self.cfg.batch_bytes;
        let (r, res) = tokio::task::spawn_blocking(move || {
            let res = r.read(durable, max);
            (r, res)
        })
        .await
        .map_err(|e| End::Retry(e.to_string()))?;
        let frames = res.map_err(|e| End::Retry(format!("reading the WAL from {next}: {e}")))?;
        *reader = Some(r);
        Ok(frames
            .into_iter()
            .map(|f| {
                let mut b = bytes::BytesMut::with_capacity(f.encoded_len());
                f.encode(&mut b);
                (f.header.lsn, b.freeze(), String::new())
            })
            .collect())
    }
}

fn hb_ready(hb: &mut tokio::time::Interval) -> bool {
    use std::task::{Context, Poll};
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    matches!(hb.poll_tick(&mut cx), Poll::Ready(_))
}

impl Drop for Replicator {
    fn drop(&mut self) {
        for p in self.peers.get_mut().unwrap().values() {
            p.task.abort();
        }
    }
}

/// The epoch in an encoded frame's header.
fn frame_epoch(frame: &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(frame.get(8..16)?.try_into().ok()?))
}

mod metrics {
    use std::sync::LazyLock;

    use cheaptable_obs::metrics::gauge_vec;
    use cheaptable_obs::metrics::prometheus::IntGaugeVec;

    /// Per HA primary shard: frames written but not yet fsynced on a backup.
    pub static QUORUM_LAG: LazyLock<IntGaugeVec> = LazyLock::new(|| {
        gauge_vec(
            "ct_replication_quorum_lag_frames",
            "Frames an HA primary wrote that no backup has fsynced yet",
            &["table_id", "shard"],
        )
    });
}
