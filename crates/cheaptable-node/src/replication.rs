//! `Replication` gRPC service (spec §10.3, §5.3) and what both ends share.
//!
//! * Backup end of `ReplicateBatch`: frames go into the [`BackupShard`]'s
//!   journal and are acknowledged once fsynced, in LSN order.
//! * `FenceAndQueryTail`: the controller's failover step. The node stops
//!   accepting anything below the new epoch for the shard, whatever it holds
//!   (a primary stops serving; a node holding only the WAL directory opens it
//!   as a backup), and reports its log's last frame.
//! * `TruncateWal`, `StreamWalTail`: reclaim / read back the local log.
//!
//! The primary end is [`crate::primary::Replicator`].
//!
//! TODO(M4): mTLS between nodes.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use cheaptable_proto::v1 as pb;
use cheaptable_wal::{DurableAck, Position};
use pb::replicate_request::Msg;
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::backup::BackupShard;
use crate::error::NodeError;
use crate::node::Node;
use crate::service::to_status;

/// Largest replication message: a 4 MB EGT frame plus framing.
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct ReplConfig {
    /// How often a primary heartbeats each backup.
    pub heartbeat: Duration,
    /// A primary serves only while a backup confirmed its epoch this recently.
    /// The controller waits at least this long (plus margin) after fencing
    /// before promoting another member.
    pub read_lease: Duration,
    pub connect_timeout: Duration,
    /// First reconnect delay (doubles up to 1 s).
    pub retry: Duration,
    /// Frames kept in memory per primary shard for backups that lag.
    pub buffer_bytes: usize,
    /// Frames sent per batch / read from disk at once.
    pub batch_bytes: usize,
}

impl Default for ReplConfig {
    fn default() -> Self {
        Self {
            heartbeat: Duration::from_millis(100),
            read_lease: Duration::from_millis(500),
            connect_timeout: Duration::from_secs(1),
            retry: Duration::from_millis(100),
            buffer_bytes: 16 * 1024 * 1024,
            batch_bytes: 1024 * 1024,
        }
    }
}

/// Replication addresses of other nodes, by id. Filled from etcd's `nodes/`;
/// an entry outlives its node's lease (a node cut off from etcd may still
/// replicate).
#[derive(Debug, Default)]
pub struct PeerDirectory {
    addrs: RwLock<HashMap<String, String>>,
    cut: AtomicBool,
    tls: Option<Arc<cheaptable_net::InternalTls>>,
}

impl PeerDirectory {
    /// Peers are reached over mutual TLS when `tls` is set.
    pub fn new(tls: Option<Arc<cheaptable_net::InternalTls>>) -> Self {
        Self {
            tls,
            ..Self::default()
        }
    }

    /// A gRPC endpoint for a peer's address.
    pub fn endpoint(
        &self,
        addr: &str,
    ) -> std::result::Result<tonic::transport::Endpoint, tonic::transport::Error> {
        cheaptable_net::endpoint(addr, self.tls.as_deref())
    }

    /// Fault injection (tests, chaos): while cut, the node neither reaches its
    /// peers nor answers them, like a network partition between nodes.
    pub fn set_cut(&self, cut: bool) {
        self.cut.store(cut, Ordering::Release);
    }

    pub fn is_cut(&self) -> bool {
        self.cut.load(Ordering::Acquire)
    }

    pub fn set(&self, node_id: &str, addr: &str) {
        if addr.is_empty() {
            return;
        }
        let mut m = self.addrs.write().unwrap();
        if m.get(node_id).map(String::as_str) != Some(addr) {
            m.insert(node_id.to_owned(), addr.to_owned());
        }
    }

    pub fn get(&self, node_id: &str) -> Option<String> {
        self.addrs.read().unwrap().get(node_id).cloned()
    }
}

/// The newer epoch a `STALE_EPOCH` status names.
pub fn current_epoch(s: &Status) -> Option<u64> {
    let md = s.metadata();
    if md.get("x-ct-code").and_then(|v| v.to_str().ok()) != Some("STALE_EPOCH") {
        return None;
    }
    md.get("x-ct-current-epoch")?.to_str().ok()?.parse().ok()
}

pub struct ReplicationService {
    node: Arc<Node>,
}

impl ReplicationService {
    pub fn new(node: Arc<Node>) -> Self {
        Self { node }
    }

    fn check_alive(&self) -> Result<(), Status> {
        if self.node.is_killed() || self.node.peers().is_cut() {
            return Err(Status::unavailable("node is down"));
        }
        Ok(())
    }

    fn check_node(&self, node_id: &str) -> Result<(), Status> {
        match self.node.node_id() {
            Some(id) if !node_id.is_empty() && id != node_id => Err(Status::failed_precondition(
                format!("this is node {id}, not {node_id}"),
            )),
            _ => Ok(()),
        }
    }
}

type AckStream = Pin<Box<dyn Stream<Item = Result<pb::ReplicateAck, Status>> + Send>>;
type FrameStream = Pin<Box<dyn Stream<Item = Result<pb::ReplicateFrame, Status>> + Send>>;

/// Acks go out in the order of the requests they answer.
enum AckItem {
    /// Frame `lsn`, once durable; its span (if traced) ends then.
    Durable(DurableAck, u64, Option<tracing::Span>),
    Heartbeat(u64),
    /// Answer to `open` / `reset`: the log now ends at this frame.
    Position(Position),
}

#[tonic::async_trait]
impl pb::replication_server::Replication for ReplicationService {
    type ReplicateBatchStream = AckStream;
    type StreamWalTailStream = FrameStream;

    async fn replicate_batch(
        &self,
        req: Request<Streaming<pb::ReplicateRequest>>,
    ) -> Result<Response<AckStream>, Status> {
        self.check_alive()?;
        let mut input = req.into_inner();
        let open = match input.message().await? {
            Some(pb::ReplicateRequest {
                msg: Some(Msg::Open(o)),
            }) => o,
            _ => return Err(Status::invalid_argument("the first message must be open")),
        };
        self.check_node(&open.backup_node_id)?;
        let backup = self
            .node
            .backup(&open.table_id, open.shard_id)
            .ok_or_else(|| {
                Status::not_found(format!(
                    "not a backup of {}/{} (yet)",
                    open.table_id, open.shard_id
                ))
            })?;
        let epoch = open.epoch;
        let (gen_, guard) = backup.take_over(epoch).await.map_err(to_status)?;
        let (out, rx) = mpsc::channel::<Result<pb::ReplicateAck, Status>>(1024);
        let node = Arc::clone(&self.node);
        tokio::spawn(async move {
            let _guard = guard;
            if let Err(s) = feed(&node, &backup, epoch, gen_, &mut input, &out).await {
                let _ = out.send(Err(s)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn truncate_wal(
        &self,
        req: Request<pb::TruncateWalRequest>,
    ) -> Result<Response<pb::TruncateWalResponse>, Status> {
        self.check_alive()?;
        let r = req.into_inner();
        let b = self
            .node
            .backup(&r.table_id, r.shard_id)
            .ok_or_else(|| Status::not_found("not a backup of this shard"))?;
        if r.epoch < b.accepted_epoch() {
            return Err(to_status(NodeError::StaleEpoch {
                current: b.accepted_epoch(),
            }));
        }
        let truncated_lsn = b.truncate(r.flushed_lsn).await.map_err(to_status)?;
        Ok(Response::new(pb::TruncateWalResponse { truncated_lsn }))
    }

    async fn fence_and_query_tail(
        &self,
        req: Request<pb::FenceRequest>,
    ) -> Result<Response<pb::FenceResponse>, Status> {
        self.check_alive()?;
        let r = req.into_inner();
        self.check_node(&r.node_id)?;
        let pos = self
            .node
            .fence_shard(&r.table_id, r.shard_id, r.new_epoch)
            .await
            .map_err(to_status)?;
        tracing::info!(table = %r.table_id, shard = r.shard_id, epoch = r.new_epoch,
            last = ?pos, "fenced for failover");
        Ok(Response::new(pb::FenceResponse {
            last_epoch: pos.epoch,
            last_fsynced_lsn: pos.lsn,
        }))
    }

    async fn stream_wal_tail(
        &self,
        req: Request<pb::StreamWalTailRequest>,
    ) -> Result<Response<FrameStream>, Status> {
        self.check_alive()?;
        let r = req.into_inner();
        let wal = match (
            self.node.backup(&r.table_id, r.shard_id),
            self.node.shard(&r.table_id, r.shard_id),
        ) {
            (Some(b), _) => b.wal().await.map_err(to_status)?,
            (None, Some(s)) => s.wal().clone(),
            _ => return Err(Status::not_found("shard not hosted")),
        };
        let (tx, rx) = mpsc::channel(16);
        let (table_id, shard_id) = (r.table_id.clone(), r.shard_id);
        tokio::spawn(async move {
            let upto = wal.durable_position().lsn;
            let mut reader = wal.reader(r.from_lsn);
            loop {
                let (rd, res) = match tokio::task::spawn_blocking(move || {
                    let res = reader.read(upto, 1024 * 1024);
                    (reader, res)
                })
                .await
                {
                    Ok(v) => v,
                    Err(_) => return,
                };
                reader = rd;
                match res {
                    Ok(frames) if frames.is_empty() => return,
                    Ok(frames) => {
                        for f in frames {
                            let mut b = bytes::BytesMut::with_capacity(f.encoded_len());
                            f.encode(&mut b);
                            let m = pb::ReplicateFrame {
                                table_id: table_id.clone(),
                                shard_id,
                                epoch: f.header.epoch,
                                lsn: f.header.lsn,
                                frame: b.to_vec(),
                                traceparent: String::new(),
                            };
                            if tx.send(Ok(m)).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(Status::out_of_range(e.to_string()))).await;
                        return;
                    }
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

/// The backup's side of one `ReplicateBatch` stream, until it ends.
async fn feed(
    node: &Node,
    backup: &Arc<BackupShard>,
    epoch: u64,
    gen_: u64,
    input: &mut Streaming<pb::ReplicateRequest>,
    out: &mpsc::Sender<Result<pb::ReplicateAck, Status>>,
) -> Result<(), Status> {
    let stale = |current: u64| to_status(NodeError::StaleEpoch { current });
    let (acks, mut ack_rx) = mpsc::unbounded_channel::<AckItem>();
    // Sends acks in request order; a frame's once it is durable.
    let ack_out = out.clone();
    let acker = tokio::spawn(async move {
        let (mut last, mut hb) = (0u64, 0u64);
        while let Some(item) = ack_rx.recv().await {
            let a = match item {
                AckItem::Durable(d, lsn, _span) => match d.wait().await {
                    Ok(_) => {
                        last = lsn;
                        pb::ReplicateAck {
                            epoch,
                            fsynced_lsn: lsn,
                            last_epoch: epoch,
                            heartbeat_id: hb,
                        }
                    }
                    Err(e) => {
                        let _ = ack_out
                            .send(Err(Status::unavailable(format!("WAL append failed: {e}"))))
                            .await;
                        return;
                    }
                },
                AckItem::Heartbeat(id) => {
                    hb = id;
                    pb::ReplicateAck {
                        epoch,
                        fsynced_lsn: last,
                        last_epoch: epoch,
                        heartbeat_id: hb,
                    }
                }
                AckItem::Position(p) => {
                    last = p.lsn;
                    pb::ReplicateAck {
                        epoch,
                        fsynced_lsn: p.lsn,
                        last_epoch: p.epoch,
                        heartbeat_id: hb,
                    }
                }
            };
            if ack_out.send(Ok(a)).await.is_err() {
                return;
            }
        }
    });
    let _stop_acker = AbortOnDrop(acker);

    let mut generation = backup.subscribe_generation();
    let mut accepted = backup.subscribe_accepted();
    let mut wal = backup.wal().await.map_err(to_status)?;
    let pos = wal.durable_position();
    let _ = acks.send(AckItem::Position(pos));
    let mut frames = 0u64;
    loop {
        if node.is_killed() || node.peers().is_cut() {
            return Err(Status::unavailable("node is down"));
        }
        let msg = tokio::select! {
            _ = generation.changed() => {
                if *generation.borrow() != gen_ {
                    return Err(Status::aborted("a newer replication stream took over"));
                }
                continue;
            }
            _ = accepted.changed() => {
                let a = *accepted.borrow();
                if a > epoch {
                    return Err(stale(a));
                }
                continue;
            }
            m = input.message() => m?,
        };
        let Some(msg) = msg.and_then(|m| m.msg) else {
            return Ok(()); // the primary closed the stream
        };
        let a = backup.accepted_epoch();
        if a > epoch {
            return Err(stale(a));
        }
        match msg {
            Msg::Frame(f) => {
                if f.epoch > epoch {
                    return Err(Status::invalid_argument(format!(
                        "frame epoch {} on a stream at epoch {epoch}",
                        f.epoch
                    )));
                }
                let span = (!f.traceparent.is_empty()).then(|| {
                    let s = tracing::info_span!("replica_append", lsn = f.lsn, epoch);
                    cheaptable_obs::trace::set_parent_from_traceparent(&s, &f.traceparent);
                    s
                });
                let d = wal
                    .submit_raw(epoch, f.lsn, f.frame.into())
                    .map_err(|e| to_status(e.into()))?;
                frames += 1;
                let _ = acks.send(AckItem::Durable(d, f.lsn, span));
            }
            Msg::Heartbeat(h) => {
                let _ = acks.send(AckItem::Heartbeat(h.id));
            }
            Msg::Truncate(t) => {
                let w = wal.clone();
                tokio::spawn(async move {
                    let _ = w.truncate(t.flushed_lsn).await;
                });
            }
            Msg::Reset(r) => {
                if frames > 0 {
                    return Err(Status::invalid_argument("reset after frames"));
                }
                backup.reset(r.start_lsn, epoch).await.map_err(to_status)?;
                wal = backup.wal().await.map_err(to_status)?;
                let _ = acks.send(AckItem::Position(Position {
                    epoch: 0,
                    lsn: r.start_lsn.saturating_sub(1),
                }));
            }
            Msg::Open(_) => return Err(Status::invalid_argument("open twice")),
        }
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        // Let queued acks drain briefly is not needed: the stream is ending.
        self.0.abort();
    }
}
