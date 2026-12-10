//! Group-commit shard journal (spec FR-2.1, §10.1).
//!
//! One [`Wal`] per shard owns a directory of ring-buffer segments and one writer thread.
//! Appenders enqueue requests and await an acknowledgement; the writer takes everything
//! queued (up to `max_bytes`), assigns LSNs and a commit timestamp, writes the batch
//! with one block-aligned write and one `fdatasync`, then acknowledges the whole batch.
//! While a flush is in flight new requests queue up, so batch size grows with load
//! (pipelined group commit). Under sustained concurrency the writer also lingers up to
//! `max_delay` to fill a batch; a lone writer is never delayed.
//!
//! Writes are 4 KiB-aligned so the same stream works with `O_DIRECT`. Each flush pads
//! its last block with zeros and the next flush starts at the following block, so a
//! write never touches a block holding acknowledged frames (as in folio's
//! `LsmcJournal`): a torn write cannot damage data that was already acked, even on
//! drives whose atomic write unit is smaller than 4 KiB. Recovery skips the padding.
//!
//! A failed write or `fdatasync` poisons the journal: the page cache state after a
//! failed `fdatasync` is unknown, so every later request fails until the shard is
//! reopened and recovered from disk.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use thiserror::Error;
use tokio::sync::oneshot;

use crate::frame::{Frame, FrameFlags, FrameHeader, HEADER_LEN, TRAILER_LEN};
use crate::io::{AlignedBuf, BLOCK, IoBackend, IoMode, SegmentFile, align_up, backend};
use crate::reader::TailReader;
use crate::recovery::{self, LiveSegment};
use crate::segment::{
    create_prezeroed, create_sparse, segment_file_name, spare_file_name, sync_dir,
};

pub type Lsn = u64;

#[derive(Debug, Error)]
pub enum WalError {
    #[error("torn or incomplete frame")]
    Torn,
    #[error("CRC32C checksum mismatch")]
    Checksum,
    #[error("unsupported frame version {0}")]
    UnsupportedVersion(u16),
    #[error("stale epoch: frame {frame} < accepted {accepted}")]
    StaleEpoch { frame: u64, accepted: u64 },
    #[error("LSN gap: expected {expected}, got {got}")]
    LsnGap { expected: Lsn, got: Lsn },
    #[error("frame header (epoch {epoch}, lsn {lsn}) does not match the request")]
    FrameMismatch { epoch: u64, lsn: Lsn },
    #[error("frame of {len} bytes exceeds segment size {max}")]
    FrameTooLarge { len: usize, max: u64 },
    #[error("WAL is missing LSNs {flushed}+1..{first_available}: not in S3 nor on disk")]
    MissingLsn { flushed: Lsn, first_available: Lsn },
    #[error("WAL poisoned by an earlier I/O failure: {0}")]
    Poisoned(String),
    #[error("WAL is closed")]
    Closed,
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

/// An `(epoch, lsn)` log position. `lsn == 0` means "no frame".
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct Position {
    pub epoch: u64,
    pub lsn: Lsn,
}

/// Journal configuration (defaults per spec FR-2.1 / §10.1).
#[derive(Debug, Clone)]
pub struct WalConfig {
    /// How long a batch may wait for more requests while the journal is under
    /// concurrent load. Zero disables lingering; flushes still pipeline.
    pub max_delay: Duration,
    /// Stop gathering a batch once it holds this many bytes.
    pub max_bytes: usize,
    /// Size of each ring-buffer segment file. Rounded up to 4 KiB.
    pub segment_bytes: u64,
    /// Pre-zeroed (or recycled) segments kept ready for rotation.
    pub spare_segments: usize,
    pub io: IoMode,
    /// Fault injection (tests, chaos): extra latency before every write +
    /// `fdatasync`, like a slow disk. Shared by every clone of the config.
    pub sync_delay: SyncDelay,
}

/// A delay added to every flush; adjustable while the journal runs.
#[derive(Debug, Clone, Default)]
pub struct SyncDelay(Arc<AtomicU64>);

impl SyncDelay {
    pub fn set(&self, d: Duration) {
        self.0.store(d.as_micros() as u64, Ordering::Relaxed);
    }

    pub fn get(&self) -> Duration {
        Duration::from_micros(self.0.load(Ordering::Relaxed))
    }
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            max_delay: Duration::from_millis(1),
            max_bytes: 64 * 1024,
            segment_bytes: 64 * 1024 * 1024,
            spare_segments: 1,
            io: IoMode::Auto,
            sync_delay: SyncDelay::default(),
        }
    }
}

/// What [`Wal::open`] found on disk.
#[derive(Debug)]
pub struct Recovery {
    /// Frames with `lsn > flushed_lsn`, in order: replay these into the MemTable.
    pub frames: Vec<Frame>,
    /// Last valid frame on disk (may be `<= flushed_lsn`).
    pub last: Position,
    /// LSN the next appended frame will get.
    pub next_lsn: Lsn,
    /// A torn or corrupt frame was cut from the end of the log.
    pub torn_tail: bool,
}

/// Counters for metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalStats {
    pub frames: u64,
    pub flushes: u64,
    pub bytes: u64,
    pub rotations: u64,
}

/// A durable, epoch-fenced, append-only shard journal.
#[allow(async_fn_in_trait)]
pub trait Journal: Send + Sync {
    /// Appends a batch as one frame; resolves once it is `fdatasync`ed locally.
    async fn append(&self, epoch: u64, flags: FrameFlags, payload: Bytes) -> Result<Lsn, WalError>;
    /// Appends a pre-built replicated frame (Backup sink mode, FR-1.4). `lsn` must be
    /// the next LSN.
    async fn append_raw(&self, epoch: u64, lsn: Lsn, frame: Bytes) -> Result<(), WalError>;
    /// Reclaims segments holding only frames `<= lsn` (FR-3.4). Returns the highest
    /// LSN no longer on disk.
    async fn truncate(&self, lsn: Lsn) -> Result<Lsn, WalError>;
    /// Rejects appends with an epoch below `epoch` from now on, and returns the
    /// durable position (FR-4.2).
    async fn fence(&self, epoch: u64) -> Result<Position, WalError>;
    /// Highest locally `fdatasync`ed `(epoch, lsn)`.
    fn durable_position(&self) -> Position;
}

enum Request {
    Append {
        epoch: u64,
        flags: FrameFlags,
        payload: Bytes,
        tx: oneshot::Sender<Result<Lsn, WalError>>,
    },
    AppendRaw {
        epoch: u64,
        lsn: Lsn,
        frame: Bytes,
        tx: oneshot::Sender<Result<Lsn, WalError>>,
    },
    Truncate {
        lsn: Lsn,
        tx: oneshot::Sender<Result<Lsn, WalError>>,
    },
    Fence {
        epoch: u64,
        tx: oneshot::Sender<Result<Position, WalError>>,
    },
    Shutdown {
        tx: oneshot::Sender<()>,
    },
}

impl Request {
    fn bytes(&self) -> usize {
        match self {
            Request::Append { payload, .. } => HEADER_LEN + payload.len() + TRAILER_LEN,
            Request::AppendRaw { frame, .. } => frame.len(),
            _ => 0,
        }
    }
}

struct Shared {
    durable: Mutex<Position>,
    frames: AtomicU64,
    flushes: AtomicU64,
    bytes: AtomicU64,
    rotations: AtomicU64,
    backend: &'static str,
}

/// Completion of a frame queued by [`Wal::submit_raw`].
#[must_use = "dropping the ack does not cancel the write, but loses its outcome"]
pub struct DurableAck(oneshot::Receiver<Result<Lsn, WalError>>);

impl DurableAck {
    /// Resolves once the frame is `fdatasync`ed, or with the error that rejected it.
    pub async fn wait(self) -> Result<Lsn, WalError> {
        self.0.await.map_err(|_| WalError::Closed)?
    }
}

/// Handle to a shard journal. Cheap to clone; all clones share one writer.
#[derive(Clone)]
pub struct Wal {
    tx: Sender<Request>,
    dir: Arc<PathBuf>,
    shared: Arc<Shared>,
    writer: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl Wal {
    /// Opens (creating if needed) the journal in `dir`, recovering what is on disk.
    ///
    /// `flushed_lsn` is the highest LSN already persisted in S3 (the SlateDB manifest),
    /// or 0. Frames above it are returned for replay; segments at or below it are
    /// reclaimed. If the log ends at or below `flushed_lsn` (e.g. a fresh disk), it is
    /// restarted at `flushed_lsn + 1`.
    pub async fn open(
        dir: impl Into<PathBuf>,
        config: WalConfig,
        flushed_lsn: Lsn,
    ) -> Result<(Wal, Recovery), WalError> {
        let dir = dir.into();
        tokio::task::spawn_blocking(move || Self::open_blocking(&dir, config, flushed_lsn))
            .await
            .map_err(|e| WalError::Io(std::io::Error::other(e)))?
    }

    /// Opens a backup's journal (sink mode, FR-1.4): keeps every frame on disk,
    /// whatever LSN the log starts at (the Primary's `TRUNCATE`s reclaim the
    /// front), and starts an empty journal at LSN 1.
    pub async fn open_sink(
        dir: impl Into<PathBuf>,
        config: WalConfig,
    ) -> Result<(Wal, Recovery), WalError> {
        let dir = dir.into();
        tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&dir)?;
            let first = crate::segment::list_dir(&dir)?
                .segments
                .first()
                .map(|s| s.0);
            Self::open_blocking(&dir, config, first.map_or(0, |s| s.saturating_sub(1)))
        })
        .await
        .map_err(|e| WalError::Io(std::io::Error::other(e)))?
    }

    /// Blocking form of [`Wal::open`].
    pub fn open_blocking(
        dir: &Path,
        mut config: WalConfig,
        flushed_lsn: Lsn,
    ) -> Result<(Wal, Recovery), WalError> {
        config.segment_bytes =
            (config.segment_bytes.max(BLOCK as u64) + BLOCK as u64 - 1) & !(BLOCK as u64 - 1);
        fs::create_dir_all(dir)?;
        let io = backend(config.io)?;
        let backend_name = io.name();
        let scan = recovery::scan_dir(dir)?;

        let last = scan.last.unwrap_or_default();
        let log_next = scan.next_lsn.unwrap_or(1);
        if let Some(first) = scan.segments.first() {
            if first.start_lsn > flushed_lsn + 1 {
                return Err(WalError::MissingLsn {
                    flushed: flushed_lsn,
                    first_available: first.start_lsn,
                });
            }
        }
        let frames: Vec<Frame> = scan
            .frames
            .into_iter()
            .filter(|f| f.header.lsn > flushed_lsn)
            .collect();
        let mut segments: VecDeque<LiveSegment> = scan.segments.into();
        let next_lsn = log_next.max(flushed_lsn + 1);

        let mut w = Writer {
            dir: dir.to_path_buf(),
            cfg: config.clone(),
            io,
            sealed: VecDeque::new(),
            active: None,
            staging: AlignedBuf::with_capacity(config.max_bytes * 2),
            write_base: 0,
            pending: Vec::new(),
            staged_last: None,
            next_lsn,
            accepted_epoch: last.epoch,
            last_ts: 0,
            poisoned: None,
            spares: VecDeque::new(),
            next_spare_id: scan.spares.last().map_or(0, |s| s.0 + 1),
            prealloc: None,
            prealloc_inflight: 0,
            last_batch_len: 0,
            shared: Arc::new(Shared {
                durable: Mutex::new(last),
                frames: AtomicU64::new(0),
                flushes: AtomicU64::new(0),
                bytes: AtomicU64::new(0),
                rotations: AtomicU64::new(0),
                backend: backend_name,
            }),
        };
        for (_, path) in scan.spares {
            if fs::metadata(&path)?.len() == config.segment_bytes {
                w.spares.push_back(path);
            } else {
                fs::remove_file(&path)?;
            }
        }

        if log_next < next_lsn {
            // The log ends at or below `flushed_lsn`: everything on disk is in S3.
            // Retire it all and start a fresh segment at `flushed_lsn + 1`.
            while let Some(seg) = segments.pop_front() {
                w.retire(&seg.path)?;
            }
            sync_dir(dir)?;
        }
        match segments.pop_back() {
            Some(active) => {
                let file = w.io.open(&active.path)?;
                let len = file.file.metadata()?.len();
                // Resume at the block after the last valid frame.
                let end = (align_up(active.end as usize) as u64).min(len);
                w.write_base = end;
                w.active = Some(Active {
                    start_lsn: active.start_lsn,
                    path: active.path,
                    file,
                    len,
                    end,
                });
            }
            None => w.open_segment()?,
        }
        w.sealed = segments
            .into_iter()
            .map(|s| Sealed {
                start_lsn: s.start_lsn,
                path: s.path,
            })
            .collect();
        w.truncate(flushed_lsn)?;

        let shared = w.shared.clone();
        w.start_prealloc();

        let (tx, rx) = mpsc::channel();
        let handle = std::thread::Builder::new()
            .name("cheaptable-wal".into())
            .spawn(move || w.run(rx))?;
        tracing::info!(
            dir = %dir.display(),
            backend = shared.backend,
            next_lsn,
            replay = frames.len(),
            torn_tail = scan.torn_tail,
            "WAL opened"
        );
        Ok((
            Wal {
                tx,
                dir: Arc::new(dir.to_path_buf()),
                shared,
                writer: Arc::new(Mutex::new(Some(handle))),
            },
            Recovery {
                frames,
                last,
                next_lsn,
                torn_tail: scan.torn_tail,
            },
        ))
    }

    async fn call<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<Result<T, WalError>>) -> Request,
    ) -> Result<T, WalError> {
        let (tx, rx) = oneshot::channel();
        self.tx.send(make(tx)).map_err(|_| WalError::Closed)?;
        rx.await.map_err(|_| WalError::Closed)?
    }

    /// Appends `payload` as one frame; resolves with its LSN once it is durable.
    pub async fn append(
        &self,
        epoch: u64,
        flags: FrameFlags,
        payload: Bytes,
    ) -> Result<Lsn, WalError> {
        self.call(|tx| Request::Append {
            epoch,
            flags,
            payload,
            tx,
        })
        .await
    }

    /// Appends an encoded frame received from the Primary; resolves once durable.
    pub async fn append_raw(&self, epoch: u64, lsn: Lsn, frame: Bytes) -> Result<(), WalError> {
        self.call(|tx| Request::AppendRaw {
            epoch,
            lsn,
            frame,
            tx,
        })
        .await
        .map(|_| ())
    }

    /// Queues an encoded frame synchronously and returns a handle that resolves once
    /// it is durable. Unlike [`Wal::append_raw`], the frame is in the writer's queue
    /// when this returns, so frames submitted one after another (e.g. under the
    /// caller's sequencing lock) are written in submission order. This lets a
    /// Primary assign LSNs itself, build each frame once, and both journal it and
    /// ship it to replicas without waiting for the local `fdatasync`.
    pub fn submit_raw(&self, epoch: u64, lsn: Lsn, frame: Bytes) -> Result<DurableAck, WalError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Request::AppendRaw {
                epoch,
                lsn,
                frame,
                tx,
            })
            .map_err(|_| WalError::Closed)?;
        Ok(DurableAck(rx))
    }

    /// Reclaims segments holding only frames `<= lsn`. Returns the highest LSN no
    /// longer on disk. The active segment is never reclaimed.
    pub async fn truncate(&self, lsn: Lsn) -> Result<Lsn, WalError> {
        self.call(|tx| Request::Truncate { lsn, tx }).await
    }

    /// Raises the accepted epoch to `epoch` and returns the durable position.
    pub async fn fence(&self, epoch: u64) -> Result<Position, WalError> {
        self.call(|tx| Request::Fence { epoch, tx }).await
    }

    pub fn durable_position(&self) -> Position {
        *self.shared.durable.lock().unwrap()
    }

    /// The journal's directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Reads this journal's frames back from disk, from `from_lsn` on; see
    /// [`TailReader`]. Bound each read by [`Self::durable_position`].
    pub fn reader(&self, from_lsn: Lsn) -> TailReader {
        TailReader::new(self.dir.as_path(), from_lsn)
    }

    pub fn stats(&self) -> WalStats {
        WalStats {
            frames: self.shared.frames.load(Ordering::Relaxed),
            flushes: self.shared.flushes.load(Ordering::Relaxed),
            bytes: self.shared.bytes.load(Ordering::Relaxed),
            rotations: self.shared.rotations.load(Ordering::Relaxed),
        }
    }

    /// `"io_uring"` or `"std"`.
    pub fn backend(&self) -> &'static str {
        self.shared.backend
    }

    /// Finishes requests already queued, then stops the writer. Other clones fail
    /// with [`WalError::Closed`] afterwards.
    pub async fn close(self) -> Result<(), WalError> {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Request::Shutdown { tx }).is_ok() {
            let _ = rx.await;
        }
        let handle = self.writer.lock().unwrap().take();
        if let Some(h) = handle {
            tokio::task::spawn_blocking(move || h.join())
                .await
                .map_err(|e| WalError::Io(std::io::Error::other(e)))?
                .map_err(|_| WalError::Io(std::io::Error::other("WAL writer panicked")))?;
        }
        Ok(())
    }
}

impl Journal for Wal {
    async fn append(&self, epoch: u64, flags: FrameFlags, payload: Bytes) -> Result<Lsn, WalError> {
        Wal::append(self, epoch, flags, payload).await
    }
    async fn append_raw(&self, epoch: u64, lsn: Lsn, frame: Bytes) -> Result<(), WalError> {
        Wal::append_raw(self, epoch, lsn, frame).await
    }
    async fn truncate(&self, lsn: Lsn) -> Result<Lsn, WalError> {
        Wal::truncate(self, lsn).await
    }
    async fn fence(&self, epoch: u64) -> Result<Position, WalError> {
        Wal::fence(self, epoch).await
    }
    fn durable_position(&self) -> Position {
        Wal::durable_position(self)
    }
}

struct Sealed {
    start_lsn: Lsn,
    path: PathBuf,
}

struct Active {
    start_lsn: Lsn,
    path: PathBuf,
    file: SegmentFile,
    len: u64,
    /// Logical end of the log in this segment, including staged frames.
    end: u64,
}

struct Prealloc {
    req: Sender<PathBuf>,
    done: Receiver<std::io::Result<PathBuf>>,
    thread: JoinHandle<()>,
}

/// State owned by the writer thread.
struct Writer {
    dir: PathBuf,
    cfg: WalConfig,
    io: Box<dyn IoBackend>,
    sealed: VecDeque<Sealed>,
    active: Option<Active>,
    /// Frames staged since the last flush; written at `write_base`.
    staging: AlignedBuf,
    /// Block-aligned file offset of `staging[0]`: the block after the last flush.
    write_base: u64,
    /// Requests staged since the last flush, with their LSNs.
    pending: Vec<(oneshot::Sender<Result<Lsn, WalError>>, Lsn)>,
    staged_last: Option<Position>,
    next_lsn: Lsn,
    accepted_epoch: u64,
    last_ts: u64,
    poisoned: Option<String>,
    spares: VecDeque<PathBuf>,
    next_spare_id: u64,
    prealloc: Option<Prealloc>,
    prealloc_inflight: usize,
    last_batch_len: usize,
    shared: Arc<Shared>,
}

impl Writer {
    fn run(mut self, rx: Receiver<Request>) {
        while let Ok(first) = rx.recv() {
            let mut bytes = first.bytes();
            let mut batch = vec![first];
            while bytes < self.cfg.max_bytes {
                match rx.try_recv() {
                    Ok(r) => {
                        bytes += r.bytes();
                        batch.push(r);
                    }
                    Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
                }
            }
            if self.last_batch_len > 1 && !self.cfg.max_delay.is_zero() {
                let deadline = Instant::now() + self.cfg.max_delay;
                while bytes < self.cfg.max_bytes {
                    let wait = deadline.saturating_duration_since(Instant::now());
                    match rx.recv_timeout(wait) {
                        Ok(r) => {
                            bytes += r.bytes();
                            batch.push(r);
                        }
                        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
                    }
                }
            }
            self.last_batch_len = batch.len();
            if self.process(batch) {
                break;
            }
        }
        if let Some(p) = self.prealloc.take() {
            drop(p.req);
            let _ = p.thread.join();
        }
    }

    /// Handles one batch. Returns true on shutdown.
    fn process(&mut self, batch: Vec<Request>) -> bool {
        self.collect_spares();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let ts = now.max(self.last_ts);
        let mut fences = Vec::new();
        let mut shutdown = None;
        for req in batch {
            match req {
                Request::Append {
                    epoch,
                    flags,
                    payload,
                    tx,
                } => {
                    let header = FrameHeader {
                        flags,
                        epoch,
                        lsn: self.next_lsn,
                        timestamp_ms: ts,
                        len: payload.len() as u32,
                    };
                    let crc = crc32c::crc32c(&payload).to_le_bytes();
                    let r = self.stage(
                        epoch,
                        epoch,
                        self.next_lsn,
                        ts,
                        &[&header.encode(), &payload, &crc],
                    );
                    self.enqueue(tx, r);
                }
                Request::AppendRaw {
                    epoch,
                    lsn,
                    frame,
                    tx,
                } => {
                    let r = self
                        .check_raw(epoch, lsn, &frame)
                        .and_then(|(fe, ts)| self.stage(epoch, fe, lsn, ts, &[&frame]));
                    self.enqueue(tx, r);
                }
                Request::Truncate { lsn, tx } => {
                    let _ = tx.send(self.truncate(lsn));
                }
                Request::Fence { epoch, tx } => {
                    if epoch < self.accepted_epoch {
                        let _ = tx.send(Err(WalError::StaleEpoch {
                            frame: epoch,
                            accepted: self.accepted_epoch,
                        }));
                    } else {
                        self.accepted_epoch = epoch;
                        fences.push(tx);
                    }
                }
                Request::Shutdown { tx } => shutdown = Some(tx),
            }
        }
        self.flush();
        for tx in fences {
            let _ = tx.send(match &self.poisoned {
                Some(e) => Err(WalError::Poisoned(e.clone())),
                None => Ok(*self.shared.durable.lock().unwrap()),
            });
        }
        self.refill_spares();
        match shutdown {
            Some(tx) => {
                let _ = tx.send(());
                true
            }
            None => false,
        }
    }

    fn enqueue(&mut self, tx: oneshot::Sender<Result<Lsn, WalError>>, r: Result<Lsn, WalError>) {
        match r {
            Ok(lsn) => self.pending.push((tx, lsn)),
            Err(e) => {
                let _ = tx.send(Err(e));
            }
        }
    }

    /// Validates a replicated frame written at most at `epoch` (a primary's
    /// frames are at its epoch; a backup's stream re-sends earlier ones as is);
    /// returns its epoch and timestamp.
    fn check_raw(&self, epoch: u64, lsn: Lsn, frame: &[u8]) -> Result<(u64, u64), WalError> {
        let (f, n) = Frame::decode(frame)?;
        if epoch < self.accepted_epoch {
            return Err(WalError::StaleEpoch {
                frame: epoch,
                accepted: self.accepted_epoch,
            });
        }
        let last = self
            .staged_last
            .unwrap_or_else(|| *self.shared.durable.lock().unwrap())
            .epoch;
        if n != frame.len()
            || f.header.epoch > epoch
            || f.header.epoch < last
            || f.header.lsn != lsn
        {
            return Err(WalError::FrameMismatch { epoch, lsn });
        }
        if lsn != self.next_lsn {
            return Err(WalError::LsnGap {
                expected: self.next_lsn,
                got: lsn,
            });
        }
        Ok((f.header.epoch, f.header.timestamp_ms))
    }

    /// Appends one encoded frame (given as parts) to the staging buffer, rotating to a
    /// new segment first if it does not fit. `writer` is the epoch of whoever
    /// appends it (checked against, and raising, the accepted epoch); `epoch`
    /// the frame's own.
    fn stage(
        &mut self,
        writer: u64,
        epoch: u64,
        lsn: Lsn,
        ts: u64,
        parts: &[&[u8]],
    ) -> Result<Lsn, WalError> {
        if let Some(e) = &self.poisoned {
            return Err(WalError::Poisoned(e.clone()));
        }
        if writer < self.accepted_epoch {
            return Err(WalError::StaleEpoch {
                frame: writer,
                accepted: self.accepted_epoch,
            });
        }
        let len: usize = parts.iter().map(|p| p.len()).sum();
        if len as u64 > self.cfg.segment_bytes {
            return Err(WalError::FrameTooLarge {
                len,
                max: self.cfg.segment_bytes,
            });
        }
        let active = self.active.as_ref().expect("active segment");
        if active.end + len as u64 > active.len {
            self.flush();
            if let Some(e) = &self.poisoned {
                return Err(WalError::Poisoned(e.clone()));
            }
            if let Err(e) = self.rotate() {
                self.poison(&e);
                return Err(e);
            }
        }
        for p in parts {
            self.staging.extend_from_slice(p);
        }
        self.active.as_mut().unwrap().end += len as u64;
        self.accepted_epoch = writer;
        self.next_lsn = lsn + 1;
        self.last_ts = self.last_ts.max(ts);
        self.staged_last = Some(Position { epoch, lsn });
        self.shared.frames.fetch_add(1, Ordering::Relaxed);
        Ok(lsn)
    }

    /// Writes and syncs staged frames, then acknowledges them.
    fn flush(&mut self) {
        let Some(last) = self.staged_last.take() else {
            return;
        };
        let delay = self.cfg.sync_delay.get();
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        let active = self.active.as_mut().expect("active segment");
        let buf = self.staging.padded();
        let n = buf.len() as u64;
        let started = std::time::Instant::now();
        let r = self.io.write_sync(&active.file, self.write_base, buf);
        metrics::SYNC_SECONDS.observe(started.elapsed().as_secs_f64() + delay.as_secs_f64());
        match r {
            Ok(()) => {
                metrics::SYNC_FRAMES.observe(self.pending.len() as f64);
                metrics::BYTES.inc_by(n);
                *self.shared.durable.lock().unwrap() = last;
                self.shared.flushes.fetch_add(1, Ordering::Relaxed);
                self.shared.bytes.fetch_add(n, Ordering::Relaxed);
                for (tx, lsn) in self.pending.drain(..) {
                    let _ = tx.send(Ok(lsn));
                }
                // Never write into this batch's blocks again.
                self.write_base += n;
                active.end = self.write_base;
                self.staging.clear();
            }
            Err(e) => self.poison(&WalError::Io(e)),
        }
    }

    fn poison(&mut self, e: &WalError) {
        metrics::POISONED.inc();
        let msg = e.to_string();
        tracing::error!(error = %msg, dir = %self.dir.display(), "WAL poisoned");
        for (tx, _) in self.pending.drain(..) {
            let _ = tx.send(Err(WalError::Poisoned(msg.clone())));
        }
        self.staged_last = None;
        self.poisoned = Some(msg);
    }

    /// Seals the active segment and starts a new one at `next_lsn`.
    fn rotate(&mut self) -> Result<(), WalError> {
        if let Some(a) = self.active.take() {
            self.sealed.push_back(Sealed {
                start_lsn: a.start_lsn,
                path: a.path,
            });
        }
        self.open_segment()?;
        self.shared.rotations.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Opens a new active segment starting at `next_lsn`, from a spare if one is ready.
    fn open_segment(&mut self) -> Result<(), WalError> {
        let path = self.dir.join(segment_file_name(self.next_lsn));
        self.collect_spares();
        match self.spares.pop_front() {
            Some(spare) => {
                fs::rename(&spare, &path)?;
                sync_dir(&self.dir)?;
            }
            None => create_sparse(&self.dir, &path, self.cfg.segment_bytes)?,
        }
        let file = self.io.open(&path)?;
        let len = file.file.metadata()?.len();
        self.staging.clear();
        self.write_base = 0;
        self.active = Some(Active {
            start_lsn: self.next_lsn,
            path,
            file,
            len,
            end: 0,
        });
        Ok(())
    }

    /// Drops sealed segments whose frames are all `<= lsn`.
    fn truncate(&mut self, lsn: Lsn) -> Result<Lsn, WalError> {
        let active_start = self.active.as_ref().map_or(self.next_lsn, |a| a.start_lsn);
        let mut changed = false;
        while let Some(front) = self.sealed.front() {
            let next_start = self.sealed.get(1).map_or(active_start, |s| s.start_lsn);
            if next_start - 1 > lsn {
                break;
            }
            let path = front.path.clone();
            self.retire(&path)?;
            self.sealed.pop_front();
            changed = true;
        }
        if changed {
            sync_dir(&self.dir)?;
        }
        let first = self.sealed.front().map_or(active_start, |s| s.start_lsn);
        Ok(first.saturating_sub(1))
    }

    /// Recycles a no-longer-needed segment as a spare, or deletes it.
    fn retire(&mut self, path: &Path) -> Result<(), WalError> {
        let reuse = self.spares.len() + self.prealloc_inflight < self.cfg.spare_segments
            && fs::metadata(path)?.len() == self.cfg.segment_bytes;
        if reuse {
            let spare = self.dir.join(spare_file_name(self.next_spare_id));
            self.next_spare_id += 1;
            fs::rename(path, &spare)?;
            self.spares.push_back(spare);
        } else {
            fs::remove_file(path)?;
        }
        Ok(())
    }

    fn start_prealloc(&mut self) {
        if self.cfg.spare_segments == 0 {
            return;
        }
        let (req, req_rx) = mpsc::channel::<PathBuf>();
        let (done_tx, done) = mpsc::channel();
        let dir = self.dir.clone();
        let len = self.cfg.segment_bytes;
        let thread = std::thread::Builder::new()
            .name("cheaptable-wal-prealloc".into())
            .spawn(move || {
                for path in req_rx {
                    let r = create_prezeroed(&dir, &path, len).map(|_| path);
                    if done_tx.send(r).is_err() {
                        break;
                    }
                }
            });
        match thread {
            Ok(thread) => {
                self.prealloc = Some(Prealloc { req, done, thread });
                self.refill_spares();
            }
            Err(e) => tracing::warn!(error = %e, "no WAL preallocator; segments created sparse"),
        }
    }

    fn collect_spares(&mut self) {
        let Some(p) = &self.prealloc else { return };
        while let Ok(r) = p.done.try_recv() {
            self.prealloc_inflight -= 1;
            match r {
                Ok(path) => self.spares.push_back(path),
                Err(e) => tracing::warn!(error = %e, "WAL segment preallocation failed"),
            }
        }
    }

    fn refill_spares(&mut self) {
        let Some(p) = &self.prealloc else { return };
        while self.spares.len() + self.prealloc_inflight < self.cfg.spare_segments {
            let path = self.dir.join(spare_file_name(self.next_spare_id));
            if p.req.send(path).is_err() {
                return;
            }
            self.next_spare_id += 1;
            self.prealloc_inflight += 1;
        }
    }
}

/// WAL metrics, process-wide (every shard's journal).
mod metrics {
    use std::sync::LazyLock;

    use cheaptable_obs::metrics::prometheus::{Histogram, HistogramOpts, IntCounter};
    use cheaptable_obs::metrics::{LATENCY_BUCKETS, register};

    pub static SYNC_SECONDS: LazyLock<Histogram> = LazyLock::new(|| {
        register(
            Histogram::with_opts(
                HistogramOpts::new(
                    "ct_wal_fdatasync_seconds",
                    "Group-commit write + fdatasync latency",
                )
                .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .unwrap(),
        )
    });
    pub static SYNC_FRAMES: LazyLock<Histogram> = LazyLock::new(|| {
        register(
            Histogram::with_opts(
                HistogramOpts::new(
                    "ct_wal_frames_per_sync",
                    "Frames made durable by one fdatasync",
                )
                .buckets(vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0]),
            )
            .unwrap(),
        )
    });
    pub static BYTES: LazyLock<IntCounter> = LazyLock::new(|| {
        register(
            IntCounter::new(
                "ct_wal_written_bytes_total",
                "Bytes written to WAL segments",
            )
            .unwrap(),
        )
    });
    pub static POISONED: LazyLock<IntCounter> = LazyLock::new(|| {
        register(
            IntCounter::new("ct_wal_poisoned_total", "Journals failed by an I/O error").unwrap(),
        )
    });
}
