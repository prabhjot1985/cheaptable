//! CheapTable hot-path WAL (spec §10.1, FR-2.1, FR-2.3, FR-3.4).
//!
//! * [`frame`] – CTWL frame header + CRC32C encode/decode and torn-tail scan
//! * [`journal`] – [`Wal`]: per-shard group-commit journal, epoch fencing, truncation
//! * [`segment`] – ring-buffer segment files (`wal_<start_lsn:020>.seg`, spares)
//! * [`reader`] – [`TailReader`]: reads frames back by LSN (replication catch-up)
//! * [`io`] – `io_uring` + `O_DIRECT` backend (Linux) and portable fallback
//!
//! ```no_run
//! # async fn demo() -> Result<(), cheaptable_wal::WalError> {
//! use cheaptable_wal::{FrameFlags, Wal, WalConfig};
//!
//! // `flushed_lsn` comes from the shard's SlateDB manifest (0 for a new shard).
//! let (wal, recovery) = Wal::open("/nvme/wal/shard-7", WalConfig::default(), 0).await?;
//! for frame in recovery.frames {
//!     // replay frame.payload into the MemTable
//! }
//! let lsn = wal.append(1, FrameFlags::default(), "batch".into()).await?; // durable
//! wal.truncate(lsn).await?; // once SlateDB has flushed up to `lsn` to S3
//! # Ok(()) }
//! ```

pub mod frame;
pub mod io;
pub mod journal;
pub mod reader;
mod recovery;
pub mod segment;

pub use frame::{Frame, FrameFlags, FrameHeader};
pub use io::IoMode;
pub use journal::{
    DurableAck, Journal, Lsn, Position, Recovery, SyncDelay, Wal, WalConfig, WalError, WalStats,
};
pub use reader::TailReader;
