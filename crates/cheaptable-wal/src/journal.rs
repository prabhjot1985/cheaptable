//! Group-commit journal abstraction (spec FR-2.1).
//!
//! TODO(M1): port folio `WalrusUringJournal` (Linux io_uring, O_DIRECT, 4 KiB
//! aligned writes + IORING_OP_FSYNC) and the portable `tokio::fs` fallback.

use bytes::Bytes;
use thiserror::Error;

use crate::frame::FrameFlags;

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
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

/// Group-commit configuration (defaults per spec FR-2.1).
#[derive(Debug, Clone)]
pub struct GroupCommitConfig {
    pub max_delay: std::time::Duration,
    pub max_bytes: usize,
    pub segment_bytes: u64,
}

impl Default for GroupCommitConfig {
    fn default() -> Self {
        Self {
            max_delay: std::time::Duration::from_millis(2),
            max_bytes: 64 * 1024,
            segment_bytes: 64 * 1024 * 1024,
        }
    }
}

/// A durable, epoch-fenced, append-only shard journal.
#[allow(async_fn_in_trait)]
pub trait Journal: Send + Sync {
    /// Appends a batch; resolves once it is `fdatasync`ed locally.
    async fn append(&self, epoch: u64, flags: FrameFlags, payload: Bytes) -> Result<Lsn, WalError>;
    /// Appends a pre-built replicated frame (Backup sink mode, FR-1.4).
    async fn append_raw(&self, epoch: u64, lsn: Lsn, frame: Bytes) -> Result<(), WalError>;
    /// Reclaims ring-buffer space up to and including `lsn` (FR-3.4).
    async fn truncate(&self, lsn: Lsn) -> Result<(), WalError>;
    /// Highest locally `fdatasync`ed `(epoch, lsn)`.
    fn durable_position(&self) -> (u64, Lsn);
}
