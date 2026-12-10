use cheaptable_core::CoreError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error(transparent)]
    Core(#[from] CoreError),
    #[error("slatedb: {0}")]
    Slate(#[from] slatedb::Error),
    #[error("object store: {0}")]
    ObjectStore(#[from] slatedb::object_store::Error),
    #[error("cache: {0}")]
    Cache(String),
    /// Another writer claimed the shard's manifest; this handle can never write again.
    #[error("shard is fenced")]
    Fenced,
    /// A writer at an epoch no newer than this handle's fenced it (it slipped
    /// in before this owner's claim). Reopen the shard: the claim keeps the
    /// stale writer out from then on.
    #[error("shard handle superseded by a stale writer; reopen it")]
    Superseded,
    /// A batch was applied out of WAL order (the WAL is gapless, spec §10.1).
    #[error("LSN gap: expected {expected}, got {got}")]
    LsnGap { expected: u64, got: u64 },
    #[error("stale epoch {got} (applied epoch is {applied})")]
    StaleEpoch { got: u64, applied: u64 },
    #[error("corrupt applied-position record")]
    CorruptPosition,
    /// SlateDB did not close within the bound; the shard is not released.
    #[error("closing SlateDB timed out")]
    CloseTimeout,
}

impl StorageError {
    pub(crate) fn is_fenced(e: &slatedb::Error) -> bool {
        matches!(
            e.kind(),
            slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
        )
    }
}

pub type Result<T> = std::result::Result<T, StorageError>;
