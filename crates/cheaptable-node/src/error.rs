use cheaptable_storage::StorageError;
use cheaptable_wal::WalError;
use thiserror::Error;

use crate::ops::OpError;

#[derive(Debug, Error)]
pub enum NodeError {
    #[error(transparent)]
    Op(#[from] OpError),
    /// An EGT operation failed; the whole batch was aborted.
    #[error("operation {index}: {source}")]
    Batch { index: usize, source: OpError },
    /// The route names a shard this node does not host at `expected_epoch`.
    #[error("stale route: shard epoch is {current}")]
    StaleEpoch { current: u64 },
    /// The shard was closed: handed to another node, deleted, or the node is
    /// shutting down. Clients refresh their route.
    #[error("shard closed (epoch {current})")]
    ShardClosed { current: u64 },
    /// An HA primary already opened at this epoch: it may not write new frames
    /// at it. The controller moves the shard to a new epoch.
    #[error("HA primary already opened at epoch {epoch}; needs a new epoch")]
    NeedsEpoch { epoch: u64 },
    /// The PartitionKey does not hash into the routed shard.
    #[error("PartitionKey does not belong to shard {shard_id}")]
    WrongShard { shard_id: u32 },
    #[error("tenant may not access this table")]
    PermissionDenied,
    /// The shard hit a WAL or storage failure and accepts no more requests until
    /// it is reopened; or an HA primary cannot reach a backup.
    #[error("shard unavailable: {0}")]
    Unavailable(String),
    #[error("storage: {0}")]
    Storage(#[from] StorageError),
    #[error("wal: {0}")]
    Wal(#[from] WalError),
}

pub type Result<T> = std::result::Result<T, NodeError>;
