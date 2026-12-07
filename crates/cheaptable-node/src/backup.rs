//! Backup replica in sink mode (spec FR-1.4): a shard's WAL and nothing else.
//!
//! No SlateDB, no MemTable, no reads. The Primary streams frames over
//! `ReplicateBatch` (see [`crate::replication`]); each is appended to the local
//! journal as is and acknowledged once `fdatasync`ed. The journal's accepted
//! epoch only rises: frames, streams and fences from a lower epoch are
//! rejected, which is what stops a deposed Primary from reaching quorum.
//!
//! One stream feeds a backup at a time. A newer one (reconnect, new primary)
//! takes over: the older one sees the generation change and ends.

use std::path::PathBuf;
use std::sync::Arc;

use cheaptable_wal::{Position, Wal, WalConfig, WalError};
use tokio::sync::{Mutex, OwnedMutexGuard, watch};

use crate::error::{NodeError, Result};

pub struct BackupShard {
    pub table_id: String,
    pub shard_id: u32,
    dir: PathBuf,
    wal_config: WalConfig,
    /// `None` once closed.
    wal: Mutex<Option<Wal>>,
    /// Highest epoch accepted (from a fence or a stream); only rises.
    accepted: watch::Sender<u64>,
    /// Bumped by every new stream; older streams end when it changes.
    generation: watch::Sender<u64>,
    /// Held by the stream that currently feeds the backup.
    stream: Arc<Mutex<()>>,
}

impl BackupShard {
    /// Opens (recovering) the shard's journal in sink mode, accepting `epoch`.
    pub async fn open(
        table_id: &str,
        shard_id: u32,
        dir: PathBuf,
        wal_config: WalConfig,
        epoch: u64,
    ) -> Result<Arc<BackupShard>> {
        let (wal, rec) = Wal::open_sink(&dir, wal_config.clone()).await?;
        let accepted = epoch.max(rec.last.epoch);
        wal.fence(accepted).await?;
        tracing::info!(table = %table_id, shard = shard_id, epoch = accepted,
            last = ?rec.last, torn_tail = rec.torn_tail, "backup replica open");
        Ok(Arc::new(BackupShard {
            table_id: table_id.to_owned(),
            shard_id,
            dir,
            wal_config,
            wal: Mutex::new(Some(wal)),
            accepted: watch::Sender::new(accepted),
            generation: watch::Sender::new(0),
            stream: Arc::new(Mutex::new(())),
        }))
    }

    pub fn accepted_epoch(&self) -> u64 {
        *self.accepted.borrow()
    }

    pub fn subscribe_accepted(&self) -> watch::Receiver<u64> {
        self.accepted.subscribe()
    }

    pub fn subscribe_generation(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    /// The journal, while open.
    pub async fn wal(&self) -> Result<Wal> {
        self.wal.lock().await.clone().ok_or(NodeError::ShardClosed {
            current: self.accepted_epoch(),
        })
    }

    /// Last durable frame.
    pub async fn position(&self) -> Result<Position> {
        Ok(self.wal().await?.durable_position())
    }

    fn raise(&self, epoch: u64) -> Result<()> {
        let mut stale = None;
        self.accepted.send_if_modified(|a| {
            if epoch < *a {
                stale = Some(*a);
                false
            } else if epoch > *a {
                *a = epoch;
                true
            } else {
                false
            }
        });
        match stale {
            Some(current) => Err(NodeError::StaleEpoch { current }),
            None => Ok(()),
        }
    }

    /// Rejects everything below `epoch` from now on (FR-4.2) and returns the
    /// last durable frame, after syncing anything queued.
    pub async fn fence(&self, epoch: u64) -> Result<Position> {
        self.raise(epoch)?;
        let wal = self.wal().await?;
        Ok(wal.fence(epoch).await?)
    }

    /// A stream at `epoch` takes over: older streams end. Returns its
    /// generation and the lock it must hold while feeding the backup.
    pub async fn take_over(&self, epoch: u64) -> Result<(u64, OwnedMutexGuard<()>)> {
        self.raise(epoch)?;
        let wal = self.wal().await?;
        wal.fence(epoch).await?;
        let mut gen_ = 0;
        self.generation.send_modify(|g| {
            *g += 1;
            gen_ = *g;
        });
        let guard = Arc::clone(&self.stream).lock_owned().await;
        Ok((gen_, guard))
    }

    /// Discards the whole log; the next frame is `start_lsn` (everything below
    /// is in S3). Only the stream holding [`Self::take_over`]'s lock calls this.
    pub async fn reset(&self, start_lsn: u64, epoch: u64) -> Result<()> {
        let mut g = self.wal.lock().await;
        let Some(old) = g.take() else {
            return Err(NodeError::ShardClosed { current: epoch });
        };
        let _ = old.close().await;
        let dir = self.dir.clone();
        tokio::task::spawn_blocking(move || match std::fs::remove_dir_all(&dir) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        })
        .await
        .map_err(|e| WalError::Io(std::io::Error::other(e)))?
        .map_err(WalError::Io)?;
        let (wal, _) = Wal::open(
            &self.dir,
            self.wal_config.clone(),
            start_lsn.saturating_sub(1),
        )
        .await?;
        wal.fence(epoch.max(self.accepted_epoch())).await?;
        tracing::info!(table = %self.table_id, shard = self.shard_id, start_lsn,
            "backup log reset to the primary's S3 point");
        *g = Some(wal);
        Ok(())
    }

    /// Reclaims frames `<= lsn` (in S3).
    pub async fn truncate(&self, lsn: u64) -> Result<u64> {
        Ok(self.wal().await?.truncate(lsn).await?)
    }

    /// Stops the journal (its files stay). Streams fail from now on.
    pub async fn close(&self) -> Result<()> {
        self.generation.send_modify(|g| *g += 1);
        let wal = self.wal.lock().await.take();
        if let Some(w) = wal {
            w.close().await?;
        }
        Ok(())
    }
}
