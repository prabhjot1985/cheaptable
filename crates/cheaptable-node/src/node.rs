//! The set of shards a node hosts. Static mode opens them from a
//! [`StaticConfig`] at start; cluster mode ([`crate::cluster`]) opens and closes
//! them as the control plane assigns them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use cheaptable_core::shard::{ShardRange, split_ranges};
use cheaptable_storage::{ShardStore, ShardStoreConfig, shard_prefix};
use cheaptable_wal::WalConfig;
use slatedb::db_cache::DbCache;
use slatedb::object_store::ObjectStore;
use tokio::task::JoinHandle;

use crate::config::{StaticConfig, WalSync};
use crate::error::{NodeError, Result};
use crate::shard::{Shard, ShardSpec};

#[derive(Clone)]
pub struct NodeOptions {
    /// Root of the per-shard WAL directories: `<root>/<table_id>/<shard_id>`.
    pub wal_root: PathBuf,
    pub wal_config: WalConfig,
    pub store_config: ShardStoreConfig,
    /// How often [`Shard::maintain`] runs (WAL truncation, idle parking).
    pub maintenance_interval: Duration,
}

impl NodeOptions {
    pub fn new(wal_root: impl Into<PathBuf>) -> Self {
        Self {
            wal_root: wal_root.into(),
            wal_config: WalConfig::default(),
            store_config: ShardStoreConfig::default(),
            maintenance_interval: Duration::from_secs(1),
        }
    }
}

/// What a node needs to host one shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardParams {
    pub tenant_id: String,
    pub table_id: String,
    pub range: ShardRange,
    pub epoch: u64,
    pub sync: WalSync,
    pub default_ttl_ms: u64,
    /// Overrides the node's idle-park timeout.
    pub idle_park_after: Option<Duration>,
}

type ShardKey = (String, u32);

pub struct Node {
    shards: RwLock<HashMap<ShardKey, Arc<Shard>>>,
    object_store: Arc<dyn ObjectStore>,
    cache: Option<Arc<dyn DbCache>>,
    opts: NodeOptions,
    maintenance: Mutex<Option<JoinHandle<()>>>,
}

impl Node {
    /// A node hosting no shards yet.
    pub fn new(
        object_store: Arc<dyn ObjectStore>,
        cache: Option<Arc<dyn DbCache>>,
        opts: NodeOptions,
    ) -> Arc<Node> {
        let every = opts.maintenance_interval;
        let node = Arc::new(Node {
            shards: RwLock::new(HashMap::new()),
            object_store,
            cache,
            opts,
            maintenance: Mutex::new(None),
        });
        node.spawn_maintenance(every);
        node
    }

    /// Opens and recovers every shard in a static config.
    pub async fn open(
        config: StaticConfig,
        object_store: Arc<dyn ObjectStore>,
        cache: Option<Arc<dyn DbCache>>,
        opts: NodeOptions,
    ) -> anyhow::Result<Arc<Node>> {
        config.validate()?;
        let node = Node::new(object_store, cache, opts);
        for t in config.tables {
            let ranges = split_ranges(t.shard_count)?;
            let ids: Vec<u32> = match &t.shards {
                Some(ids) => ids.clone(),
                None => (0..t.shard_count).collect(),
            };
            for id in ids {
                let params = ShardParams {
                    tenant_id: t.tenant_id.clone(),
                    table_id: t.table_id.clone(),
                    range: ranges[id as usize],
                    epoch: t.epoch,
                    sync: t.wal_sync,
                    default_ttl_ms: t.default_ttl_ms(),
                    idle_park_after: t.idle_park_after(),
                };
                node.open_shard(params)
                    .await
                    .map_err(|e| anyhow::anyhow!("opening {}/{id}: {e}", t.table_id))?;
            }
        }
        Ok(node)
    }

    pub fn options(&self) -> &NodeOptions {
        &self.opts
    }

    pub fn wal_root(&self) -> &Path {
        &self.opts.wal_root
    }

    pub fn wal_dir(&self, table_id: &str, shard_id: u32) -> PathBuf {
        self.opts.wal_root.join(table_id).join(shard_id.to_string())
    }

    /// Opens and recovers a shard (S3 state, then local WAL replay) and starts
    /// serving it. Fails if the node already hosts it.
    pub async fn open_shard(&self, p: ShardParams) -> Result<Arc<Shard>> {
        let key = (p.table_id.clone(), p.range.shard_id);
        if self.shards.read().unwrap().contains_key(&key) {
            return Err(NodeError::Unavailable(format!(
                "shard {}/{} is already open",
                p.table_id, p.range.shard_id
            )));
        }
        let mut store_config = self.opts.store_config.clone();
        if let Some(d) = p.idle_park_after {
            store_config.idle_park_after = d;
        }
        let store = ShardStore::new(
            Arc::clone(&self.object_store),
            shard_prefix(&p.tenant_id, &p.table_id, p.range.shard_id),
            self.cache.clone(),
            store_config,
        );
        let spec = ShardSpec {
            tenant_id: p.tenant_id,
            table_id: p.table_id,
            range: p.range,
            epoch: p.epoch,
            sync: p.sync,
            default_ttl_ms: p.default_ttl_ms,
            wal_dir: self.wal_dir(&key.0, key.1),
            wal_config: self.opts.wal_config.clone(),
        };
        let shard = Shard::open(spec, store).await?;
        let inserted = {
            let mut map = self.shards.write().unwrap();
            let fresh = !map.contains_key(&key);
            if fresh {
                map.insert(key.clone(), Arc::clone(&shard));
            }
            fresh
        };
        if !inserted {
            // Lost a race with another open of the same shard; ours never served.
            let _ = shard.close().await;
            return Err(NodeError::Unavailable(format!(
                "shard {}/{} is already open",
                key.0, key.1
            )));
        }
        Ok(shard)
    }

    /// Stops serving a shard, then closes it: waits for in-flight writes, flushes
    /// to S3, truncates the WAL. `None` if the node does not host it.
    pub async fn close_shard(&self, table_id: &str, shard_id: u32) -> Option<Result<()>> {
        let shard = self
            .shards
            .write()
            .unwrap()
            .remove(&(table_id.to_owned(), shard_id))?;
        Some(shard.close().await)
    }

    /// Deletes a shard's local WAL directory (the node no longer owns the shard).
    pub fn remove_wal(&self, table_id: &str, shard_id: u32) -> std::io::Result<()> {
        let dir = self.wal_dir(table_id, shard_id);
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        // Drop the table directory once its last shard is gone.
        let _ = std::fs::remove_dir(self.opts.wal_root.join(table_id));
        Ok(())
    }

    /// Shards with a WAL directory on this node, hosted or not.
    pub fn local_wal_dirs(&self) -> Vec<(String, u32)> {
        let mut out = vec![];
        let Ok(tables) = std::fs::read_dir(&self.opts.wal_root) else {
            return out;
        };
        for t in tables.flatten() {
            let Ok(table_id) = t.file_name().into_string() else {
                continue;
            };
            let Ok(shards) = std::fs::read_dir(t.path()) else {
                continue;
            };
            for s in shards.flatten() {
                if let Some(id) = s.file_name().to_str().and_then(|n| n.parse().ok()) {
                    out.push((table_id.clone(), id));
                }
            }
        }
        out
    }

    pub fn shard(&self, table_id: &str, shard_id: u32) -> Option<Arc<Shard>> {
        self.shards
            .read()
            .unwrap()
            .get(&(table_id.to_owned(), shard_id))
            .cloned()
    }

    /// Every hosted shard.
    pub fn shards(&self) -> Vec<Arc<Shard>> {
        self.shards.read().unwrap().values().cloned().collect()
    }

    fn spawn_maintenance(self: &Arc<Self>, every: Duration) {
        let weak = Arc::downgrade(self);
        let h = tokio::spawn(async move {
            let mut t = tokio::time::interval(every);
            t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                t.tick().await;
                let Some(node) = weak.upgrade() else { return };
                for s in node.shards() {
                    match s.maintain().await {
                        Ok(_) | Err(NodeError::ShardClosed { .. }) => {}
                        Err(e) => {
                            tracing::warn!(table = %s.table_id, shard = s.shard_id(), error = %e,
                                "shard maintenance failed");
                        }
                    }
                }
            }
        });
        *self.maintenance.lock().unwrap() = Some(h);
    }

    /// Graceful shutdown: flush every shard to S3 and close its WAL.
    pub async fn shutdown(&self) -> Result<()> {
        if let Some(h) = self.maintenance.lock().unwrap().take() {
            h.abort();
        }
        let shards: Vec<_> = self
            .shards
            .write()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        let mut first_err = None;
        for s in shards {
            if let Err(e) = s.close().await {
                tracing::error!(table = %s.table_id, shard = s.shard_id(), error = %e,
                    "closing shard failed");
                first_err.get_or_insert(e);
            }
        }
        if let Some(c) = &self.cache
            && let Err(e) = c.close().await
        {
            tracing::warn!(error = %e, "closing block cache failed");
        }
        first_err.map_or(Ok(()), Err)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Some(h) = self.maintenance.get_mut().unwrap().take() {
            h.abort();
        }
    }
}
