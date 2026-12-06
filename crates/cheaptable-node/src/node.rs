//! The set of shards a node hosts, opened from a [`StaticConfig`] (M1).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cheaptable_core::shard::split_ranges;
use cheaptable_storage::{ShardStore, ShardStoreConfig, shard_prefix};
use cheaptable_wal::WalConfig;
use slatedb::db_cache::DbCache;
use slatedb::object_store::ObjectStore;
use tokio::task::JoinHandle;

use crate::config::{StaticConfig, TableConfig};
use crate::error::Result;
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

pub struct Node {
    tables: HashMap<String, TableConfig>,
    shards: HashMap<(String, u32), Arc<Shard>>,
    cache: Option<Arc<dyn DbCache>>,
    maintenance: Mutex<Option<JoinHandle<()>>>,
}

impl Node {
    /// Opens and recovers every configured shard.
    pub async fn open(
        config: StaticConfig,
        object_store: Arc<dyn ObjectStore>,
        cache: Option<Arc<dyn DbCache>>,
        opts: NodeOptions,
    ) -> anyhow::Result<Arc<Node>> {
        config.validate()?;
        let mut shards = HashMap::new();
        let mut tables = HashMap::new();
        for t in config.tables {
            let ranges = split_ranges(t.shard_count)?;
            let ids: Vec<u32> = match &t.shards {
                Some(ids) => ids.clone(),
                None => (0..t.shard_count).collect(),
            };
            for id in ids {
                let mut store_config = opts.store_config.clone();
                if let Some(d) = t.idle_park_after() {
                    store_config.idle_park_after = d;
                }
                let store = ShardStore::new(
                    Arc::clone(&object_store),
                    shard_prefix(&t.tenant_id, &t.table_id, id),
                    cache.clone(),
                    store_config,
                );
                let spec = ShardSpec {
                    tenant_id: t.tenant_id.clone(),
                    table_id: t.table_id.clone(),
                    range: ranges[id as usize],
                    epoch: t.epoch,
                    sync: t.wal_sync,
                    default_ttl_ms: t.default_ttl_ms(),
                    wal_dir: opts.wal_root.join(&t.table_id).join(id.to_string()),
                    wal_config: opts.wal_config.clone(),
                };
                let shard = Shard::open(spec, store)
                    .await
                    .map_err(|e| anyhow::anyhow!("opening {}/{id}: {e}", t.table_id))?;
                shards.insert((t.table_id.clone(), id), shard);
            }
            tables.insert(t.table_id.clone(), t);
        }
        let node = Arc::new(Node {
            tables,
            shards,
            cache,
            maintenance: Mutex::new(None),
        });
        node.spawn_maintenance(opts.maintenance_interval);
        Ok(node)
    }

    pub fn table(&self, table_id: &str) -> Option<&TableConfig> {
        self.tables.get(table_id)
    }

    pub fn shard(&self, table_id: &str, shard_id: u32) -> Option<&Arc<Shard>> {
        self.shards.get(&(table_id.to_owned(), shard_id))
    }

    pub fn shards(&self) -> impl Iterator<Item = &Arc<Shard>> {
        self.shards.values()
    }

    fn spawn_maintenance(self: &Arc<Self>, every: Duration) {
        let weak = Arc::downgrade(self);
        let h = tokio::spawn(async move {
            let mut t = tokio::time::interval(every);
            t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                t.tick().await;
                let Some(node) = weak.upgrade() else { return };
                for s in node.shards.values() {
                    if let Err(e) = s.maintain().await {
                        tracing::warn!(table = %s.table_id, shard = s.shard_id(), error = %e,
                            "shard maintenance failed");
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
        let mut first_err = None;
        for s in self.shards.values() {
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
