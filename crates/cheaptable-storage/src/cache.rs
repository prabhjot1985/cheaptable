//! Node-wide SlateDB block cache (FR-3.6) and object-store construction.
//!
//! One cache is shared by every shard on a node; each shard isolates its entries with
//! a `db_cache_id` derived from its S3 prefix, so a reopened (unparked) shard finds its
//! blocks again in the NVMe tier.

use std::path::PathBuf;
use std::sync::Arc;

use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, PsyncIoEngineConfig,
};
use slatedb::db_cache::foyer::{FoyerCache, FoyerCacheOptions};
use slatedb::db_cache::foyer_hybrid::FoyerHybridCache;
use slatedb::db_cache::{CachedEntry, DbCache};
use slatedb::object_store::ObjectStore;
use slatedb::object_store::aws::AmazonS3Builder;

use crate::{Result, StorageError};

/// NVMe tier of the hybrid cache.
#[derive(Debug, Clone)]
pub struct DiskCacheConfig {
    pub dir: PathBuf,
    pub capacity_bytes: usize,
    pub block_size_bytes: usize,
}

#[derive(Debug, Clone)]
pub struct CacheConfig {
    pub memory_bytes: usize,
    /// `None` gives a RAM-only `FoyerCache`.
    pub disk: Option<DiskCacheConfig>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            memory_bytes: 256 * 1024 * 1024,
            disk: None,
        }
    }
}

/// Builds the node-wide cache. The caller owns it and must `close()` it after every
/// shard using it has been closed.
pub async fn build_db_cache(config: &CacheConfig) -> Result<Arc<dyn DbCache>> {
    let Some(disk) = &config.disk else {
        return Ok(Arc::new(FoyerCache::new_with_opts(FoyerCacheOptions {
            max_capacity: config.memory_bytes as u64,
            ..FoyerCacheOptions::default()
        })));
    };
    let device = FsDeviceBuilder::new(&disk.dir)
        .with_capacity(disk.capacity_bytes)
        .build()
        .map_err(|e| StorageError::Cache(e.to_string()))?;
    let cache = HybridCacheBuilder::new()
        .with_name("cheaptable-block-cache")
        .memory(config.memory_bytes)
        .with_weighter(|_, v: &CachedEntry| v.size())
        .storage()
        .with_io_engine_config(PsyncIoEngineConfig::new())
        .with_engine_config(BlockEngineConfig::new(device).with_block_size(disk.block_size_bytes))
        .build()
        .await
        .map_err(|e| StorageError::Cache(e.to_string()))?;
    Ok(Arc::new(FoyerHybridCache::new_with_cache(cache)))
}

/// Stable per-shard cache scope.
pub(crate) fn cache_id(prefix: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(prefix.as_bytes())
}

/// S3 (or an S3 emulator such as LocalStack) bucket settings. Credentials come from the
/// standard AWS environment / instance profile.
#[derive(Debug, Clone, Default)]
pub struct S3Config {
    pub bucket: String,
    pub region: Option<String>,
    /// e.g. `http://127.0.0.1:4566` for LocalStack (`deploy/local`).
    pub endpoint: Option<String>,
    pub allow_http: bool,
}

pub fn s3_object_store(config: &S3Config) -> Result<Arc<dyn ObjectStore>> {
    let mut b = AmazonS3Builder::from_env().with_bucket_name(&config.bucket);
    if let Some(r) = &config.region {
        b = b.with_region(r);
    }
    if let Some(e) = &config.endpoint {
        // Emulators such as LocalStack need path-style addressing.
        b = b.with_endpoint(e).with_virtual_hosted_style_request(false);
    }
    Ok(Arc::new(b.with_allow_http(config.allow_http).build()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn builds_ram_and_hybrid() {
        build_db_cache(&CacheConfig::default()).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let c = build_db_cache(&CacheConfig {
            memory_bytes: 1 << 20,
            disk: Some(DiskCacheConfig {
                dir: dir.path().to_path_buf(),
                capacity_bytes: 4 << 20,
                block_size_bytes: 1 << 20,
            }),
        })
        .await
        .unwrap();
        c.close().await.unwrap();
    }
}
