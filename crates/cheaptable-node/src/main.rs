//! `cheaptable-node` daemon. See the library docs.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use cheaptable_node::{Node, NodeOptions, StaticConfig, server};
use cheaptable_storage::{CacheConfig, DiskCacheConfig, S3Config, build_db_cache, s3_object_store};
use cheaptable_wal::IoMode;
use clap::Parser;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::local::LocalFileSystem;

#[derive(Debug, Parser)]
#[command(version, about = "CheapTable Partition Node")]
struct Args {
    #[arg(long, env = "CT_NODE_ID")]
    node_id: String,
    #[arg(long, env = "CT_AZ")]
    az: String,
    /// gRPC DataPlane + `/healthz` listener. Port 0 picks a free port.
    #[arg(long, env = "CT_LISTEN", default_value = "0.0.0.0:7400")]
    listen: SocketAddr,
    /// Replication listener (M3; unused in M1).
    #[arg(long, env = "CT_WAL_LISTEN", default_value = "0.0.0.0:7401")]
    wal_listen: SocketAddr,
    #[arg(long, env = "CT_WAL_DIR", default_value = "./data/wal")]
    wal_dir: PathBuf,
    /// `auto` (io_uring when available), `std` or `uring`.
    #[arg(long, env = "CT_WAL_IO", default_value = "auto")]
    wal_io: String,
    /// Static shard config (JSON, see `cheaptable_node::config`). Without it the node
    /// hosts no shards; M2 replaces it with assignments from etcd.
    #[arg(long, env = "CT_SHARDS_CONFIG")]
    shards_config: Option<PathBuf>,
    #[arg(
        long,
        env = "CT_CONTROL_ENDPOINT",
        default_value = "http://127.0.0.1:7300"
    )]
    control_endpoint: String,
    #[arg(long, env = "CT_S3_BUCKET")]
    s3_bucket: Option<String>,
    #[arg(long, env = "CT_S3_REGION")]
    s3_region: Option<String>,
    /// e.g. `http://127.0.0.1:4566` for LocalStack.
    #[arg(long, env = "CT_S3_ENDPOINT")]
    s3_endpoint: Option<String>,
    /// Use a local directory as the object store instead of S3 (dev/tests only).
    #[arg(long, env = "CT_OBJECT_STORE_DIR", conflicts_with = "s3_bucket")]
    object_store_dir: Option<PathBuf>,
    #[arg(long, env = "CT_CACHE_MEMORY_MB", default_value_t = 256)]
    cache_memory_mb: usize,
    /// NVMe tier of the block cache; RAM-only when unset.
    #[arg(long, env = "CT_CACHE_DISK_DIR")]
    cache_disk_dir: Option<PathBuf>,
    #[arg(long, env = "CT_CACHE_DISK_MB", default_value_t = 4096)]
    cache_disk_mb: usize,
    /// Oldest unflushed write's age that triggers an S3 L0 flush (FR-3.2).
    #[arg(long, env = "CT_MEMTABLE_FLUSH_AGE_MS", default_value_t = 30_000)]
    memtable_flush_age_ms: u64,
    #[arg(long, env = "CT_MEMTABLE_FLUSH_MB", default_value_t = 32)]
    memtable_flush_mb: usize,
    #[arg(long, env = "CT_IDLE_PARK_AFTER_SEC", default_value_t = 300)]
    idle_park_after_sec: u64,
}

fn object_store(args: &Args) -> anyhow::Result<Arc<dyn ObjectStore>> {
    if let Some(dir) = &args.object_store_dir {
        std::fs::create_dir_all(dir)?;
        return Ok(Arc::new(LocalFileSystem::new_with_prefix(dir)?));
    }
    let bucket = args
        .s3_bucket
        .clone()
        .context("one of --s3-bucket or --object-store-dir is required")?;
    let allow_http = args
        .s3_endpoint
        .as_deref()
        .is_some_and(|e| e.starts_with("http://"));
    Ok(s3_object_store(&S3Config {
        bucket,
        region: args.s3_region.clone(),
        endpoint: args.s3_endpoint.clone(),
        allow_http,
    })?)
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = ctrl_c.await;
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Logs go to stderr; stdout carries only the `listening on` line.
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    tracing::info!(?args, "starting cheaptable-node");

    let config = match &args.shards_config {
        Some(path) => StaticConfig::from_json(
            &std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?,
        )?,
        None => {
            tracing::warn!("no --shards-config: hosting no shards until M2 assigns them");
            StaticConfig { tables: vec![] }
        }
    };
    let mut opts = NodeOptions::new(&args.wal_dir);
    opts.wal_config.io = match args.wal_io.as_str() {
        "auto" => IoMode::Auto,
        "std" => IoMode::Std,
        "uring" => IoMode::Uring,
        other => anyhow::bail!("unknown --wal-io {other:?}"),
    };
    opts.store_config.memtable_flush_age = Duration::from_millis(args.memtable_flush_age_ms);
    opts.store_config.memtable_flush_bytes = args.memtable_flush_mb * 1024 * 1024;
    opts.store_config.idle_park_after = Duration::from_secs(args.idle_park_after_sec);

    let cache = build_db_cache(&CacheConfig {
        memory_bytes: args.cache_memory_mb * 1024 * 1024,
        disk: args.cache_disk_dir.clone().map(|dir| DiskCacheConfig {
            dir,
            capacity_bytes: args.cache_disk_mb * 1024 * 1024,
            block_size_bytes: 1024 * 1024,
        }),
    })
    .await?;
    let node = Node::open(config, object_store(&args)?, Some(cache), opts).await?;

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    // Tests and scripts wait for this line (it carries the real port for `:0`).
    println!("listening on {}", listener.local_addr()?);
    server::serve(listener, Arc::clone(&node), shutdown_signal()).await?;

    tracing::info!("shutting down: flushing shards to S3");
    node.shutdown().await?;
    Ok(())
}
