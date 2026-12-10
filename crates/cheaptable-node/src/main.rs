//! `cheaptable-node` daemon. See the library docs.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use cheaptable_meta::{DEFAULT_ROOT, MetaStore, Pool};
use cheaptable_node::{ClusterAgent, ClusterConfig, Node, NodeOptions, StaticConfig, server};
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
    #[command(flatten)]
    tls: cheaptable_net::TlsArgs,
    #[arg(long, env = "CT_AZ")]
    az: String,
    /// gRPC DataPlane + `/healthz` listener. Port 0 picks a free port.
    #[arg(long, env = "CT_LISTEN", default_value = "0.0.0.0:7400")]
    listen: SocketAddr,
    /// Separate replication listener (`Replication` gRPC between nodes). The API
    /// port always serves it too; without this flag peers use the API port.
    #[arg(long, env = "CT_WAL_LISTEN")]
    wal_listen: Option<SocketAddr>,
    #[arg(long, env = "CT_WAL_DIR", default_value = "./data/wal")]
    wal_dir: PathBuf,
    /// `auto` (io_uring when available), `std` or `uring`.
    #[arg(long, env = "CT_WAL_IO", default_value = "auto")]
    wal_io: String,
    /// Static shard config (JSON, see `cheaptable_node::config`): single-node mode
    /// without a control plane.
    #[arg(long, env = "CT_SHARDS_CONFIG", conflicts_with = "etcd_endpoints")]
    shards_config: Option<PathBuf>,
    /// Cluster mode: register in etcd and host the shards the control plane assigns.
    #[arg(long, env = "CT_ETCD_ENDPOINTS", value_delimiter = ',')]
    etcd_endpoints: Vec<String>,
    /// Root of the cluster's etcd keys.
    #[arg(long, env = "CT_ETCD_PREFIX", default_value = DEFAULT_ROOT)]
    etcd_prefix: String,
    /// DataPlane address published to the proxy (`host:port`). Defaults to the
    /// listen address, with 127.0.0.1 for an unspecified IP.
    #[arg(long, env = "CT_ADVERTISE_ADDR")]
    advertise_addr: Option<String>,
    /// Replication address published for peers; like `--advertise-addr`.
    #[arg(long, env = "CT_WAL_ADVERTISE_ADDR")]
    wal_advertise_addr: Option<String>,
    /// Placement pool: `shared`, or `dedicated` with `--dedicated-tenant-id`.
    #[arg(long, env = "CT_POOL", default_value = "shared")]
    pool: String,
    #[arg(long, env = "CT_DEDICATED_TENANT_ID")]
    dedicated_tenant_id: Option<String>,
    #[arg(long, env = "CT_MAX_SHARDS", default_value_t = 512)]
    max_shards: u32,
    #[arg(long, env = "CT_MAX_PRIMARIES", default_value_t = 256)]
    max_primaries: u32,
    /// Overrides the WAL file system's size for placement.
    #[arg(long, env = "CT_NVME_TOTAL_BYTES")]
    nvme_total_bytes: Option<u64>,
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
    /// Leave compaction and S3 garbage collection to `cheaptable-compactor`
    /// workers instead of running them in-process (FR-3.5).
    #[arg(long, env = "CT_REMOTE_COMPACTION")]
    remote_compaction: bool,
    /// Data-plane requests running at once; more queue per tenant and are
    /// let in fairly (weighted fair queueing).
    #[arg(long, env = "CT_MAX_INFLIGHT", default_value_t = 512)]
    max_inflight: usize,
    /// How long a request routed at a shard epoch this node has not opened
    /// yet waits for it.
    #[arg(long, env = "CT_ROUTE_WAIT_MS", default_value_t = 1000)]
    route_wait_ms: u64,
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
        None => StaticConfig { tables: vec![] },
    };
    if args.shards_config.is_none() && args.etcd_endpoints.is_empty() {
        tracing::warn!("neither --shards-config nor --etcd-endpoints: hosting no shards");
    }
    let pool = match args.pool.as_str() {
        "shared" => Pool::Shared,
        "dedicated" => {
            anyhow::ensure!(
                args.dedicated_tenant_id.is_some(),
                "--pool dedicated needs --dedicated-tenant-id"
            );
            Pool::Dedicated
        }
        other => anyhow::bail!("unknown --pool {other:?}"),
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
    opts.store_config.embedded_compaction = !args.remote_compaction;
    opts.max_inflight = args.max_inflight;
    opts.tls = args.tls.load().context("internal TLS")?;
    opts.route_wait = Duration::from_millis(args.route_wait_ms);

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
    let local = listener.local_addr()?;
    let wal_listener = match args.wal_listen {
        Some(addr) => Some(tokio::net::TcpListener::bind(addr).await?),
        None => None,
    };
    let wal_port = match &wal_listener {
        Some(l) => l.local_addr()?.port(),
        None => local.port(),
    };
    let advertise = |a: &Option<String>, port: u16| {
        a.clone().unwrap_or_else(|| {
            if local.ip().is_unspecified() {
                format!("127.0.0.1:{port}")
            } else {
                format!("{}:{port}", local.ip())
            }
        })
    };
    let agent = if args.etcd_endpoints.is_empty() {
        None
    } else {
        let meta = MetaStore::connect(&args.etcd_endpoints, &args.etcd_prefix).await?;
        let mut cfg = ClusterConfig::new(
            &args.node_id,
            &args.az,
            advertise(&args.advertise_addr, local.port()),
        );
        cfg.wal_addr = match (&args.wal_advertise_addr, &wal_listener) {
            (None, None) => cfg.grpc_addr.clone(),
            (a, _) => advertise(a, wal_port),
        };
        cfg.pool = pool;
        cfg.dedicated_tenant_id = args.dedicated_tenant_id.clone();
        cfg.max_shards = args.max_shards;
        cfg.max_primaries = args.max_primaries;
        cfg.nvme_total_bytes = args.nvme_total_bytes;
        Some(ClusterAgent::start(Arc::clone(&node), meta, cfg).await?)
    };
    let (stop_repl, repl_stopped) = tokio::sync::oneshot::channel::<()>();
    let repl = wal_listener.map(|l| {
        tracing::info!(replication = ?l.local_addr().ok(), "replication listener up");
        tokio::spawn(server::serve_replication(l, Arc::clone(&node), async {
            let _ = repl_stopped.await;
        }))
    });
    // Tests and scripts wait for this line (it carries the real port for `:0`).
    println!("listening on {local}");
    server::serve(listener, Arc::clone(&node), shutdown_signal()).await?;
    let _ = stop_repl.send(());
    if let Some(repl) = repl {
        let _ = repl.await;
    }

    tracing::info!("shutting down: flushing shards to S3");
    match agent {
        // Closes every shard, then leaves the cluster.
        Some(agent) => agent.shutdown().await?,
        None => node.shutdown().await?,
    }
    Ok(())
}
