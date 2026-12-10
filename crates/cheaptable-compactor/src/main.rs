//! `cheaptable-compactor` daemon. See the library docs.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use cheaptable_compactor::{Compactor, CompactorConfig};
use cheaptable_meta::{DEFAULT_ROOT, MetaStore};
use cheaptable_storage::{S3Config, TtlPurge, s3_object_store};
use clap::Parser;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::local::LocalFileSystem;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Parser)]
#[command(version, about = "CheapTable remote compaction worker")]
struct Args {
    /// Unique per process; shown in its etcd claims.
    #[arg(long, env = "CT_COMPACTOR_ID")]
    compactor_id: String,
    #[arg(
        long,
        env = "CT_ETCD_ENDPOINTS",
        value_delimiter = ',',
        default_value = "http://127.0.0.1:2379"
    )]
    etcd_endpoints: Vec<String>,
    #[arg(long, env = "CT_ETCD_PREFIX", default_value = DEFAULT_ROOT)]
    etcd_prefix: String,
    #[arg(long, env = "CT_S3_BUCKET")]
    s3_bucket: Option<String>,
    #[arg(long, env = "CT_S3_REGION")]
    s3_region: Option<String>,
    #[arg(long, env = "CT_S3_ENDPOINT")]
    s3_endpoint: Option<String>,
    /// Local directory instead of S3 (dev/tests only).
    #[arg(long, env = "CT_OBJECT_STORE_DIR", conflicts_with = "s3_bucket")]
    object_store_dir: Option<PathBuf>,
    /// Most shards maintained at once.
    #[arg(long, env = "CT_COMPACTOR_MAX_SHARDS", default_value_t = 64)]
    max_shards: usize,
    /// Compactions run at once per shard.
    #[arg(long, env = "CT_COMPACTOR_CONCURRENCY", default_value_t = 4)]
    concurrency: usize,
    #[arg(long, env = "CT_COMPACTOR_LEASE_SEC", default_value_t = 10)]
    lease_sec: u64,
    /// Expired entities are purged this long after they expired (clock skew).
    #[arg(long, env = "CT_TTL_PURGE_GRACE_SEC", default_value_t = 60)]
    ttl_purge_grace_sec: u64,
    /// A deleted table's S3 data is removed this long after the deletion.
    #[arg(long, env = "CT_TABLE_GC_GRACE_SEC", default_value_t = 60)]
    table_gc_grace_sec: u64,
    /// `/metrics` and `/healthz`.
    #[arg(long, env = "CT_LISTEN", default_value = "0.0.0.0:7500")]
    listen: SocketAddr,
    #[command(flatten)]
    obs: cheaptable_obs::ObsArgs,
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
    Ok(s3_object_store(&S3Config {
        bucket,
        region: args.s3_region.clone(),
        endpoint: args.s3_endpoint.clone(),
        allow_http: args
            .s3_endpoint
            .as_deref()
            .is_some_and(|e| e.starts_with("http://")),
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
    let args = Args::parse();
    let obs = cheaptable_obs::init("cheaptable-compactor", &args.obs)?;
    tracing::info!(?args, "starting cheaptable-compactor");

    let meta = MetaStore::connect(&args.etcd_endpoints, &args.etcd_prefix).await?;
    let mut cfg = CompactorConfig::new(&args.compactor_id);
    cfg.max_shards = args.max_shards;
    cfg.lease_ttl = Duration::from_secs(args.lease_sec);
    cfg.table_gc_grace = Duration::from_secs(args.table_gc_grace_sec);
    cfg.maintenance.ttl_purge = TtlPurge::new(Duration::from_secs(args.ttl_purge_grace_sec));
    cfg.maintenance.compactor.max_concurrent_compactions = args.concurrency;

    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/metrics",
            axum::routing::get(cheaptable_obs::metrics::handler),
        );
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    println!("listening on {}", listener.local_addr()?);
    tokio::spawn(async move { axum::serve(listener, app).await });

    let cancel = CancellationToken::new();
    let run = tokio::spawn(Compactor::new(meta, object_store(&args)?, cfg).run(cancel.clone()));
    shutdown_signal().await;
    tracing::info!("shutting down: releasing shards");
    cancel.cancel();
    run.await??;
    obs.shutdown();
    Ok(())
}
