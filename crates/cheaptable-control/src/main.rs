//! `cheaptable-control` — leader-elected controller (spec §5). See the library docs.

use std::net::SocketAddr;
use std::time::Duration;

use cheaptable_control::service::serve;
use cheaptable_control::{Controller, ControllerConfig, ControllerHandle};
use cheaptable_meta::{DEFAULT_ROOT, MetaStore};
use clap::Parser;

#[derive(Debug, Parser)]
#[command(version, about = "CheapTable control plane")]
struct Args {
    #[arg(long, env = "CT_CONTROLLER_ID")]
    controller_id: String,
    #[arg(
        long,
        env = "CT_ETCD_ENDPOINTS",
        value_delimiter = ',',
        default_value = "http://127.0.0.1:2379"
    )]
    etcd_endpoints: Vec<String>,
    /// Root of the cluster's etcd keys.
    #[arg(long, env = "CT_ETCD_PREFIX", default_value = DEFAULT_ROOT)]
    etcd_prefix: String,
    /// Admin + ClusterAdmin gRPC and `/healthz`. Port 0 picks a free port.
    #[arg(long, env = "CT_LISTEN", default_value = "0.0.0.0:7300")]
    listen: SocketAddr,
    /// Address other processes reach this controller at (`host:port`); published
    /// in the leader record. Defaults to the listen address, with 127.0.0.1 for
    /// an unspecified IP.
    #[arg(long, env = "CT_ADVERTISE_ADDR")]
    advertise_addr: Option<String>,
    /// CREATING tables whose shards are not all ready by then fail.
    #[arg(long, env = "CT_CREATE_TIMEOUT_MS", default_value_t = 10_000)]
    create_timeout_ms: u64,
    #[arg(long, env = "CT_ELECTION_TTL_SEC", default_value_t = 5)]
    election_ttl_sec: u64,
    /// Table quota for tenants without their own (unlimited when unset).
    #[arg(long, env = "CT_DEFAULT_MAX_TABLES")]
    default_max_tables: Option<u32>,
    /// Shard quota for tenants without their own (unlimited when unset).
    #[arg(long, env = "CT_DEFAULT_MAX_SHARDS")]
    default_max_shards: Option<u32>,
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
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    tracing::info!(?args, "starting cheaptable-control");

    let meta = MetaStore::connect(&args.etcd_endpoints, &args.etcd_prefix).await?;
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let local = listener.local_addr()?;
    let advertise = args.advertise_addr.clone().unwrap_or_else(|| {
        if local.ip().is_unspecified() {
            format!("127.0.0.1:{}", local.port())
        } else {
            local.to_string()
        }
    });
    let mut cfg = ControllerConfig::new(&args.controller_id, format!("http://{advertise}"));
    cfg.create_timeout = Duration::from_millis(args.create_timeout_ms);
    cfg.election_ttl = Duration::from_secs(args.election_ttl_sec);
    cfg.default_quotas.max_tables = args.default_max_tables;
    cfg.default_quotas.max_shards = args.default_max_shards;

    let handle = ControllerHandle::spawn(Controller::new(meta, cfg));
    // Tests and scripts wait for this line (it carries the real port for `:0`).
    println!("listening on {local}");
    serve(listener, handle.controller.clone(), shutdown_signal()).await?;
    tracing::info!("shutting down: resigning leadership");
    handle.shutdown().await;
    Ok(())
}
