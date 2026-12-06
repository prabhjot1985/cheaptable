//! `cheaptable-node` — Partition Node daemon (spec §1, §4.3, §7.1).
//!
//! TODO(M1): DataPlane service (CRUD, Query, EGT) + Non-HA owner mode.
//! TODO(M3): ReplicationService (Primary fan-out, Backup sink, fencing).
//! TODO(M4): multiplexed axum REST + tonic gRPC on one mTLS listener, WFQ.

use std::net::SocketAddr;

use clap::Parser;

#[derive(Debug, Parser)]
#[command(version, about = "CheapTable Partition Node")]
struct Args {
    #[arg(long, env = "CT_NODE_ID")]
    node_id: String,
    #[arg(long, env = "CT_AZ")]
    az: String,
    #[arg(long, env = "CT_LISTEN", default_value = "0.0.0.0:7400")]
    listen: SocketAddr,
    #[arg(long, env = "CT_WAL_LISTEN", default_value = "0.0.0.0:7401")]
    wal_listen: SocketAddr,
    #[arg(long, env = "CT_WAL_DIR", default_value = "./data/wal")]
    wal_dir: std::path::PathBuf,
    #[arg(
        long,
        env = "CT_CONTROL_ENDPOINT",
        default_value = "http://127.0.0.1:7300"
    )]
    control_endpoint: String,
    #[arg(long, env = "CT_S3_BUCKET")]
    s3_bucket: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    tracing::info!(?args, "starting cheaptable-node");

    let app = axum::Router::new().route("/healthz", axum::routing::get(|| async { "ok" }));
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
