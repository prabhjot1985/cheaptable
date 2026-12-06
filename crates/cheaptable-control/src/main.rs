//! `cheaptable-control` — leader-elected controller (spec §5).
//!
//! TODO(M2): etcd leader election, node lease monitoring, Admin + ControlPlaneInternal gRPC.
//! TODO(M3): failover state machine (FENCING -> FenceAndQueryTail -> PromoteShard -> ACTIVE).

use std::net::SocketAddr;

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
    #[arg(long, env = "CT_LISTEN", default_value = "0.0.0.0:7300")]
    listen: SocketAddr,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    tracing::info!(?args, leader_key = %cheaptable_control::keys::leader(), "starting cheaptable-control");

    let _etcd = etcd_client::Client::connect(&args.etcd_endpoints, None).await?;
    tracing::info!("connected to etcd");
    tokio::signal::ctrl_c().await?;
    Ok(())
}
