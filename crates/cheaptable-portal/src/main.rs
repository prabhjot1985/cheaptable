//! `cheaptable-portal` — the `/cheaptable` (tenant) and `/ops` (operator) web
//! portals. See the library docs.

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Context;
use cheaptable_meta::{DEFAULT_ROOT, MetaStore};
use cheaptable_portal::control::Control;
use cheaptable_portal::{EdgeConfig, Portal, PortalConfig, router};
use clap::Parser;

#[derive(Debug, Parser)]
#[command(version, about = "CheapTable web portals")]
struct Args {
    #[arg(long, env = "CT_PORTAL_LISTEN", default_value = "0.0.0.0:8090")]
    listen: SocketAddr,
    #[arg(
        long,
        env = "CT_ETCD_ENDPOINTS",
        value_delimiter = ',',
        default_value = "http://127.0.0.1:2379"
    )]
    etcd_endpoints: Vec<String>,
    #[arg(long, env = "CT_ETCD_PREFIX", default_value = DEFAULT_ROOT)]
    etcd_prefix: String,
    /// Any controller; writes follow the leader.
    #[arg(
        long,
        env = "CT_CONTROL_ENDPOINT",
        default_value = "http://127.0.0.1:7300"
    )]
    control: String,
    #[command(flatten)]
    tls: cheaptable_net::TlsArgs,
    /// Shared secret operators sign in to `/ops` with. Required.
    #[arg(long, env = "CT_PORTAL_OPS_TOKEN", hide_env_values = true)]
    ops_token: String,
    /// The public edge (valkv-apg) the portal calls tenants' APIs through,
    /// e.g. `http://apg:8080`. Without it the customer portal cannot reach
    /// tables or data.
    #[arg(long, env = "CT_PORTAL_EDGE_URL")]
    edge_url: Option<String>,
    /// Tenant `T` is served at `T.<this>` on the edge.
    #[arg(long, env = "CT_APG_BASE_DOMAIN", default_value = "ct.localhost")]
    base_domain: String,
    /// The endpoint shown to tenants; `{tenant}` is replaced. Default:
    /// `http://{tenant}.<base domain>`.
    #[arg(long, env = "CT_PORTAL_PUBLIC_ENDPOINT")]
    public_endpoint: Option<String>,
    /// The built frontend (`crates/cheaptable-portal/web/dist`).
    #[arg(long, env = "CT_PORTAL_WEB_DIR")]
    web_dir: Option<PathBuf>,
    /// Mark cookies `Secure` (serve behind HTTPS).
    #[arg(long, env = "CT_PORTAL_SECURE_COOKIES")]
    secure_cookies: bool,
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
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    anyhow::ensure!(
        args.ops_token.len() >= 8,
        "--ops-token (CT_PORTAL_OPS_TOKEN) must be at least 8 characters"
    );
    let web_dir = match &args.web_dir {
        Some(d) if d.join("cheaptable/index.html").is_file() => Some(d.clone()),
        Some(d) => {
            tracing::warn!(dir = %d.display(), "no built frontend there (run `make web`); serving the API only");
            None
        }
        None => None,
    };
    let meta = MetaStore::connect(&args.etcd_endpoints, &args.etcd_prefix)
        .await
        .context("etcd")?;
    let tls = args.tls.load().context("internal TLS")?;
    let control = Control::new(args.control.clone(), tls);
    let cfg = PortalConfig {
        etcd_endpoints: args.etcd_endpoints.clone(),
        ops_token: args.ops_token.clone(),
        edge: args.edge_url.clone().map(|url| EdgeConfig {
            url,
            base_domain: args.base_domain.clone(),
            public_endpoint: args.public_endpoint.clone(),
        }),
        web_dir,
        secure_cookies: args.secure_cookies,
    };
    let app = router(Portal::new(cfg, meta, control));
    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let local = listener.local_addr()?;
    tracing::info!(
        control = %args.control,
        edge = ?args.edge_url,
        "portals at http://{local}/cheaptable/ and http://{local}/ops/"
    );
    println!("listening on {local}");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}
