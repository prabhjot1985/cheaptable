//! `cheaptable-control` — leader-elected controller (spec §5). See the library docs.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use cheaptable_control::apg::{ApgConfig, UpstreamMaterial, UpstreamTls};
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
    #[command(flatten)]
    tls: cheaptable_net::TlsArgs,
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
    /// Publish the proxy configuration for valkv-apg (etcd mode) under this
    /// prefix: the proxies' APG_ETCD_PREFIX. Off when unset.
    #[arg(long, env = "CT_APG_PREFIX")]
    apg_prefix: Option<String>,
    /// Tenant `T` is served at `T.<this>`.
    #[arg(long, env = "CT_APG_BASE_DOMAIN")]
    apg_base_domain: Option<String>,
    /// Tenant host certificates at the proxy: `acme` (one wildcard by DNS-01),
    /// `http01` (one per tenant by HTTP-01) or `none` (TLS ends in front).
    #[arg(long, env = "CT_APG_BASE_DOMAIN_TLS", default_value = "acme",
          value_parser = ["acme", "http01", "none"])]
    apg_base_domain_tls: String,
    /// Proxies sharing the traffic: tenant rate quotas are divided by it.
    #[arg(long, env = "CT_APG_PROXY_COUNT", default_value_t = 1)]
    apg_proxy_count: u32,
    /// How long a proxy waits for a moved shard map on a stale answer.
    #[arg(long, env = "CT_APG_FAILOVER_WAIT_MS", default_value_t = 1000)]
    apg_failover_wait_ms: u64,
    /// The proxy reaches nodes and controllers over TLS (https).
    #[arg(long, env = "CT_APG_UPSTREAM_TLS")]
    apg_upstream_tls: bool,
    /// apg `ca_certificate` resource id that signs node certificates.
    #[arg(long, env = "CT_APG_UPSTREAM_CA")]
    apg_upstream_ca: Option<String>,
    /// apg `certificate` resource id the proxy presents to nodes (mTLS).
    #[arg(long, env = "CT_APG_CLIENT_CERT")]
    apg_client_cert: Option<String>,
    /// The cluster's bucket: read for GetTenantUsage (shard manifests).
    #[arg(long, env = "CT_S3_BUCKET")]
    s3_bucket: Option<String>,
    #[arg(long, env = "CT_S3_REGION")]
    s3_region: Option<String>,
    #[arg(long, env = "CT_S3_ENDPOINT")]
    s3_endpoint: Option<String>,
    /// Local directory instead of S3 (dev/tests only).
    #[arg(long, env = "CT_OBJECT_STORE_DIR", conflicts_with = "s3_bucket")]
    object_store_dir: Option<std::path::PathBuf>,
    /// The proxy's client certificate toward nodes (PEM, signed by the
    /// internal CA). With --apg-client-key-file and APG_SECRET_KEY the
    /// controller publishes it (the key sealed) and the internal CA, and the
    /// proxy reaches nodes and controllers over mutual TLS.
    #[arg(
        long,
        env = "CT_APG_CLIENT_CERT_FILE",
        requires = "apg_client_key_file"
    )]
    apg_client_cert_file: Option<std::path::PathBuf>,
    #[arg(
        long,
        env = "CT_APG_CLIENT_KEY_FILE",
        requires = "apg_client_cert_file"
    )]
    apg_client_key_file: Option<std::path::PathBuf>,
    /// The proxies' APG_SECRET_KEY (32 bytes, base64), to seal the key with.
    #[arg(long, env = "APG_SECRET_KEY", hide_env_values = true)]
    apg_secret_key: Option<String>,
    /// Opt-in: reopen a Non-HA shard from S3 on another node once its
    /// owner's node has been down this long (0: off). Writes it had not
    /// flushed to S3 are lost.
    #[arg(long, env = "CT_NON_HA_FAILOVER_SEC", default_value_t = 0)]
    non_ha_failover_sec: u64,
    #[command(flatten)]
    obs: cheaptable_obs::ObsArgs,
}

/// The proxy's upstream mTLS material, when configured.
fn upstream_material(args: &Args) -> anyhow::Result<Option<UpstreamMaterial>> {
    let (Some(cert), Some(key)) = (&args.apg_client_cert_file, &args.apg_client_key_file) else {
        return Ok(None);
    };
    let ca = args
        .tls
        .tls_ca
        .as_ref()
        .context("--apg-client-cert-file needs the internal CA (--tls-ca)")?;
    let secret = args
        .apg_secret_key
        .as_deref()
        .context("--apg-client-cert-file needs APG_SECRET_KEY to seal the key")?;
    Ok(Some(UpstreamMaterial {
        ca_pem: std::fs::read_to_string(ca).context("reading --tls-ca")?,
        cert_pem: std::fs::read_to_string(cert).context("reading --apg-client-cert-file")?,
        key_pem: std::fs::read_to_string(key).context("reading --apg-client-key-file")?,
        secret_key: UpstreamMaterial::parse_secret_key(secret).map_err(anyhow::Error::msg)?,
    }))
}

fn object_store(
    args: &Args,
) -> anyhow::Result<Option<std::sync::Arc<dyn slatedb::object_store::ObjectStore>>> {
    if let Some(dir) = &args.object_store_dir {
        std::fs::create_dir_all(dir)?;
        return Ok(Some(std::sync::Arc::new(
            slatedb::object_store::local::LocalFileSystem::new_with_prefix(dir)?,
        )));
    }
    let Some(bucket) = args.s3_bucket.clone() else {
        return Ok(None);
    };
    Ok(Some(cheaptable_storage::s3_object_store(
        &cheaptable_storage::S3Config {
            bucket,
            region: args.s3_region.clone(),
            endpoint: args.s3_endpoint.clone(),
            allow_http: args
                .s3_endpoint
                .as_deref()
                .is_some_and(|e| e.starts_with("http://")),
        },
    )?))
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
    let obs = cheaptable_obs::init("cheaptable-control", &args.obs)?;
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
    let tls = args.tls.load().context("internal TLS")?;
    let mut cfg = ControllerConfig::new(
        &args.controller_id,
        cheaptable_net::url(&advertise, tls.as_deref()),
    );
    cfg.tls = tls;
    cfg.non_ha_failover_after =
        (args.non_ha_failover_sec > 0).then(|| Duration::from_secs(args.non_ha_failover_sec));
    cfg.object_store = object_store(&args)?;
    cfg.create_timeout = Duration::from_millis(args.create_timeout_ms);
    cfg.election_ttl = Duration::from_secs(args.election_ttl_sec);
    cfg.default_quotas.max_tables = args.default_max_tables;
    cfg.default_quotas.max_shards = args.default_max_shards;
    let base = args.apg_base_domain.as_ref().filter(|b| !b.is_empty());
    if args.apg_prefix.is_some() && base.is_none() {
        tracing::warn!(
            "CT_APG_PREFIX is set but CT_APG_BASE_DOMAIN is not: not publishing the proxy configuration"
        );
    }
    if let (Some(prefix), Some(base)) = (&args.apg_prefix, base) {
        let mut a = ApgConfig::new(prefix, base);
        a.base_domain_tls = args.apg_base_domain_tls.clone();
        a.proxy_count = args.apg_proxy_count.max(1);
        a.failover_wait_ms = args.apg_failover_wait_ms;
        let material = upstream_material(&args)?;
        a.upstream = UpstreamTls {
            enabled: args.apg_upstream_tls || material.is_some(),
            ca_certificate: args.apg_upstream_ca.clone(),
            client_certificate: args.apg_client_cert.clone(),
            server_name: cfg.tls.as_ref().map(|t| t.server_name().to_owned()),
            material,
        };
        cfg.apg = Some(a);
    }

    let handle = ControllerHandle::spawn(Controller::new(meta, cfg));
    // Tests and scripts wait for this line (it carries the real port for `:0`).
    println!("listening on {local}");
    serve(listener, handle.controller.clone(), shutdown_signal()).await?;
    tracing::info!("shutting down: resigning leadership");
    handle.shutdown().await;
    obs.shutdown();
    Ok(())
}
