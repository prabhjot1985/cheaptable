//! `cheaptable-ctl` — operator CLI for `cheaptable-control` (spec §5.2.A, §5.2.D).
//!
//! ```text
//! cheaptable-ctl create-table --tenant dev --table orders --mode ha --shards 6
//! cheaptable-ctl shard-map --tenant dev --table orders
//! cheaptable-ctl drain-node node-1 --timeout 60
//! cheaptable-ctl create-tenant acme --max-wcu 500 --max-rcu 2000
//! cheaptable-ctl create-api-key acme --role read-write
//! ```
//!
//! Write calls that reach a follower are retried once against the leader it
//! names (`x-ct-leader-endpoint`).

use std::collections::HashMap;

use anyhow::Context;
use cheaptable_proto::v1 as pb;
use clap::{Parser, Subcommand, ValueEnum};
use pb::admin_client::AdminClient;
use pb::cluster_admin_client::ClusterAdminClient;
use pb::tenant_admin_client::TenantAdminClient;
use tonic::transport::Channel;

#[derive(Debug, Parser)]
#[command(version, about = "CheapTable operator CLI")]
struct Cli {
    /// Any controller; writes follow the leader.
    #[arg(
        long,
        env = "CT_CONTROL_ENDPOINT",
        default_value = "http://127.0.0.1:7300"
    )]
    control: String,
    #[command(flatten)]
    tls: cheaptable_net::TlsArgs,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Ha,
    NonHa,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Sync {
    Fsync,
    Buffered,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Role {
    ReadOnly,
    ReadWrite,
    TenantAdmin,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Tier {
    Shared,
    Dedicated,
}

/// Tenant limits; unset = unlimited. Rates are per second for the whole fleet.
#[derive(Debug, Clone, clap::Args)]
struct QuotaArgs {
    #[arg(long)]
    max_tables: Option<u32>,
    #[arg(long)]
    max_shards: Option<u32>,
    /// Write requests per second.
    #[arg(long)]
    max_wcu: Option<u32>,
    /// Read requests per second.
    #[arg(long)]
    max_rcu: Option<u32>,
    #[arg(long)]
    max_bytes_per_sec: Option<u64>,
    #[arg(long)]
    max_concurrent_inflight: Option<u32>,
    /// Unflushed bytes per node for the tenant; past it the node flushes early.
    #[arg(long)]
    max_memtable_bytes: Option<u64>,
    /// A block cache of this size of the tenant's own on each node.
    #[arg(long)]
    max_cache_bytes: Option<u64>,
}

impl QuotaArgs {
    fn pb(&self) -> pb::TenantQuotas {
        pb::TenantQuotas {
            max_tables: self.max_tables,
            max_shards: self.max_shards,
            max_wcu: self.max_wcu,
            max_rcu: self.max_rcu,
            max_bytes_per_sec: self.max_bytes_per_sec,
            max_concurrent_inflight: self.max_concurrent_inflight,
            max_memtable_bytes: self.max_memtable_bytes,
            max_cache_bytes: self.max_cache_bytes,
        }
    }

    fn any(&self) -> bool {
        self.max_tables.is_some()
            || self.max_shards.is_some()
            || self.max_wcu.is_some()
            || self.max_rcu.is_some()
            || self.max_bytes_per_sec.is_some()
            || self.max_concurrent_inflight.is_some()
            || self.max_memtable_bytes.is_some()
            || self.max_cache_bytes.is_some()
    }
}

/// Bearer tokens from the tenant's identity provider.
#[derive(Debug, Clone, clap::Args)]
struct JwtArgs {
    #[arg(long, requires = "jwt_jwks_url")]
    jwt_issuer: Option<String>,
    #[arg(long, requires = "jwt_issuer")]
    jwt_jwks_url: Option<String>,
    #[arg(long = "jwt-audience")]
    jwt_audiences: Vec<String>,
    /// The claim naming the token's role (readonly, readwrite, admin).
    #[arg(long, default_value = "ct_role")]
    jwt_role_claim: String,
}

impl JwtArgs {
    fn pb(&self) -> Option<pb::JwtConfig> {
        Some(pb::JwtConfig {
            issuer: self.jwt_issuer.clone()?,
            jwks_url: self.jwt_jwks_url.clone()?,
            audiences: self.jwt_audiences.clone(),
            role_claim: self.jwt_role_claim.clone(),
        })
    }
}

#[derive(Debug, Subcommand)]
enum Cmd {
    CreateTenant {
        tenant_id: String,
        #[arg(long, value_enum, default_value = "shared")]
        tier: Tier,
        #[command(flatten)]
        quotas: QuotaArgs,
        #[arg(long, default_value = "")]
        kms_key_arn: String,
        #[command(flatten)]
        jwt: JwtArgs,
    },
    GetTenant {
        tenant_id: String,
    },
    ListTenants,
    /// Changes what is given; `--max-*` replace all quotas.
    UpdateTenant {
        tenant_id: String,
        #[arg(long, value_enum)]
        tier: Option<Tier>,
        #[arg(long, conflicts_with = "resume")]
        suspend: bool,
        #[arg(long)]
        resume: bool,
        #[command(flatten)]
        quotas: QuotaArgs,
        #[command(flatten)]
        jwt: JwtArgs,
        #[arg(long)]
        clear_jwt: bool,
    },
    DeleteTenant {
        tenant_id: String,
    },
    /// Prints the key once; only its hash is kept.
    CreateApiKey {
        tenant_id: String,
        #[arg(long, value_enum)]
        role: Role,
        #[arg(long, default_value = "")]
        description: String,
        /// Epoch milliseconds; never when unset.
        #[arg(long)]
        expires_at_ms: Option<i64>,
    },
    RevokeApiKey {
        tenant_id: String,
        key_id: String,
    },
    ListApiKeys {
        tenant_id: String,
    },
    /// Tables, shards and bytes stored in S3, against the quotas.
    TenantUsage {
        tenant_id: String,
    },
    CreateTable {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        table: String,
        #[arg(long, value_enum, default_value = "ha")]
        mode: Mode,
        /// Non-HA only.
        #[arg(long, value_enum)]
        wal_sync: Option<Sync>,
        /// 0 = default (3 HA, 1 Non-HA).
        #[arg(long, default_value_t = 0)]
        shards: u32,
        #[arg(long, default_value_t = 0)]
        default_ttl_sec: u64,
        #[arg(long)]
        if_not_exists: bool,
        /// `key=value`, repeatable.
        #[arg(long = "tag")]
        tags: Vec<String>,
    },
    GetTable {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        table: String,
    },
    ListTables {
        #[arg(long)]
        tenant: String,
        #[arg(long, default_value = "")]
        prefix: String,
    },
    UpdateTable {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        table: String,
        #[arg(long)]
        default_ttl_sec: Option<u64>,
        #[arg(long)]
        idle_park_after_sec: Option<u64>,
    },
    DeleteTable {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        table: String,
        #[arg(long)]
        if_exists: bool,
    },
    ListNodes {
        #[arg(long, default_value = "")]
        az: String,
    },
    /// Moves every shard off a node. Graceful unless `--force`: a primary moves
    /// only once the node confirmed it flushed to S3 and stopped serving it.
    DrainNode {
        node_id: String,
        #[arg(long, default_value_t = 60)]
        timeout: u32,
        /// Move shards even if the node cannot confirm (e.g. it is down):
        /// writes it has not flushed to S3 are lost.
        #[arg(long)]
        force: bool,
    },
    UndrainNode {
        node_id: String,
    },
    /// Fails an HA shard over now (no acknowledged write is lost): the
    /// longest log becomes primary, `--to` if its log is as long.
    ForceFailover {
        table_id: String,
        shard_id: u32,
        /// A backup of the shard (default: the first one up).
        #[arg(long, default_value = "")]
        to: String,
        #[arg(long, default_value_t = 30)]
        timeout: u32,
    },
    ShardMap {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        table: String,
    },
}

fn tenant(id: &str) -> Option<pb::TenantContext> {
    Some(pb::TenantContext {
        tenant_id: id.into(),
        ..Default::default()
    })
}

/// Mutual TLS to the controllers, from `--tls-*`.
static TLS: std::sync::OnceLock<Option<std::sync::Arc<cheaptable_net::InternalTls>>> =
    std::sync::OnceLock::new();

async fn channel(endpoint: &str) -> anyhow::Result<Channel> {
    let tls = TLS.get().and_then(Option::as_deref);
    cheaptable_net::endpoint(endpoint, tls)?
        .connect()
        .await
        .with_context(|| format!("connecting to {endpoint}"))
}

/// The leader a follower pointed at, if this status is a `NotLeader` redirect.
fn leader_of(s: &tonic::Status) -> Option<String> {
    (s.metadata().get("x-ct-code")?.to_str().ok()? == "NotLeader")
        .then(|| {
            s.metadata()
                .get("x-ct-leader-endpoint")?
                .to_str()
                .ok()
                .map(String::from)
        })
        .flatten()
}

/// Runs `call` against `endpoint`, then once more against the leader if redirected.
macro_rules! leader_call {
    ($endpoint:expr, $client:ident, |$c:ident| $call:expr) => {{
        let mut $c = $client::new(channel($endpoint).await?);
        match $call.await {
            Err(s) if leader_of(&s).is_some() => {
                let leader = leader_of(&s).unwrap();
                eprintln!("(redirected to leader {leader})");
                let mut $c = $client::new(channel(&leader).await?);
                $call.await
            }
            r => r,
        }
    }};
}

fn status_err(s: tonic::Status) -> anyhow::Error {
    let code = s
        .metadata()
        .get("x-ct-code")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    anyhow::anyhow!("{:?} {code}: {}", s.code(), s.message())
}

fn print_tenant(t: &pb::Tenant) {
    let q = t.quotas.unwrap_or_default();
    let lim = |name: &str, v: Option<u64>| v.map(|v| format!(" {name}={v}")).unwrap_or_default();
    println!(
        "{}  {:?}  {:?}  host={}{}{}{}{}{}{}{}{}{}",
        t.tenant_id,
        t.tier(),
        t.status(),
        if t.endpoint_host.is_empty() {
            "-"
        } else {
            &t.endpoint_host
        },
        lim("max_tables", q.max_tables.map(u64::from)),
        lim("max_shards", q.max_shards.map(u64::from)),
        lim("max_wcu", q.max_wcu.map(u64::from)),
        lim("max_rcu", q.max_rcu.map(u64::from)),
        lim("max_bytes_per_sec", q.max_bytes_per_sec),
        lim(
            "max_concurrent_inflight",
            q.max_concurrent_inflight.map(u64::from)
        ),
        lim("max_memtable_bytes", q.max_memtable_bytes),
        lim("max_cache_bytes", q.max_cache_bytes),
        t.jwt
            .as_ref()
            .map(|j| format!(" jwt_issuer={}", j.issuer))
            .unwrap_or_default(),
    );
}

fn tier_pb(t: Tier) -> pb::TenantTier {
    match t {
        Tier::Shared => pb::TenantTier::Shared,
        Tier::Dedicated => pb::TenantTier::Dedicated,
    }
}

fn print_table(t: &pb::TableMetadata) {
    println!(
        "{}/{}  id={}  {:?}  {:?}  shards={}  ttl={}s  prefix={}{}",
        t.tenant_id,
        t.table_name,
        t.table_id,
        t.durability_mode(),
        t.status(),
        t.shard_count,
        t.default_ttl_sec,
        t.s3_prefix,
        if t.error.is_empty() {
            String::new()
        } else {
            format!("  error={}", t.error)
        }
    );
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    TLS.set(cli.tls.load().context("internal TLS")?)
        .expect("set once");
    let ep = cli.control.as_str();
    match cli.cmd {
        Cmd::CreateTenant {
            tenant_id,
            tier,
            quotas,
            kms_key_arn,
            jwt,
        } => {
            let req = pb::CreateTenantRequest {
                tenant_id,
                tier: tier_pb(tier) as i32,
                quotas: Some(quotas.pb()),
                kms_key_arn,
                jwt: jwt.pb(),
            };
            let r = leader_call!(ep, TenantAdminClient, |c| c.create_tenant(req.clone()));
            print_tenant(&r.map_err(status_err)?.into_inner());
        }
        Cmd::GetTenant { tenant_id } => {
            let r = TenantAdminClient::new(channel(ep).await?)
                .get_tenant(pb::GetTenantRequest { tenant_id })
                .await
                .map_err(status_err)?;
            print_tenant(&r.into_inner());
        }
        Cmd::ListTenants => {
            let mut c = TenantAdminClient::new(channel(ep).await?);
            let mut cursor = String::new();
            loop {
                let r = c
                    .list_tenants(pb::ListTenantsRequest { cursor, limit: 100 })
                    .await
                    .map_err(status_err)?
                    .into_inner();
                r.tenants.iter().for_each(print_tenant);
                if r.next_cursor.is_empty() {
                    break;
                }
                cursor = r.next_cursor;
            }
        }
        Cmd::UpdateTenant {
            tenant_id,
            tier,
            suspend,
            resume,
            quotas,
            jwt,
            clear_jwt,
        } => {
            let req = pb::UpdateTenantRequest {
                tenant_id,
                tier: tier.map(|t| tier_pb(t) as i32),
                status: if suspend {
                    Some(pb::TenantStatus::Suspended as i32)
                } else if resume {
                    Some(pb::TenantStatus::Active as i32)
                } else {
                    None
                },
                quotas: quotas.any().then(|| quotas.pb()),
                kms_key_arn: None,
                jwt: jwt.pb(),
                clear_jwt,
            };
            let r = leader_call!(ep, TenantAdminClient, |c| c.update_tenant(req.clone()));
            print_tenant(&r.map_err(status_err)?.into_inner());
        }
        Cmd::DeleteTenant { tenant_id } => {
            let req = pb::DeleteTenantRequest { tenant_id };
            leader_call!(ep, TenantAdminClient, |c| c.delete_tenant(req.clone()))
                .map_err(status_err)?;
            println!("deleted");
        }
        Cmd::CreateApiKey {
            tenant_id,
            role,
            description,
            expires_at_ms,
        } => {
            let req = pb::CreateApiKeyRequest {
                tenant_id,
                role: match role {
                    Role::ReadOnly => pb::ApiKeyRole::ReadOnly,
                    Role::ReadWrite => pb::ApiKeyRole::ReadWrite,
                    Role::TenantAdmin => pb::ApiKeyRole::TenantAdmin,
                } as i32,
                description,
                expires_at_ms: expires_at_ms.unwrap_or(0),
            };
            let r = leader_call!(ep, TenantAdminClient, |c| c.create_api_key(req.clone()))
                .map_err(status_err)?
                .into_inner();
            let k = r.key.unwrap_or_default();
            eprintln!(
                "key {} ({:?}); shown once, send it as x-api-key:",
                k.key_id,
                k.role()
            );
            println!("{}", r.api_key);
        }
        Cmd::RevokeApiKey { tenant_id, key_id } => {
            let req = pb::RevokeApiKeyRequest { tenant_id, key_id };
            leader_call!(ep, TenantAdminClient, |c| c.revoke_api_key(req.clone()))
                .map_err(status_err)?;
            println!("revoked");
        }
        Cmd::ListApiKeys { tenant_id } => {
            let r = TenantAdminClient::new(channel(ep).await?)
                .list_api_keys(pb::ListApiKeysRequest { tenant_id })
                .await
                .map_err(status_err)?
                .into_inner();
            for k in r.keys {
                println!(
                    "{}  {:?}  created_at_ms={}  expires_at_ms={}  {}",
                    k.key_id,
                    k.role(),
                    k.created_at_ms,
                    k.expires_at_ms,
                    k.description
                );
            }
        }
        Cmd::TenantUsage { tenant_id } => {
            let u = TenantAdminClient::new(channel(ep).await?)
                .get_tenant_usage(pb::GetTenantUsageRequest { tenant_id })
                .await
                .map_err(status_err)?
                .into_inner();
            let q = u.quotas.unwrap_or_default();
            let limit = |v: Option<u32>| v.map_or("-".to_owned(), |v| v.to_string());
            let bytes = |v: Option<u64>| v.map_or("?".to_owned(), |v| v.to_string());
            println!(
                "{}  tables={}/{}  shards={}/{}  stored_bytes={}  api_keys={}",
                u.tenant_id,
                u.tables,
                limit(q.max_tables),
                u.shards,
                limit(q.max_shards),
                bytes(u.stored_bytes),
                u.api_keys
            );
            for t in u.table_usage {
                println!(
                    "  {:<24} {:<10} shards={:<3} stored_bytes={} l0_ssts={}",
                    t.table_name,
                    t.status,
                    t.shard_count,
                    bytes(t.stored_bytes),
                    t.l0_ssts
                );
            }
        }
        Cmd::CreateTable {
            tenant: t,
            table,
            mode,
            wal_sync,
            shards,
            default_ttl_sec,
            if_not_exists,
            tags,
        } => {
            let tags: HashMap<String, String> = tags
                .iter()
                .map(|kv| {
                    kv.split_once('=')
                        .map(|(k, v)| (k.to_owned(), v.to_owned()))
                        .with_context(|| format!("tag {kv:?} is not key=value"))
                })
                .collect::<anyhow::Result<_>>()?;
            let req = pb::CreateTableRequest {
                tenant: tenant(&t),
                table_name: table,
                durability_mode: match mode {
                    Mode::Ha => pb::DurabilityMode::HaMultiAz,
                    Mode::NonHa => pb::DurabilityMode::NonHaSingleNode,
                } as i32,
                non_ha_wal_sync: match wal_sync {
                    None => pb::NonHaWalSync::Unspecified,
                    Some(Sync::Fsync) => pb::NonHaWalSync::Fsync,
                    Some(Sync::Buffered) => pb::NonHaWalSync::Buffered,
                } as i32,
                shard_count: shards,
                default_ttl_seconds: default_ttl_sec,
                if_not_exists,
                tags,
                ..Default::default()
            };
            let r = leader_call!(ep, AdminClient, |c| c.create_table(req.clone()));
            print_table(&r.map_err(status_err)?.into_inner());
        }
        Cmd::GetTable { tenant: t, table } => {
            let r = AdminClient::new(channel(ep).await?)
                .get_table(pb::GetTableRequest {
                    tenant: tenant(&t),
                    table_name: table,
                })
                .await
                .map_err(status_err)?;
            print_table(&r.into_inner());
        }
        Cmd::ListTables { tenant: t, prefix } => {
            let mut c = AdminClient::new(channel(ep).await?);
            let mut cursor = String::new();
            loop {
                let r = c
                    .list_tables(pb::ListTablesRequest {
                        tenant: tenant(&t),
                        prefix: prefix.clone(),
                        cursor,
                        limit: 100,
                    })
                    .await
                    .map_err(status_err)?
                    .into_inner();
                r.tables.iter().for_each(print_table);
                if r.next_cursor.is_empty() {
                    break;
                }
                cursor = r.next_cursor;
            }
        }
        Cmd::UpdateTable {
            tenant: t,
            table,
            default_ttl_sec,
            idle_park_after_sec,
        } => {
            let req = pb::UpdateTableRequest {
                tenant: tenant(&t),
                table_name: table,
                default_ttl_sec,
                idle_park_after_seconds: idle_park_after_sec,
                ..Default::default()
            };
            let r = leader_call!(ep, AdminClient, |c| c.update_table(req.clone()));
            print_table(&r.map_err(status_err)?.into_inner());
        }
        Cmd::DeleteTable {
            tenant: t,
            table,
            if_exists,
        } => {
            let req = pb::DeleteTableRequest {
                tenant: tenant(&t),
                table_name: table,
                if_exists,
            };
            leader_call!(ep, AdminClient, |c| c.delete_table(req.clone())).map_err(status_err)?;
            println!("deleting");
        }
        Cmd::ListNodes { az } => {
            let r = ClusterAdminClient::new(channel(ep).await?)
                .list_nodes(pb::ListNodesRequest {
                    az_filter: az,
                    state_filter: 0,
                })
                .await
                .map_err(status_err)?
                .into_inner();
            println!(
                "{:<16} {:<12} {:<10} {:<22} {:>9} {:>7} {:>6}",
                "NODE", "AZ", "STATE", "ADDR", "PRIMARIES", "BACKUPS", "TOTAL"
            );
            for n in r.nodes {
                println!(
                    "{:<16} {:<12} {:<10} {:<22} {:>9} {:>7} {:>6}",
                    n.node_id,
                    n.az,
                    format!("{:?}", n.state()),
                    n.grpc_addr,
                    n.primaries,
                    n.backups,
                    n.total_shards
                );
            }
        }
        Cmd::DrainNode {
            node_id,
            timeout,
            force,
        } => {
            let req = pb::DrainNodeRequest {
                node_id,
                timeout_sec: timeout,
                force,
            };
            let r = leader_call!(ep, ClusterAdminClient, |c| c.drain_node(req.clone()))
                .map_err(status_err)?
                .into_inner();
            println!(
                "moved={} remaining={} complete={}",
                r.moved_shards, r.remaining_shards, r.complete
            );
            for e in r.errors {
                println!("  {e}");
            }
        }
        Cmd::UndrainNode { node_id } => {
            let req = pb::UndrainNodeRequest { node_id };
            leader_call!(ep, ClusterAdminClient, |c| c.undrain_node(req.clone()))
                .map_err(status_err)?;
            println!("undrained");
        }
        Cmd::ForceFailover {
            table_id,
            shard_id,
            to,
            timeout,
        } => {
            let req = pb::ForceFailoverRequest {
                table_id,
                shard_id,
                target_node_id: to,
                timeout_sec: timeout,
            };
            let r = leader_call!(ep, ClusterAdminClient, |c| c.force_failover(req.clone()))
                .map_err(status_err)?
                .into_inner();
            println!(
                "epoch={} primary={} complete={}",
                r.epoch, r.primary_node_id, r.complete
            );
        }
        Cmd::ShardMap { tenant: t, table } => {
            let r = ClusterAdminClient::new(channel(ep).await?)
                .get_shard_map(pb::GetShardMapRequest {
                    tenant: tenant(&t),
                    table_name: table,
                })
                .await
                .map_err(status_err)?
                .into_inner();
            if let Some(t) = &r.table {
                print_table(t);
            }
            for s in r.shards {
                println!(
                    "  shard {:>3}  epoch {:>3}  {:<8} primary={} ({})  replicas=[{}]{}",
                    s.shard_id,
                    s.epoch,
                    s.state,
                    s.primary_node_id,
                    s.primary_grpc_addr,
                    s.replicas.join(", "),
                    if s.handoff_from.is_empty() {
                        String::new()
                    } else {
                        format!("  handoff_from={}", s.handoff_from)
                    }
                );
            }
        }
    }
    Ok(())
}
