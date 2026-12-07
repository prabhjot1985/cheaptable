//! `cheaptable-ctl` — operator CLI for `cheaptable-control` (spec §5.2.A, §5.2.D).
//!
//! ```text
//! cheaptable-ctl create-table --tenant dev --table orders --mode ha --shards 6
//! cheaptable-ctl shard-map --tenant dev --table orders
//! cheaptable-ctl drain-node node-1 --timeout 60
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

#[derive(Debug, Subcommand)]
enum Cmd {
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

async fn channel(endpoint: &str) -> anyhow::Result<Channel> {
    Channel::from_shared(endpoint.to_owned())?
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
    let ep = cli.control.as_str();
    match cli.cmd {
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
