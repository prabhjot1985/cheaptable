//! The cluster as etcd describes it: nodes, drains, shard assignments and what
//! nodes report hosting, condensed into the views both portals show.

use std::collections::{BTreeMap, HashMap};

use cheaptable_meta::{
    DrainRecord, DurabilityMode, LeaderRecord, MetaStore, NodeRecord, NodeState, ReportState, Role,
    ShardRecord, ShardReport, ShardState, TableRecord,
};
use serde_json::{Value, json};

use crate::ApiResult;

pub struct Cluster {
    /// Live nodes (their keys are leased).
    pub nodes: BTreeMap<String, NodeRecord>,
    pub drains: BTreeMap<String, DrainRecord>,
    pub shards: Vec<ShardRecord>,
    /// By (node, table id, shard id).
    pub reports: HashMap<(String, String, u32), ShardReport>,
}

/// Which shards to load.
pub enum Scope<'a> {
    All,
    Tables(&'a [String]),
}

impl Cluster {
    pub async fn load(meta: &MetaStore, scope: Scope<'_>) -> ApiResult<Self> {
        let k = meta.keys();
        let (a, b, c) = (k.nodes(), k.drains(), k.reports());
        let (nodes, drains, reports) = tokio::try_join!(
            meta.list::<NodeRecord>(&a),
            meta.list::<DrainRecord>(&b),
            meta.list::<ShardReport>(&c),
        )?;
        let shards = match scope {
            Scope::All => meta.list::<ShardRecord>(&k.shards()).await?,
            Scope::Tables(ids) => {
                let mut out = Vec::new();
                for id in ids {
                    out.extend(meta.list::<ShardRecord>(&k.table_shards(id)).await?);
                }
                out
            }
        };
        Ok(Self {
            nodes: nodes
                .into_iter()
                .map(|v| (v.value.node_id.clone(), v.value))
                .collect(),
            drains: drains
                .into_iter()
                .map(|v| (v.value.node_id.clone(), v.value))
                .collect(),
            shards: shards.into_iter().map(|v| v.value).collect(),
            reports: reports
                .into_iter()
                .map(|v| {
                    let r = v.value;
                    ((r.node_id.clone(), r.table_id.clone(), r.shard_id), r)
                })
                .collect(),
        })
    }

    pub fn alive(&self, node: &str) -> bool {
        self.nodes.contains_key(node)
    }

    fn report(&self, node: &str, s: &ShardRecord) -> Option<&ShardReport> {
        self.reports
            .get(&(node.to_owned(), s.table_id.clone(), s.shard_id))
    }

    /// The member serves its part of the shard.
    fn member_ok(&self, node: &str, s: &ShardRecord) -> bool {
        self.alive(node)
            && self
                .report(node, s)
                .is_some_and(|r| r.state == ReportState::Ready)
    }

    /// `healthy`, `degraded` (a backup is missing), `unavailable` (no primary),
    /// or the transition the shard is in.
    pub fn shard_health(&self, s: &ShardRecord) -> &'static str {
        match s.state {
            ShardState::Creating => "creating",
            ShardState::Moving => "moving",
            ShardState::Fencing => "failover",
            ShardState::Deleting => "deleting",
            ShardState::Active => {
                if !self.member_ok(&s.primary_node_id, s) {
                    "unavailable"
                } else if s.replicas.iter().all(|r| self.member_ok(r, s)) {
                    "healthy"
                } else {
                    "degraded"
                }
            }
        }
    }

    fn node_state(&self, node: &str) -> &'static str {
        match self.nodes.get(node) {
            None => "DOWN",
            Some(n) if n.state == NodeState::Stopping => "STOPPING",
            Some(_) if self.drains.contains_key(node) => "DRAINING",
            Some(_) => "READY",
        }
    }

    fn member(&self, node: &str, role: &str, s: &ShardRecord, redact: bool) -> Value {
        let n = self.nodes.get(node);
        let report = self.report(node, s).map(|r| {
            json!({
                "state": r.state,
                "role": r.role,
                "epoch": r.epoch,
                "applied_lsn": r.applied_lsn,
                "error": if redact { r.error.as_ref().map(|_| "the replica reported an error".to_owned()) } else { r.error.clone() },
                "updated_at_ms": r.updated_at_ms,
            })
        });
        let mut v = json!({
            "role": role,
            "az": n.map(|n| n.az.as_str()),
            "node_state": self.node_state(node),
            "ok": self.member_ok(node, s),
            "report": report,
        });
        if !redact {
            v["node_id"] = json!(node);
        }
        v
    }

    /// One shard: assignment, health and each member. `redact` hides node ids
    /// and error details (the customer view).
    pub fn shard_view(&self, s: &ShardRecord, redact: bool) -> Value {
        let primary_role = match s.ha_mode {
            DurabilityMode::HaMultiAz => "primary",
            DurabilityMode::NonHaSingleNode => "owner",
        };
        let mut members = vec![self.member(&s.primary_node_id, primary_role, s, redact)];
        members.extend(
            s.replicas
                .iter()
                .map(|r| self.member(r, "backup", s, redact)),
        );
        let mut v = json!({
            "shard_id": s.shard_id,
            "state": s.state,
            "health": self.shard_health(s),
            "epoch": s.epoch,
            "hash_start": format!("{:016x}", s.hash_start),
            "hash_end": format!("{:016x}", s.hash_end),
            "ha_mode": s.ha_mode,
            "flushed_lsn": s.flushed_lsn,
            "members": members,
        });
        if !redact {
            v["tenant_id"] = json!(s.tenant_id);
            v["table_name"] = json!(s.table_name);
            v["table_id"] = json!(s.table_id);
            v["handoff_from"] = json!(s.handoff_from);
        }
        v
    }

    /// Shards of `table`, by shard id.
    pub fn table_shards<'a>(&'a self, table: &TableRecord) -> Vec<&'a ShardRecord> {
        let mut v: Vec<_> = self
            .shards
            .iter()
            .filter(|s| s.table_id == table.table_id)
            .collect();
        v.sort_by_key(|s| s.shard_id);
        v
    }

    /// `{ "healthy": n, "degraded": n, ... }` over `shards`.
    pub fn health_counts<'a>(&self, shards: impl IntoIterator<Item = &'a ShardRecord>) -> Value {
        let mut m: BTreeMap<&str, u32> = BTreeMap::new();
        for s in shards {
            *m.entry(self.shard_health(s)).or_default() += 1;
        }
        json!(m)
    }

    /// The worst health of `shards`: what a table's badge shows.
    pub fn rollup<'a>(&self, shards: impl IntoIterator<Item = &'a ShardRecord>) -> &'static str {
        const ORDER: [&str; 6] = [
            "unavailable",
            "failover",
            "degraded",
            "moving",
            "creating",
            "deleting",
        ];
        let hs: Vec<&str> = shards.into_iter().map(|s| self.shard_health(s)).collect();
        if hs.is_empty() {
            return "empty";
        }
        ORDER
            .iter()
            .find(|o| hs.contains(o))
            .copied()
            .unwrap_or("healthy")
    }

    /// Every node: the live ones and those shards still name (down).
    pub fn nodes_view(&self) -> Vec<Value> {
        #[derive(Default)]
        struct Load {
            primaries: u32,
            backups: u32,
        }
        let mut load: BTreeMap<String, Load> = BTreeMap::new();
        for s in &self.shards {
            load.entry(s.primary_node_id.clone()).or_default().primaries += 1;
            for r in &s.replicas {
                load.entry(r.clone()).or_default().backups += 1;
            }
        }
        let mut reports: HashMap<&str, BTreeMap<&str, u32>> = HashMap::new();
        for r in self.reports.values() {
            let st = match r.state {
                ReportState::Ready => "ready",
                ReportState::Failed => "failed",
                ReportState::NeedsEpoch => "needs_epoch",
            };
            *reports
                .entry(&r.node_id)
                .or_default()
                .entry(st)
                .or_default() += 1;
        }
        let mut ids: Vec<String> = self.nodes.keys().cloned().collect();
        ids.extend(load.keys().filter(|k| !self.alive(k)).cloned());
        ids.sort();
        ids.dedup();
        ids.iter()
            .map(|id| {
                let n = self.nodes.get(id);
                let l = load.get(id);
                json!({
                    "node_id": id,
                    "state": self.node_state(id),
                    "az": n.map(|n| n.az.as_str()),
                    "grpc_addr": n.map(|n| n.grpc_addr.as_str()),
                    "wal_addr": n.map(|n| n.wal_addr.as_str()),
                    "pool": n.map(|n| n.pool),
                    "dedicated_tenant_id": n.and_then(|n| n.dedicated_tenant_id.as_deref()),
                    "version": n.map(|n| n.version.as_str()),
                    "started_at_ms": n.map(|n| n.started_at_ms),
                    "capacity": n.map(|n| &n.capacity),
                    "primaries": l.map_or(0, |l| l.primaries),
                    "backups": l.map_or(0, |l| l.backups),
                    "reports": reports.get(id.as_str()),
                    "drain": self.drains.get(id),
                })
            })
            .collect()
    }

    /// Shards a node is assigned or reports, with its role in each.
    pub fn node_shards(&self, node: &str) -> Vec<Value> {
        let mut out: Vec<Value> = self
            .shards
            .iter()
            .filter(|s| s.primary_node_id == node || s.replicas.iter().any(|r| r == node))
            .map(|s| {
                let role = if s.primary_node_id == node {
                    if s.ha_mode.is_ha() {
                        "primary"
                    } else {
                        "owner"
                    }
                } else {
                    "backup"
                };
                json!({
                    "tenant_id": s.tenant_id,
                    "table_name": s.table_name,
                    "table_id": s.table_id,
                    "shard_id": s.shard_id,
                    "role": role,
                    "state": s.state,
                    "epoch": s.epoch,
                    "health": self.shard_health(s),
                    "report": self.report(node, s),
                })
            })
            .collect();
        // Reports of shards no longer assigned here (still releasing).
        for r in self.reports.values().filter(|r| r.node_id == node) {
            let assigned = self.shards.iter().any(|s| {
                s.table_id == r.table_id
                    && s.shard_id == r.shard_id
                    && (s.primary_node_id == node || s.replicas.iter().any(|x| x == node))
            });
            if !assigned {
                out.push(json!({
                    "table_id": r.table_id,
                    "shard_id": r.shard_id,
                    "role": match r.role { Role::Primary => "primary", Role::Backup => "backup", Role::NonHaOwner => "owner" },
                    "state": "RELEASING",
                    "epoch": r.epoch,
                    "health": "releasing",
                    "report": r,
                }));
            }
        }
        out
    }
}

/// Controllers in the election, the leader (oldest key) first.
pub async fn controllers(meta: &MetaStore) -> ApiResult<Vec<Value>> {
    let prefix = format!("{}/", meta.keys().leader_election());
    let mut v = meta.list::<LeaderRecord>(&prefix).await?;
    v.sort_by_key(|r| r.create_revision);
    Ok(v.iter()
        .enumerate()
        .map(|(i, r)| {
            json!({
                "controller_id": r.value.controller_id,
                "endpoint": r.value.endpoint,
                "started_at_ms": r.value.started_at_ms,
                "leader": i == 0,
                "lease": format!("{:x}", r.lease),
            })
        })
        .collect())
}
