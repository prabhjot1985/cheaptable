//! The cluster as the controller sees it: one consistent etcd snapshot.

use std::collections::{BTreeMap, HashMap};

use cheaptable_meta::{
    ApiKeyRecord, DrainRecord, KeyKind, MetaStore, NodeRecord, NodeState, RawKv, ReportState,
    RoutingEntry, ShardRecord, ShardReport, Snapshot, TableRecord, TenantRecord, Versioned,
};

use crate::placement::{NodeLoad, TableShare};

#[derive(Debug, Default, Clone)]
pub struct ClusterState {
    pub revision: i64,
    /// Live nodes (their leased keys exist).
    pub nodes: BTreeMap<String, Versioned<NodeRecord>>,
    pub drains: BTreeMap<String, Versioned<DrainRecord>>,
    pub tenants: HashMap<String, TenantRecord>,
    pub api_keys: Vec<ApiKeyRecord>,
    pub tables: Vec<Versioned<TableRecord>>,
    /// `table_id -> shard_id -> record`.
    pub shards: BTreeMap<String, BTreeMap<u32, Versioned<ShardRecord>>>,
    /// By key.
    pub routes: BTreeMap<String, Versioned<RoutingEntry>>,
    /// `(node_id, table_id, shard_id) -> report`.
    pub reports: HashMap<(String, String, u32), ShardReport>,
}

fn decode_into<T: serde::de::DeserializeOwned>(kv: &RawKv) -> Option<Versioned<T>> {
    match kv.decode() {
        Ok(v) => Some(v),
        Err(e) => {
            // One bad record must not stall the controller; leave it alone.
            tracing::warn!(key = %kv.key, error = %e, "skipping undecodable record");
            None
        }
    }
}

impl ClusterState {
    pub async fn load(meta: &MetaStore) -> cheaptable_meta::Result<Self> {
        let snap = meta.snapshot(&meta.keys().all()).await?;
        Ok(Self::from_snapshot(meta.keys(), snap))
    }

    pub fn from_snapshot(keys: &cheaptable_meta::Keys, snap: Snapshot) -> Self {
        let mut st = ClusterState {
            revision: snap.revision,
            ..Default::default()
        };
        for kv in &snap.kvs {
            match keys.kind(&kv.key) {
                Some(KeyKind::Node) => {
                    if let Some(n) = decode_into::<NodeRecord>(kv) {
                        st.nodes.insert(n.value.node_id.clone(), n);
                    }
                }
                Some(KeyKind::Drain) => {
                    if let Some(d) = decode_into::<DrainRecord>(kv) {
                        st.drains.insert(d.value.node_id.clone(), d);
                    }
                }
                Some(KeyKind::Tenant) => {
                    if let Some(t) = decode_into::<TenantRecord>(kv) {
                        st.tenants.insert(t.value.tenant_id.clone(), t.value);
                    }
                }
                Some(KeyKind::ApiKey) => {
                    if let Some(k) = decode_into::<ApiKeyRecord>(kv) {
                        st.api_keys.push(k.value);
                    }
                }
                Some(KeyKind::Table) => {
                    if let Some(t) = decode_into(kv) {
                        st.tables.push(t);
                    }
                }
                Some(KeyKind::Shard) => {
                    if let Some(s) = decode_into::<ShardRecord>(kv) {
                        st.shards
                            .entry(s.value.table_id.clone())
                            .or_default()
                            .insert(s.value.shard_id, s);
                    }
                }
                Some(KeyKind::Route) => {
                    if let Some(r) = decode_into(kv) {
                        st.routes.insert(kv.key.clone(), r);
                    }
                }
                Some(KeyKind::Report) => {
                    if let Some(r) = decode_into::<ShardReport>(kv) {
                        let r = r.value;
                        st.reports
                            .insert((r.node_id.clone(), r.table_id.clone(), r.shard_id), r);
                    }
                }
                _ => {}
            }
        }
        st
    }

    pub fn is_alive(&self, node_id: &str) -> bool {
        self.nodes.contains_key(node_id)
    }

    pub fn is_draining(&self, node_id: &str) -> bool {
        self.drains.contains_key(node_id)
    }

    pub fn grpc_addr(&self, node_id: &str) -> &str {
        self.nodes
            .get(node_id)
            .map_or("", |n| n.value.grpc_addr.as_str())
    }

    pub fn table_shards(&self, table_id: &str) -> impl Iterator<Item = &Versioned<ShardRecord>> {
        self.shards
            .get(table_id)
            .into_iter()
            .flat_map(|m| m.values())
    }

    pub fn all_shards(&self) -> impl Iterator<Item = &Versioned<ShardRecord>> {
        self.shards.values().flat_map(|m| m.values())
    }

    pub fn report(&self, node_id: &str, table_id: &str, shard_id: u32) -> Option<&ShardReport> {
        self.reports
            .get(&(node_id.to_owned(), table_id.to_owned(), shard_id))
    }

    /// `node_id` reports the shard `READY` at `epoch`.
    pub fn ready(&self, node_id: &str, s: &ShardRecord) -> bool {
        self.report(node_id, &s.table_id, s.shard_id)
            .is_some_and(|r| r.epoch == s.epoch && r.state == ReportState::Ready)
    }

    /// No node reports holding the shard any more (each released it or died).
    pub fn released_by_all(&self, table_id: &str, shard_id: u32) -> bool {
        !self
            .reports
            .keys()
            .any(|(_, t, s)| t == table_id && *s == shard_id)
    }

    /// Whether `node_id` still reports holding the shard.
    pub fn holds(&self, node_id: &str, table_id: &str, shard_id: u32) -> bool {
        self.report(node_id, table_id, shard_id).is_some()
    }

    /// Placement view of every live node, loads counted from shard records.
    pub fn node_loads(&self) -> Vec<NodeLoad> {
        let mut primaries: HashMap<&str, u32> = HashMap::new();
        let mut totals: HashMap<&str, u32> = HashMap::new();
        for s in self.all_shards() {
            let s = &s.value;
            *primaries.entry(&s.primary_node_id).or_default() += 1;
            for m in std::iter::once(&s.primary_node_id).chain(&s.replicas) {
                *totals.entry(m).or_default() += 1;
            }
        }
        self.nodes
            .values()
            .map(|n| {
                let n = &n.value;
                NodeLoad {
                    node_id: n.node_id.clone(),
                    az: n.az.clone(),
                    pool: n.pool,
                    dedicated_tenant_id: n.dedicated_tenant_id.clone(),
                    schedulable: n.state == NodeState::Ready && !self.is_draining(&n.node_id),
                    primaries: primaries.get(n.node_id.as_str()).copied().unwrap_or(0),
                    max_primaries: n.capacity.max_primaries,
                    total_shards: totals.get(n.node_id.as_str()).copied().unwrap_or(0),
                    max_shards: n.capacity.max_shards,
                    nvme_used: n
                        .capacity
                        .nvme_total_bytes
                        .saturating_sub(n.capacity.nvme_free_bytes),
                    nvme_total: n.capacity.nvme_total_bytes,
                    iops_ewma_norm: 0.0,
                }
            })
            .collect()
    }

    /// Each node's share of one table, for anti-affinity.
    pub fn table_shares(&self, table_id: &str) -> HashMap<String, TableShare> {
        let mut out: HashMap<String, TableShare> = HashMap::new();
        for s in self.table_shards(table_id) {
            let s = &s.value;
            let p = out.entry(s.primary_node_id.clone()).or_default();
            p.copies += 1;
            p.primaries += 1;
            for r in &s.replicas {
                out.entry(r.clone()).or_default().copies += 1;
            }
        }
        out
    }

    /// Every shard naming `node_id` as primary, backup or releasing primary.
    pub fn shards_on<'a>(&'a self, node_id: &'a str) -> impl Iterator<Item = &'a ShardRecord> {
        self.all_shards()
            .map(|s| &s.value)
            .filter(move |s| s.members().any(|m| m == node_id))
    }

    pub fn table_by_id(&self, table_id: &str) -> Option<&Versioned<TableRecord>> {
        self.tables.iter().find(|t| t.value.table_id == table_id)
    }
}

/// The routing entry a shard should have.
pub fn route_for(s: &ShardRecord, primary_grpc_addr: &str) -> RoutingEntry {
    RoutingEntry {
        table_id: s.table_id.clone(),
        shard_id: s.shard_id,
        hash_start: s.hash_start,
        hash_end: s.hash_end,
        epoch: s.epoch,
        primary_node_id: s.primary_node_id.clone(),
        primary_grpc_addr: primary_grpc_addr.to_owned(),
        state: s.state,
    }
}
