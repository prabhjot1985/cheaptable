//! Table lifecycle and cluster operations (spec §5.2, §5.3, §6.1, §6.2).
//!
//! # Desired state, reconciled
//! Admin calls only record intent in etcd: a table in `CREATING`, a table flipped
//! to `DELETING`, a drain key. The leader's reconciler ([`Controller::reconcile`])
//! compares that intent with what nodes report and takes the next step, so a
//! controller crash or leader change at any point resumes where it stopped:
//!
//! * **`CREATING`**: once every primary and backup reports `READY` at the shard's
//!   epoch, publish `ACTIVE` shards with their `routing/` entries, then the table
//!   `ACTIVE` last. Past `create_timeout`: `FAILED`.
//! * **`DELETING` / `FAILED`**: routing withdrawn; shards set `DELETING`; a shard
//!   key goes once no node reports holding it; then the table key goes and a
//!   `gc/<table_id>` record queues its S3 prefix for the M5 garbage collector.
//! * **`ACTIVE`**: a `MOVING` shard becomes `ACTIVE` once its previous primary
//!   (`handoff_from`) released it (flushed to S3, withdrew its report). If that
//!   node's lease lapsed it may still be serving, cut off from etcd only: it is
//!   first asked on its API port (`NodeControl.ReleaseShards`, at
//!   `handoff_addr`) to stop serving and flush; if it cannot be reached the
//!   handoff goes ahead without its un-flushed writes. Shard settings follow
//!   the table (`UpdateTable`); routing entries are repaired (e.g. a restarted
//!   node's new address).
//! * **Drains**: every `ACTIVE` shard on a draining node is moved: an HA primary
//!   hands over to a backup (epoch + 1, `MOVING`) and a new backup joins in the
//!   drained node's AZ; a Non-HA owner hands over to another node (preferably
//!   in the same AZ); a backup is swapped for another node.
//!
//! Every write is a fenced etcd txn (see [`Fence`]) guarded by the `ModRevision`
//! of what it read; a shard and its routing entry always change in one txn.
//! Mutations, including reconciler passes, run one at a time on the leader.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cheaptable_core::shard::{partition_hash, split_ranges};
use cheaptable_meta::{
    DrainRecord, Fence, GcRecord, LeaderRecord, MAX_TXN_OPS, MetaStore, Quotas, ReportState,
    ShardRecord, ShardState, TableRecord, TableStatus, TenantRecord, Versioned, encode, now_ms,
};
use cheaptable_proto::v1 as pb;
use serde::Serialize;
use tokio::sync::{Notify, watch};

use crate::error::{ControlError, Result};
use crate::placement::{Isolation, Placer, Policy};
use crate::spec::{self, NewTable};
use crate::state::{ClusterState, route_for};

#[derive(Debug, Clone)]
pub struct ControllerConfig {
    pub controller_id: String,
    /// Admin endpoint advertised in the leader record, e.g. `http://10.0.0.5:7300`.
    pub endpoint: String,
    /// `CREATING` tables whose shards are not all ready by then fail (spec: 10 s).
    pub create_timeout: Duration,
    /// Reconcile at least this often (changes in etcd trigger it sooner).
    pub reconcile_interval: Duration,
    /// TTL of the election lease (spec: 5 s).
    pub election_ttl: Duration,
    pub policy: Policy,
    /// Quotas for tenants without a `tenants/` record or limit (none by default).
    pub default_quotas: Quotas,
    /// Deadline of a `NodeControl.ReleaseShards` call (connect + flush).
    pub release_timeout: Duration,
}

impl ControllerConfig {
    pub fn new(controller_id: impl Into<String>, endpoint: impl Into<String>) -> Self {
        Self {
            controller_id: controller_id.into(),
            endpoint: endpoint.into(),
            create_timeout: Duration::from_secs(10),
            reconcile_interval: Duration::from_secs(1),
            election_ttl: Duration::from_secs(5),
            policy: Policy::default(),
            default_quotas: Quotas::default(),
            release_timeout: Duration::from_secs(10),
        }
    }
}

enum Guard {
    Absent(String),
    Unchanged(String, i64),
}

enum Write {
    Put(String, Vec<u8>),
    Delete(String),
    DeletePrefix(String),
}

/// Writes that must apply together, under their guards.
#[derive(Default)]
struct Unit {
    guards: Vec<Guard>,
    writes: Vec<Write>,
}

impl Unit {
    fn absent(mut self, key: &str) -> Self {
        self.guards.push(Guard::Absent(key.to_owned()));
        self
    }
    fn unchanged<T>(mut self, v: &Versioned<T>) -> Self {
        self.guards
            .push(Guard::Unchanged(v.key.clone(), v.mod_revision));
        self
    }
    fn put<T: Serialize>(mut self, key: &str, value: &T) -> Self {
        self.writes.push(Write::Put(key.to_owned(), encode(value)));
        self
    }
    fn delete(mut self, key: &str) -> Self {
        self.writes.push(Write::Delete(key.to_owned()));
        self
    }
    fn delete_prefix(mut self, prefix: &str) -> Self {
        self.writes.push(Write::DeletePrefix(prefix.to_owned()));
        self
    }
    fn size(&self) -> usize {
        self.guards.len() + self.writes.len()
    }
}

/// One reconciler pass's writes; each key is written at most once per pass.
#[derive(Default)]
struct Plan {
    units: Vec<Unit>,
    touched: HashSet<String>,
    /// `NodeControl.ReleaseShards` calls to start, by (node, address).
    releases: HashMap<(String, String), Vec<pb::ShardRelease>>,
    /// Releases the pass still waits for.
    awaiting: HashSet<ReleaseKey>,
}

/// A shard handed over from a lease-less node: (node, table_id, shard_id, new epoch).
type ReleaseKey = (String, String, u32, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Release {
    InFlight,
    /// The node released the shard, or could not be reached.
    Done,
}

impl Plan {
    fn push(&mut self, u: Unit) {
        for w in &u.writes {
            if let Write::Put(k, _) | Write::Delete(k) = w {
                self.touched.insert(k.clone());
            }
        }
        self.units.push(u);
    }
}

pub struct Controller {
    meta: MetaStore,
    cfg: ControllerConfig,
    leader: watch::Sender<Option<Fence>>,
    lock: tokio::sync::Mutex<()>,
    kick: Notify,
    /// Last pass's reasons why shards could not leave draining nodes.
    drain_errors: Mutex<HashMap<String, Vec<String>>>,
    /// `NodeControl.ReleaseShards` calls for handoffs from lease-less nodes.
    /// In memory: a new leader calls again (the call is idempotent).
    releases: Mutex<HashMap<ReleaseKey, Release>>,
}

impl Controller {
    pub fn new(meta: MetaStore, cfg: ControllerConfig) -> Arc<Self> {
        Arc::new(Self {
            meta,
            cfg,
            leader: watch::Sender::new(None),
            lock: tokio::sync::Mutex::new(()),
            kick: Notify::new(),
            drain_errors: Mutex::new(HashMap::new()),
            releases: Mutex::new(HashMap::new()),
        })
    }

    pub fn meta(&self) -> &MetaStore {
        &self.meta
    }

    pub fn config(&self) -> &ControllerConfig {
        &self.cfg
    }

    pub(crate) fn leadership(&self) -> &watch::Sender<Option<Fence>> {
        &self.leader
    }

    pub fn is_leader(&self) -> bool {
        self.leader.borrow().is_some()
    }

    /// Resolves when this controller is (`true`) or is not the leader.
    pub async fn wait_leader(&self, leader: bool) {
        let mut rx = self.leader.subscribe();
        let _ = rx.wait_for(|f| f.is_some() == leader).await;
    }

    /// Asks the reconciler to run now.
    pub fn kick(&self) {
        self.kick.notify_one();
    }

    pub(crate) async fn kicked(&self) {
        self.kick.notified().await
    }

    fn fence(&self) -> Result<Fence> {
        self.leader.borrow().clone().ok_or(ControlError::NotLeader {
            leader_endpoint: None,
        })
    }

    /// The elected leader's admin endpoint, from its election key.
    pub async fn leader_endpoint(&self) -> Option<String> {
        let resp = self
            .meta
            .client()
            .leader(self.meta.keys().leader_election())
            .await
            .ok()?;
        let kv = resp.kv()?;
        serde_json::from_slice::<LeaderRecord>(kv.value())
            .ok()
            .map(|l| l.endpoint)
    }

    // ---- transactions ----

    async fn commit(&self, fence: &Fence, units: Vec<Unit>) -> Result<Option<i64>> {
        let mut rev = None;
        let mut batch: Vec<Unit> = vec![];
        let mut size = 1;
        for u in units {
            if size + u.size() > MAX_TXN_OPS && !batch.is_empty() {
                rev = Some(self.commit_batch(fence, std::mem::take(&mut batch)).await?);
                size = 1;
            }
            size += u.size();
            batch.push(u);
        }
        if !batch.is_empty() {
            rev = Some(self.commit_batch(fence, batch).await?);
        }
        Ok(rev)
    }

    async fn commit_batch(&self, fence: &Fence, units: Vec<Unit>) -> Result<i64> {
        let mut txn = self.meta.txn().fence(fence);
        for u in units {
            for g in u.guards {
                txn = match g {
                    Guard::Absent(k) => txn.when_absent(&k),
                    Guard::Unchanged(k, r) => txn.when_unchanged(&k, r),
                };
            }
            for w in u.writes {
                txn = match w {
                    Write::Put(k, v) => txn.put_bytes(&k, v),
                    Write::Delete(k) => txn.delete(&k),
                    Write::DeletePrefix(p) => txn.delete_prefix(&p),
                };
            }
        }
        match txn.commit_rev().await? {
            Some(rev) => Ok(rev),
            None => Err(self.lost_or_conflict(fence).await),
        }
    }

    /// A guarded txn failed: did we lose leadership, or did data change under us?
    async fn lost_or_conflict(&self, fence: &Fence) -> ControlError {
        let still = match self.meta.client().get(fence.key.as_str(), None).await {
            Ok(r) => r
                .kvs()
                .first()
                .is_some_and(|kv| kv.create_revision() == fence.create_revision),
            Err(e) => return ControlError::Meta(e.into()),
        };
        if still {
            ControlError::Conflict
        } else {
            tracing::warn!("leadership lost: election key is gone");
            self.leader.send_replace(None);
            ControlError::NotLeader {
                leader_endpoint: None,
            }
        }
    }

    // ---- tables ----

    pub async fn create_table(&self, req: &pb::CreateTableRequest) -> Result<TableRecord> {
        let new = spec::validate_create(req)?;
        let key = self.meta.keys().table(&new.tenant_id, &new.table_name);
        let table_id = {
            let fence = self.fence()?;
            let _g = self.lock.lock().await;
            match self.meta.get::<TableRecord>(&key).await? {
                Some(existing) => {
                    let t = existing.value;
                    match t.status {
                        TableStatus::Active | TableStatus::Creating if !new.if_not_exists => {
                            return Err(ControlError::TableAlreadyExists(t.table_name));
                        }
                        TableStatus::Active | TableStatus::Creating => {
                            if let Some(detail) = spec::mismatch(&t, &new) {
                                return Err(ControlError::TableConfigMismatch {
                                    name: t.table_name,
                                    detail,
                                });
                            }
                            if t.status == TableStatus::Active {
                                return Ok(t);
                            }
                            // Same table still being created: wait for it below.
                            t.table_id
                        }
                        TableStatus::Deleting => {
                            return Err(ControlError::TableDeleting(t.table_name));
                        }
                        TableStatus::Failed => {
                            return Err(ControlError::TableBusy(format!(
                                "a failed creation of table {} is being cleaned up; retry shortly",
                                t.table_name
                            )));
                        }
                    }
                }
                None => self.provision(&fence, &key, &new).await?,
            }
        };
        self.kick();
        self.wait_created(&key, &table_id).await
    }

    async fn check_quotas(&self, new: &NewTable) -> Result<TenantRecord> {
        let keys = self.meta.keys();
        let tenant = self
            .meta
            .get::<TenantRecord>(&keys.tenant(&new.tenant_id))
            .await?
            .map(|v| v.value)
            .unwrap_or_else(|| TenantRecord {
                tenant_id: new.tenant_id.clone(),
                ..Default::default()
            });
        let max_tables = tenant
            .quotas
            .max_tables
            .or(self.cfg.default_quotas.max_tables);
        let max_shards = tenant
            .quotas
            .max_shards
            .or(self.cfg.default_quotas.max_shards);
        if max_tables.is_none() && max_shards.is_none() {
            return Ok(tenant);
        }
        let tables = self
            .meta
            .list::<TableRecord>(&keys.tenant_tables(&new.tenant_id))
            .await?;
        let shards: u64 = tables.iter().map(|t| t.value.shard_count as u64).sum();
        if let Some(m) = max_tables
            && tables.len() as u64 + 1 > m as u64
        {
            return Err(ControlError::QuotaExceeded(format!(
                "tenant {} may have at most {m} tables",
                new.tenant_id
            )));
        }
        if let Some(m) = max_shards
            && shards + new.shard_count as u64 > m as u64
        {
            return Err(ControlError::QuotaExceeded(format!(
                "tenant {} may have at most {m} shards ({shards} in use, {} requested)",
                new.tenant_id, new.shard_count
            )));
        }
        Ok(tenant)
    }

    /// Places the shards and records the table `CREATING`. Returns its id.
    async fn provision(&self, fence: &Fence, key: &str, new: &NewTable) -> Result<String> {
        let tenant = self.check_quotas(new).await?;
        let table_id = uuid::Uuid::now_v7().to_string();
        let st = ClusterState::load(&self.meta).await?;
        let mut placer = Placer::new(
            st.node_loads(),
            Isolation::for_tenant(&new.tenant_id, tenant.tier),
            &self.cfg.policy,
            HashMap::new(),
        );
        let placed = placer
            .place_table(
                new.durability_mode,
                partition_hash(&table_id),
                new.shard_count,
            )
            .map_err(|e| ControlError::InsufficientCapacity(e.to_string()))?;
        let now = now_ms();
        let table = TableRecord {
            tenant_id: new.tenant_id.clone(),
            table_name: new.table_name.clone(),
            table_id: table_id.clone(),
            durability_mode: new.durability_mode,
            non_ha_wal_sync: new.non_ha_wal_sync,
            backup_tier: Default::default(),
            pitr_retention_days: spec::DEFAULT_PITR_DAYS,
            shard_count: new.shard_count,
            status: TableStatus::Creating,
            s3_prefix: format!("tenants/{}/tables/{table_id}/", new.tenant_id),
            default_ttl_sec: new.default_ttl_sec,
            idle_park_after_seconds: new.idle_park_after_seconds,
            tags: new.tags.clone(),
            created_at_ms: now,
            updated_at_ms: now,
            error: None,
        };
        let ranges =
            split_ranges(new.shard_count).map_err(|e| ControlError::Invalid(e.to_string()))?;
        let keys = self.meta.keys();
        let shards: Vec<(String, ShardRecord)> = ranges
            .iter()
            .zip(placed)
            .map(|(r, p)| {
                let rec = ShardRecord {
                    tenant_id: table.tenant_id.clone(),
                    table_name: table.table_name.clone(),
                    table_id: table_id.clone(),
                    shard_id: r.shard_id,
                    epoch: 1,
                    hash_start: r.hash_start,
                    hash_end: r.hash_end,
                    ha_mode: table.durability_mode,
                    primary_node_id: p.primary,
                    replicas: p.replicas,
                    state: ShardState::Creating,
                    handoff_from: None,
                    handoff_addr: None,
                    flushed_lsn: 0,
                    wal_sync: table.wal_sync(),
                    default_ttl_sec: table.default_ttl_sec,
                    idle_park_after_seconds: table.idle_park_after_seconds,
                };
                (keys.shard(&table_id, r.shard_id), rec)
            })
            .collect();
        let table_unit = Unit::default().absent(key).put(key, &table);
        if 1 + table_unit.size() + 2 * shards.len() <= MAX_TXN_OPS {
            // The common case: table and shards in one atomic txn.
            let mut u = table_unit;
            for (k, s) in &shards {
                u = u.absent(k).put(k, s);
            }
            self.commit(fence, vec![u]).await?;
        } else {
            // Too many shards for one txn: the table first, then the shards. A
            // controller crash in between leaves a CREATING table with missing
            // shards, which the reconciler fails and tears down.
            let rev = self
                .commit(fence, vec![table_unit])
                .await?
                .expect("one unit was committed");
            let units = shards
                .iter()
                .map(|(k, s)| {
                    let mut u = Unit::default().absent(k).put(k, s);
                    u.guards.push(Guard::Unchanged(key.to_owned(), rev));
                    u
                })
                .collect();
            self.commit(fence, units).await?;
        }
        tracing::info!(tenant = %table.tenant_id, table = %table.table_name, %table_id,
            shards = table.shard_count, mode = ?table.durability_mode, "table placed");
        Ok(table_id)
    }

    async fn wait_created(&self, key: &str, table_id: &str) -> Result<TableRecord> {
        let deadline = Instant::now() + self.cfg.create_timeout + Duration::from_secs(5);
        let gone =
            || ControlError::ProvisioningFailed("the table was deleted while being created".into());
        let gc_key = self.meta.keys().gc(table_id);
        loop {
            match self.meta.get::<TableRecord>(key).await? {
                Some(t) if t.value.table_id == table_id => match t.value.status {
                    TableStatus::Active => return Ok(t.value),
                    TableStatus::Failed => {
                        return Err(ControlError::ProvisioningFailed(
                            t.value.error.unwrap_or_else(|| "unknown error".into()),
                        ));
                    }
                    TableStatus::Deleting => return Err(gone()),
                    TableStatus::Creating => {}
                },
                // Already torn down: a failed creation left its error in the GC record.
                _ => {
                    return Err(match self.meta.get::<GcRecord>(&gc_key).await? {
                        Some(g) if g.value.error.is_some() => {
                            ControlError::ProvisioningFailed(g.value.error.unwrap())
                        }
                        _ => gone(),
                    });
                }
            }
            if Instant::now() > deadline {
                return Err(ControlError::Timeout(
                    "the table is still CREATING; poll GetTable".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn get_table(&self, tenant_id: &str, name: &str) -> Result<Versioned<TableRecord>> {
        self.meta
            .get::<TableRecord>(&self.meta.keys().table(tenant_id, name))
            .await?
            .ok_or_else(|| ControlError::TableNotFound(name.to_owned()))
    }

    /// Tables whose names start with `prefix`, after `cursor` (a table name).
    pub async fn list_tables(
        &self,
        tenant_id: &str,
        prefix: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<(Vec<TableRecord>, Option<String>)> {
        let limit = match limit {
            0 => 100,
            n => n.min(1000),
        } as usize;
        let after =
            if cursor.is_empty() {
                None
            } else {
                Some(cursor.strip_prefix(prefix).ok_or_else(|| {
                    ControlError::Invalid("cursor does not match the prefix".into())
                })?)
            };
        let scan = format!("{}{prefix}", self.meta.keys().tenant_tables(tenant_id));
        let (items, more) = self
            .meta
            .list_page::<TableRecord>(&scan, after, limit)
            .await?;
        let tables: Vec<TableRecord> = items.into_iter().map(|v| v.value).collect();
        let next = more
            .then(|| tables.last().map(|t| t.table_name.clone()))
            .flatten();
        Ok((tables, next))
    }

    pub async fn update_table(&self, req: &pb::UpdateTableRequest) -> Result<TableRecord> {
        let tenant_id = spec::tenant_id(req.tenant.as_ref())?;
        let name = spec::table_name(&req.table_name)?;
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let v = self.get_table(&tenant_id, &name).await?;
        match v.value.status {
            TableStatus::Active => {}
            TableStatus::Creating => {
                return Err(ControlError::TableBusy(format!(
                    "table {name} is still being created"
                )));
            }
            TableStatus::Deleting | TableStatus::Failed => {
                return Err(ControlError::TableDeleting(name));
            }
        }
        let mut t = v.value.clone();
        if !spec::apply_update(&mut t, req)? {
            return Ok(t);
        }
        t.updated_at_ms = now_ms();
        self.commit(&fence, vec![Unit::default().unchanged(&v).put(&v.key, &t)])
            .await?;
        // The reconciler copies the new settings into the shard records.
        self.kick();
        Ok(t)
    }

    /// Withdraws the table's routing and marks it `DELETING`; the reconciler
    /// releases the shards and removes the records.
    pub async fn delete_table(&self, tenant_id: &str, name: &str, if_exists: bool) -> Result<()> {
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let v = match self.get_table(tenant_id, name).await {
            Ok(v) => v,
            Err(ControlError::TableNotFound(_)) if if_exists => return Ok(()),
            Err(e) => return Err(e),
        };
        if matches!(v.value.status, TableStatus::Deleting | TableStatus::Failed) {
            return Ok(());
        }
        let mut t = v.value.clone();
        t.status = TableStatus::Deleting;
        t.updated_at_ms = now_ms();
        let unit = Unit::default()
            .unchanged(&v)
            .put(&v.key, &t)
            .delete_prefix(&self.meta.keys().table_routing(tenant_id, name));
        self.commit(&fence, vec![unit]).await?;
        tracing::info!(tenant = %tenant_id, table = %name, table_id = %t.table_id, "table deleting");
        self.kick();
        Ok(())
    }

    pub async fn shard_map(
        &self,
        tenant_id: &str,
        name: &str,
    ) -> Result<(TableRecord, Vec<pb::ShardAssignment>)> {
        let t = self.get_table(tenant_id, name).await?.value;
        let st = ClusterState::load(&self.meta).await?;
        let shards = st
            .table_shards(&t.table_id)
            .map(|s| spec::shard_pb(&s.value, st.grpc_addr(&s.value.primary_node_id)))
            .collect();
        Ok((t, shards))
    }

    // ---- nodes ----

    pub async fn list_nodes(&self, az: &str, state: pb::NodeState) -> Result<Vec<pb::NodeStatus>> {
        let st = ClusterState::load(&self.meta).await?;
        let loads: HashMap<String, _> = st
            .node_loads()
            .into_iter()
            .map(|l| (l.node_id.clone(), l))
            .collect();
        let mut out: Vec<pb::NodeStatus> = st
            .nodes
            .values()
            .map(|v| {
                let n = &v.value;
                let l = &loads[&n.node_id];
                let state = if n.state == cheaptable_meta::NodeState::Stopping {
                    pb::NodeState::Stopping
                } else if st.is_draining(&n.node_id) {
                    pb::NodeState::Draining
                } else {
                    pb::NodeState::Ready
                };
                pb::NodeStatus {
                    node_id: n.node_id.clone(),
                    az: n.az.clone(),
                    grpc_addr: n.grpc_addr.clone(),
                    wal_addr: n.wal_addr.clone(),
                    pool: match n.pool {
                        cheaptable_meta::Pool::Shared => "SHARED",
                        cheaptable_meta::Pool::Dedicated => "DEDICATED",
                    }
                    .into(),
                    dedicated_tenant_id: n.dedicated_tenant_id.clone(),
                    state: state as i32,
                    nvme_total_bytes: n.capacity.nvme_total_bytes,
                    nvme_free_bytes: n.capacity.nvme_free_bytes,
                    max_shards: n.capacity.max_shards,
                    max_primaries: n.capacity.max_primaries,
                    primaries: l.primaries,
                    backups: l.total_shards - l.primaries,
                    total_shards: l.total_shards,
                    started_at_ms: n.started_at_ms,
                }
            })
            .collect();
        // Nodes whose lease expired but that shards still name.
        let mut down: HashMap<String, (u32, u32)> = HashMap::new();
        for s in st.all_shards() {
            let s = &s.value;
            if !st.is_alive(&s.primary_node_id) {
                let e = down.entry(s.primary_node_id.clone()).or_default();
                e.0 += 1;
                e.1 += 1;
            }
            for r in s.replicas.iter().filter(|r| !st.is_alive(r)) {
                down.entry(r.clone()).or_default().1 += 1;
            }
        }
        out.extend(down.into_iter().map(|(id, (p, t))| pb::NodeStatus {
            node_id: id,
            state: pb::NodeState::Down as i32,
            primaries: p,
            backups: t - p,
            total_shards: t,
            ..Default::default()
        }));
        out.retain(|n| {
            (az.is_empty() || n.az == az)
                && (state == pb::NodeState::Unspecified || n.state == state as i32)
        });
        out.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        Ok(out)
    }

    /// Starts draining `node_id` and waits up to `timeout` for it to empty.
    pub async fn drain_node(
        &self,
        node_id: &str,
        timeout: Duration,
    ) -> Result<pb::DrainNodeResponse> {
        let initial = {
            let fence = self.fence()?;
            let _g = self.lock.lock().await;
            let st = ClusterState::load(&self.meta).await?;
            let held = st.shards_on(node_id).count() as u32;
            if !st.is_alive(node_id) && held == 0 {
                return Err(ControlError::NodeNotFound(node_id.to_owned()));
            }
            let key = self.meta.keys().drain(node_id);
            if !st.is_draining(node_id) {
                let rec = DrainRecord {
                    node_id: node_id.to_owned(),
                    requested_at_ms: now_ms(),
                };
                self.commit(&fence, vec![Unit::default().absent(&key).put(&key, &rec)])
                    .await?;
                tracing::info!(node = %node_id, shards = held, "draining node");
            }
            held
        };
        self.kick();
        let deadline = Instant::now() + timeout;
        loop {
            let st = ClusterState::load(&self.meta).await?;
            let remaining = st.shards_on(node_id).count() as u32;
            let errors = self
                .drain_errors
                .lock()
                .unwrap()
                .get(node_id)
                .cloned()
                .unwrap_or_default();
            if remaining == 0 || Instant::now() >= deadline {
                return Ok(pb::DrainNodeResponse {
                    moved_shards: initial.saturating_sub(remaining),
                    remaining_shards: remaining,
                    complete: remaining == 0,
                    errors,
                });
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn undrain_node(&self, node_id: &str) -> Result<()> {
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let key = self.meta.keys().drain(node_id);
        if let Some(v) = self.meta.get::<DrainRecord>(&key).await? {
            self.commit(&fence, vec![Unit::default().unchanged(&v).delete(&key)])
                .await?;
            tracing::info!(node = %node_id, "node undrained");
        }
        Ok(())
    }

    // ---- reconciler ----

    /// One reconciler pass (leader only). See the module docs.
    pub async fn reconcile(self: &Arc<Self>) -> Result<()> {
        let fence = self.fence()?;
        let _g = self.lock.lock().await;
        let st = ClusterState::load(&self.meta).await?;
        let now = now_ms();
        let mut plan = Plan::default();
        let mut tables = HashSet::new();
        for t in &st.tables {
            tables.insert(t.value.table_id.as_str());
            match t.value.status {
                TableStatus::Creating => self.plan_creating(&st, t, now, &mut plan),
                TableStatus::Active => self.plan_active(&st, t, &mut plan),
                TableStatus::Deleting | TableStatus::Failed => {
                    self.plan_teardown(&st, Some(t), &t.value.table_id, now, &mut plan)
                }
            }
        }
        // Shards whose table record is gone (should not happen): release them.
        for table_id in st.shards.keys() {
            if !tables.contains(table_id.as_str()) {
                self.plan_teardown(&st, None, table_id, now, &mut plan);
            }
        }
        let errors = self.plan_drains(&st, &mut plan);
        *self.drain_errors.lock().unwrap() = errors;
        self.start_releases(&plan);
        if !plan.units.is_empty() {
            self.commit(&fence, plan.units).await?;
        }
        Ok(())
    }

    /// Whether the handoff of `s` (`MOVING`) from `from` may complete: `from`
    /// released the shard. A live node does so on its own (flush, then withdraw
    /// its report). A node whose lease lapsed may still be serving, cut off from
    /// etcd only: it is asked on its API port to stop and flush first.
    fn handoff_released(
        &self,
        st: &ClusterState,
        s: &ShardRecord,
        from: &str,
        plan: &mut Plan,
    ) -> bool {
        if st.is_alive(from) {
            return !st.holds(from, &s.table_id, s.shard_id);
        }
        let Some(addr) = s.handoff_addr.as_deref().filter(|a| !a.is_empty()) else {
            return true; // no address known: nothing to call
        };
        let key: ReleaseKey = (from.to_owned(), s.table_id.clone(), s.shard_id, s.epoch);
        let state = self.releases.lock().unwrap().get(&key).copied();
        plan.awaiting.insert(key);
        match state {
            Some(Release::Done) => true,
            Some(Release::InFlight) => false,
            None => {
                plan.releases
                    .entry((from.to_owned(), addr.to_owned()))
                    .or_default()
                    .push(pb::ShardRelease {
                        table_id: s.table_id.clone(),
                        shard_id: s.shard_id,
                        new_epoch: s.epoch,
                    });
                false
            }
        }
    }

    /// Starts the pass's `ReleaseShards` calls; forgets calls no handoff waits for.
    fn start_releases(self: &Arc<Self>, plan: &Plan) {
        let mut releases = self.releases.lock().unwrap();
        releases.retain(|k, _| plan.awaiting.contains(k));
        for ((node, addr), shards) in &plan.releases {
            let keys: Vec<ReleaseKey> = shards
                .iter()
                .map(|r| (node.clone(), r.table_id.clone(), r.shard_id, r.new_epoch))
                .collect();
            for k in &keys {
                releases.insert(k.clone(), Release::InFlight);
            }
            let c = Arc::clone(self);
            let (node, addr, shards) = (node.clone(), addr.clone(), shards.clone());
            tokio::spawn(async move {
                c.release_on(&node, &addr, shards).await;
                let mut releases = c.releases.lock().unwrap();
                for k in keys {
                    if let Some(v) = releases.get_mut(&k) {
                        *v = Release::Done;
                    }
                }
                drop(releases);
                c.kick();
            });
        }
    }

    /// Asks a lease-less node to stop serving and flush `shards`. If it cannot
    /// be reached it is most likely dead (proxies cannot reach it either), and
    /// the handoff goes ahead without its un-flushed writes.
    async fn release_on(&self, node: &str, addr: &str, shards: Vec<pb::ShardRelease>) {
        tracing::info!(%node, %addr, shards = shards.len(),
            "node's lease lapsed: asking it to release shards before handing them over");
        let call = async {
            let ch = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                .map_err(|e| e.to_string())?
                .connect_timeout(Duration::from_secs(2))
                .timeout(self.cfg.release_timeout)
                .connect()
                .await
                .map_err(|e| e.to_string())?;
            pb::node_control_client::NodeControlClient::new(ch)
                .release_shards(pb::ReleaseShardsRequest {
                    node_id: node.to_owned(),
                    shards,
                })
                .await
                .map(tonic::Response::into_inner)
                .map_err(|s| s.message().to_owned())
        };
        match tokio::time::timeout(self.cfg.release_timeout, call).await {
            Ok(Ok(resp)) => {
                for r in resp.results {
                    if r.error.is_empty() {
                        tracing::info!(%node, table = %r.table_id, shard = r.shard_id,
                            "node released the shard (flushed to S3)");
                    } else {
                        tracing::error!(%node, table = %r.table_id, shard = r.shard_id, error = %r.error,
                            "node stopped serving the shard but its flush failed; un-flushed writes are lost");
                    }
                }
            }
            // TODO(valkvork): fence the node's instance (stop it, confirmed)
            // before handing over, so an unreachable but alive node cannot keep
            // acknowledging writes from proxies with stale routes.
            Ok(Err(e)) => tracing::warn!(%node, %addr, error = %e,
                "node unreachable; handing its shards over without its un-flushed writes"),
            Err(_) => tracing::warn!(%node, %addr,
                "node did not answer in time; handing its shards over without its un-flushed writes"),
        }
    }

    fn not_ready(st: &ClusterState, node: &str, s: &ShardRecord) -> Option<String> {
        if st.ready(node, s) {
            return None;
        }
        let what = format!("shard {} on node {node}", s.shard_id);
        Some(match st.report(node, &s.table_id, s.shard_id) {
            _ if !st.is_alive(node) => format!("{what}: node is down"),
            None => format!("{what}: not opened yet"),
            Some(r) if r.state == ReportState::Failed => {
                format!("{what}: {}", r.error.as_deref().unwrap_or("failed"))
            }
            Some(r) => format!("{what}: at epoch {}, want {}", r.epoch, s.epoch),
        })
    }

    fn fail_table(&self, t: &Versioned<TableRecord>, why: String, now: i64, plan: &mut Plan) {
        tracing::warn!(table = %t.value.table_name, table_id = %t.value.table_id, %why,
            "table provisioning failed");
        let mut v = t.value.clone();
        v.status = TableStatus::Failed;
        v.error = Some(why);
        v.updated_at_ms = now;
        plan.push(Unit::default().unchanged(t).put(&t.key, &v));
    }

    fn plan_creating(
        &self,
        st: &ClusterState,
        t: &Versioned<TableRecord>,
        now: i64,
        plan: &mut Plan,
    ) {
        let tr = &t.value;
        let shards: Vec<&Versioned<ShardRecord>> = st.table_shards(&tr.table_id).collect();
        if shards.len() != tr.shard_count as usize {
            let why = format!(
                "{} of {} shard records exist (a controller restarted mid-create)",
                shards.len(),
                tr.shard_count
            );
            return self.fail_table(t, why, now, plan);
        }
        let waiting: Vec<String> = shards
            .iter()
            .flat_map(|s| {
                let s = &s.value;
                std::iter::once(&s.primary_node_id)
                    .chain(&s.replicas)
                    .filter_map(move |n| Self::not_ready(st, n, s))
            })
            .collect();
        if waiting.is_empty() {
            let keys = self.meta.keys();
            for v in shards {
                let mut s = v.value.clone();
                s.state = ShardState::Active;
                let route = route_for(&s, st.grpc_addr(&s.primary_node_id));
                plan.push(Unit::default().unchanged(v).put(&v.key, &s).put(
                    &keys.route(&tr.tenant_id, &tr.table_name, s.shard_id),
                    &route,
                ));
            }
            let mut a = tr.clone();
            a.status = TableStatus::Active;
            a.updated_at_ms = now;
            plan.push(Unit::default().unchanged(t).put(&t.key, &a));
            tracing::info!(table = %tr.table_name, table_id = %tr.table_id, "table active");
        } else if now - tr.created_at_ms > self.cfg.create_timeout.as_millis() as i64 {
            let n = waiting.len();
            let mut why = waiting.into_iter().take(5).collect::<Vec<_>>().join("; ");
            if n > 5 {
                why.push_str(&format!("; and {} more", n - 5));
            }
            self.fail_table(
                t,
                format!(
                    "shards not ready after {:?}: {why}",
                    self.cfg.create_timeout
                ),
                now,
                plan,
            );
        }
    }

    fn plan_active(&self, st: &ClusterState, t: &Versioned<TableRecord>, plan: &mut Plan) {
        let tr = &t.value;
        let keys = self.meta.keys();
        for v in st.table_shards(&tr.table_id) {
            let mut s = v.value.clone();
            s.default_ttl_sec = tr.default_ttl_sec;
            s.idle_park_after_seconds = tr.idle_park_after_seconds;
            if s.state == ShardState::Creating {
                s.state = ShardState::Active;
            }
            if s.state == ShardState::Moving
                && s.handoff_from
                    .as_deref()
                    .is_none_or(|h| self.handoff_released(st, &s, h, plan))
            {
                tracing::info!(table = %tr.table_name, shard = s.shard_id, epoch = s.epoch,
                    from = ?s.handoff_from, to = %s.primary_node_id, "shard handoff complete");
                s.state = ShardState::Active;
                s.handoff_from = None;
                s.handoff_addr = None;
            }
            let route_key = keys.route(&tr.tenant_id, &tr.table_name, s.shard_id);
            // A primary whose lease lapsed may only be cut off from etcd and
            // still serving: keep routing to its last known address.
            let want = route_for(&s, last_addr(st, &route_key, &s.primary_node_id));
            let shard_changed = s != v.value;
            let route_changed = st.routes.get(&route_key).map(|r| &r.value) != Some(&want);
            if shard_changed || route_changed {
                let mut u = Unit::default().unchanged(v);
                if shard_changed {
                    u = u.put(&v.key, &s);
                }
                if route_changed {
                    u = u.put(&route_key, &want);
                }
                plan.push(u);
            }
        }
        // Routes for shards that do not exist.
        let prefix = keys.table_routing(&tr.tenant_id, &tr.table_name);
        for (k, r) in st.routes.range(prefix.clone()..) {
            if !k.starts_with(&prefix) {
                break;
            }
            if r.value.shard_id >= tr.shard_count || r.value.table_id != tr.table_id {
                plan.push(Unit::default().unchanged(t).delete(k));
            }
        }
    }

    fn plan_teardown(
        &self,
        st: &ClusterState,
        t: Option<&Versioned<TableRecord>>,
        table_id: &str,
        now: i64,
        plan: &mut Plan,
    ) {
        let mut remaining = 0;
        for v in st.table_shards(table_id) {
            remaining += 1;
            if v.value.state != ShardState::Deleting {
                let mut s = v.value.clone();
                s.state = ShardState::Deleting;
                plan.push(Unit::default().unchanged(v).put(&v.key, &s));
            } else if st.released_by_all(table_id, v.value.shard_id) {
                plan.push(Unit::default().unchanged(v).delete(&v.key));
                remaining -= 1;
            }
        }
        let Some(t) = t else { return };
        let tr = &t.value;
        let routes = self
            .meta
            .keys()
            .table_routing(&tr.tenant_id, &tr.table_name);
        let has_routes = st.routes.keys().any(|k| k.starts_with(&routes));
        if remaining == 0 {
            let gc = GcRecord {
                tenant_id: tr.tenant_id.clone(),
                table_name: tr.table_name.clone(),
                table_id: tr.table_id.clone(),
                s3_prefix: tr.s3_prefix.clone(),
                deleted_at_ms: now,
                reason: match tr.status {
                    TableStatus::Failed => "creation failed",
                    _ => "deleted",
                }
                .into(),
                error: tr.error.clone(),
            };
            plan.push(
                Unit::default()
                    .unchanged(t)
                    .delete(&t.key)
                    .delete_prefix(&routes)
                    .put(&self.meta.keys().gc(&tr.table_id), &gc),
            );
            tracing::info!(table = %tr.table_name, table_id = %tr.table_id, "table removed");
        } else if has_routes {
            plan.push(Unit::default().unchanged(t).delete_prefix(&routes));
        }
    }

    /// Moves shards off draining nodes. Returns, per node, why shards could not move.
    fn plan_drains(&self, st: &ClusterState, plan: &mut Plan) -> HashMap<String, Vec<String>> {
        let mut errors: HashMap<String, Vec<String>> = HashMap::new();
        if st.drains.is_empty() {
            return errors;
        }
        let keys = self.meta.keys();
        let mut placer = Placer::new(
            st.node_loads(),
            Isolation::Shared,
            &self.cfg.policy,
            HashMap::new(),
        );
        for node in st.drains.keys() {
            for v in st.all_shards() {
                let s = &v.value;
                let is_member = s.primary_node_id == *node || s.replicas.contains(node);
                if !is_member || s.state != ShardState::Active || plan.touched.contains(&v.key) {
                    continue;
                }
                let Some(t) = st.table_by_id(&s.table_id) else {
                    continue;
                };
                if t.value.status != TableStatus::Active {
                    continue;
                }
                let tier = st
                    .tenants
                    .get(&s.tenant_id)
                    .map(|t| t.tier)
                    .unwrap_or_default();
                placer.retarget(
                    Isolation::for_tenant(&s.tenant_id, tier),
                    st.table_shares(&s.table_id),
                );
                let route_key = keys.route(&s.tenant_id, &s.table_name, s.shard_id);
                match move_off(st, &mut placer, s, node, last_addr(st, &route_key, node)) {
                    Ok(moved) => {
                        tracing::info!(table = %s.table_name, shard = s.shard_id, from = %node,
                            primary = %moved.primary_node_id, replicas = ?moved.replicas,
                            epoch = moved.epoch, "moving shard off draining node");
                        let route = route_for(&moved, st.grpc_addr(&moved.primary_node_id));
                        plan.push(
                            Unit::default()
                                .unchanged(v)
                                .put(&v.key, &moved)
                                .put(&route_key, &route),
                        );
                    }
                    Err(why) => errors.entry(node.clone()).or_default().push(format!(
                        "{}/{} shard {}: {why}",
                        s.tenant_id, s.table_name, s.shard_id
                    )),
                }
            }
        }
        errors
    }
}

/// `node`'s API address: from its record, else (lease lapsed) from the shard's
/// route if it still names the node.
fn last_addr<'a>(st: &'a ClusterState, route_key: &str, node: &'a str) -> &'a str {
    match st.grpc_addr(node) {
        "" => st
            .routes
            .get(route_key)
            .filter(|r| r.value.primary_node_id == node)
            .map_or("", |r| r.value.primary_grpc_addr.as_str()),
        a => a,
    }
}

/// The shard's record after moving `node` (API address `node_addr`) out of it.
fn move_off(
    st: &ClusterState,
    placer: &mut Placer<'_>,
    s: &ShardRecord,
    node: &str,
    node_addr: &str,
) -> std::result::Result<ShardRecord, String> {
    let az_of = |id: &str| st.nodes.get(id).map(|n| n.value.az.clone());
    let node_az = az_of(node);
    let mut out = s.clone();
    if s.primary_node_id == node {
        let new_primary = if s.ha_mode.is_ha() {
            // Promote the best backup; a new backup takes the drained node's AZ.
            let backups: Vec<&str> = s.replicas.iter().map(String::as_str).collect();
            let primary = placer
                .best_of(&backups)
                .ok_or("no backup is eligible to take over as primary")?;
            let others: Vec<String> = s
                .replicas
                .iter()
                .filter(|r| **r != primary)
                .cloned()
                .collect();
            let exclude: HashSet<&str> = s.members().collect();
            let avoid: HashSet<String> = std::iter::once(primary.as_str())
                .chain(others.iter().map(String::as_str))
                .filter_map(az_of)
                .collect();
            let avoid: HashSet<&str> = avoid.iter().map(String::as_str).collect();
            let backup = placer
                .replacement(false, &exclude, node_az.as_deref(), &avoid)
                .ok_or("no eligible node for a new backup outside the other members' AZs")?;
            placer.remove(&primary, false);
            placer.add(&primary, true);
            placer.add(&backup, false);
            out.replicas = others.into_iter().chain(std::iter::once(backup)).collect();
            primary
        } else {
            let exclude = HashSet::from([node]);
            let owner = placer
                .replacement(true, &exclude, node_az.as_deref(), &HashSet::new())
                .ok_or("no eligible node to take the shard over")?;
            placer.add(&owner, true);
            owner
        };
        placer.remove(node, true);
        out.primary_node_id = new_primary;
        out.epoch += 1;
        out.state = ShardState::Moving;
        out.handoff_from = Some(node.to_owned());
        out.handoff_addr = Some(node_addr.to_owned()).filter(|a| !a.is_empty());
    } else {
        // A backup holds no data before M3 replication: swap it directly.
        let exclude: HashSet<&str> = s.members().collect();
        let avoid: HashSet<String> = s
            .members()
            .filter(|m| *m != node)
            .filter_map(az_of)
            .collect();
        let avoid: HashSet<&str> = avoid.iter().map(String::as_str).collect();
        let backup = placer
            .replacement(false, &exclude, node_az.as_deref(), &avoid)
            .ok_or("no eligible node for a new backup outside the other members' AZs")?;
        placer.remove(node, false);
        placer.add(&backup, false);
        for r in out.replicas.iter_mut().filter(|r| *r == node) {
            *r = backup.clone();
        }
    }
    Ok(out)
}
