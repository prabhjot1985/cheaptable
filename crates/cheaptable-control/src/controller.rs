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
//! * **`ACTIVE`**: a `MOVING` shard (forced drain) becomes `ACTIVE` once its
//!   previous primary (`handoff_from`) withdrew its report (flushed to S3) or is
//!   gone; shard settings follow the table (`UpdateTable`); routing entries are
//!   repaired (e.g. a restarted node's new address; a primary whose lease
//!   lapsed keeps its last address, as it may still be serving).
//! * **HA failover** (spec §6.3): an `ACTIVE` HA shard whose primary's node is
//!   down (lease expired), whose primary reopened and reports `NEEDS_EPOCH`, or
//!   whose primary is force-drained goes `FENCING` at epoch + 1. Every member
//!   then serves as a backup at that epoch, and the controller fences each one
//!   (`Replication.FenceAndQueryTail`, over its `wal_addr`). Once a majority
//!   answered and `failover_lease_wait` (> the nodes' read lease) passed since
//!   the last answer, the live member with the longest log of some majority
//!   (by (last epoch, last lsn)) becomes primary, the others backups, `ACTIVE`.
//! * **Healing**: a backup whose node has been down for `heal_grace` is
//!   replaced; the new backup copies the log from the primary.
//! * **Drains** (graceful): for a primary shard on a draining node nothing is
//!   written until the node confirmed over its API port that it stopped serving
//!   the shard and flushed it to S3 (`NodeControl.ReleaseShards`, one step on
//!   the node); then one txn moves it (epoch + 1, new primary, `ACTIVE`, route).
//!   A node that cannot confirm (unreachable, flush failing) keeps the shard,
//!   and `DrainNode` reports why. An HA primary hands over to a backup and a new
//!   backup joins in the drained node's AZ; a Non-HA owner hands over to another
//!   node (preferably in the same AZ); a backup is swapped directly (the new
//!   one copies the log from the primary).
//! * **Forced drains** of an HA primary fail over (above). A Non-HA owner moves
//!   without the confirmation (`MOVING` until the old primary withdrew its
//!   report or is gone): what it had not flushed is lost.
//!   TODO(valkvork): stop the old node's instance first.
//!
//! Every write is a fenced etcd txn (see [`Fence`]) guarded by the `ModRevision`
//! of what it read; a shard and its routing entry always change in one txn.
//! Mutations, including reconciler passes, run one at a time on the leader.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cheaptable_core::shard::{partition_hash, split_ranges};
use cheaptable_meta::{
    DrainRecord, Fence, GcRecord, JoiningBackup, LeaderRecord, MAX_TXN_OPS, MetaStore, Quotas,
    ReportState, ShardRecord, ShardState, TableRecord, TableStatus, TenantRecord, Versioned,
    encode, now_ms,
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
    /// How long a node keeps a released shard closed while still assigned it
    /// (`ReleaseShardsRequest.hold_ms`). The move is committed within half of it.
    pub release_hold: Duration,
    /// Wait this long before asking a node that failed to release again.
    pub release_retry: Duration,
    /// Deadline of one `Replication.FenceAndQueryTail` call (connect + fence).
    pub fence_timeout: Duration,
    /// Wait this long before fencing a member that did not answer again.
    pub fence_retry: Duration,
    /// After the last fence answer, wait this long before promoting: longer
    /// than the nodes' read lease, so the old primary stopped serving reads.
    pub failover_lease_wait: Duration,
    /// Replace a backup whose node has been down this long.
    pub heal_grace: Duration,
    /// Opt-in: reopen a Non-HA shard from S3 on another node once its
    /// owner's node has been down this long. Writes the owner had not
    /// flushed to S3 are lost. `None` (default): wait for the node, or for
    /// a forced drain.
    pub non_ha_failover_after: Option<Duration>,
    /// Publish the proxy configuration for `valkv-apg` (etcd mode).
    pub apg: Option<crate::apg::ApgConfig>,
    /// Mutual TLS on the listener and to nodes; plain text when unset.
    pub tls: Option<Arc<cheaptable_net::InternalTls>>,
    /// The cluster's bucket, for `GetTenantUsage` (shard manifests) and
    /// backups. Without it those report no stored bytes / are unavailable.
    pub object_store: Option<Arc<dyn slatedb::object_store::ObjectStore>>,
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
            release_hold: Duration::from_secs(30),
            release_retry: Duration::from_secs(2),
            fence_timeout: Duration::from_secs(2),
            fence_retry: Duration::from_millis(200),
            failover_lease_wait: Duration::from_millis(600),
            heal_grace: Duration::from_secs(30),
            non_ha_failover_after: None,
            apg: None,
            tls: None,
            object_store: None,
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
pub(crate) struct Unit {
    guards: Vec<Guard>,
    writes: Vec<Write>,
}

impl Unit {
    pub(crate) fn absent(mut self, key: &str) -> Self {
        self.guards.push(Guard::Absent(key.to_owned()));
        self
    }
    pub(crate) fn unchanged<T>(mut self, v: &Versioned<T>) -> Self {
        self.guards
            .push(Guard::Unchanged(v.key.clone(), v.mod_revision));
        self
    }
    pub(crate) fn put<T: Serialize>(mut self, key: &str, value: &T) -> Self {
        self.writes.push(Write::Put(key.to_owned(), encode(value)));
        self
    }
    pub(crate) fn delete(mut self, key: &str) -> Self {
        self.writes.push(Write::Delete(key.to_owned()));
        self
    }
    pub(crate) fn delete_prefix(mut self, prefix: &str) -> Self {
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
    /// Releases this pass still cares about.
    awaiting: HashSet<ReleaseKey>,
    /// `Replication.FenceAndQueryTail` calls to start: (failover, node, address).
    fence_calls: Vec<(FenceKey, String, String)>,
    /// Failovers this pass still cares about.
    fencing: HashSet<FenceKey>,
    /// Backups seen down this pass: (table_id, shard_id, node).
    down: HashSet<(String, u32, String)>,
}

/// A failover: (table_id, shard_id, the new epoch being fenced).
type FenceKey = (String, u32, u64);

/// One member's answer to a failover's fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FenceCall {
    InFlight,
    /// Fenced at the new epoch; its log ends at `tail` = (last epoch, last lsn).
    Fenced {
        at: Instant,
        tail: (u64, u64),
    },
    Failed {
        at: Instant,
    },
}

/// A primary being drained: (node, table_id, shard_id, current epoch).
type ReleaseKey = (String, String, u32, u64);

#[derive(Debug, Clone, PartialEq, Eq)]
enum Release {
    InFlight,
    /// The node stopped serving the shard and flushed it to S3. The move must
    /// be committed before `asked + release_hold / 2`.
    Released {
        asked: Instant,
    },
    /// The node refused, failed to flush (and kept serving), or was unreachable.
    Failed {
        at: Instant,
        error: String,
    },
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
    pub(crate) lock: tokio::sync::Mutex<()>,
    kick: Notify,
    apg_kick: Notify,
    /// Last pass's reasons why shards could not leave draining nodes.
    drain_errors: Mutex<HashMap<String, Vec<String>>>,
    /// `NodeControl.ReleaseShards` calls of graceful drains. In memory: a new
    /// leader asks again (the call is idempotent).
    releases: Mutex<HashMap<ReleaseKey, Release>>,
    /// Fence calls of `FENCING` shards, by failover then node. In memory: a
    /// new leader fences again (the call is idempotent).
    fences: Mutex<HashMap<FenceKey, HashMap<String, FenceCall>>>,
    /// Since when each backup's node has been seen down.
    down_since: Mutex<HashMap<(String, u32, String), Instant>>,
}

impl Controller {
    pub fn new(meta: MetaStore, cfg: ControllerConfig) -> Arc<Self> {
        Arc::new(Self {
            meta,
            cfg,
            leader: watch::Sender::new(None),
            lock: tokio::sync::Mutex::new(()),
            kick: Notify::new(),
            apg_kick: Notify::new(),
            drain_errors: Mutex::new(HashMap::new()),
            releases: Mutex::new(HashMap::new()),
            fences: Mutex::new(HashMap::new()),
            down_since: Mutex::new(HashMap::new()),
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

    /// Asks the proxy-configuration publisher to run now.
    pub fn kick_apg(&self) {
        self.apg_kick.notify_one();
    }

    pub(crate) async fn apg_kicked(&self) {
        self.apg_kick.notified().await
    }

    pub(crate) fn fence(&self) -> Result<Fence> {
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

    pub(crate) async fn commit(&self, fence: &Fence, units: Vec<Unit>) -> Result<Option<i64>> {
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
    pub(crate) async fn lost_or_conflict(&self, fence: &Fence) -> ControlError {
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
                    flushed_lsn: 0,
                    wal_sync: table.wal_sync(),
                    default_ttl_sec: table.default_ttl_sec,
                    idle_park_after_seconds: table.idle_park_after_seconds,
                    max_memtable_bytes: tenant
                        .quotas
                        .max_memtable_bytes
                        .or(self.cfg.default_quotas.max_memtable_bytes),
                    max_cache_bytes: tenant
                        .quotas
                        .max_cache_bytes
                        .or(self.cfg.default_quotas.max_cache_bytes),
                    failover_to: None,
                    joining: None,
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
        force: bool,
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
            match st.drains.get(node_id) {
                None => {
                    let rec = DrainRecord {
                        node_id: node_id.to_owned(),
                        requested_at_ms: now_ms(),
                        force,
                    };
                    self.commit(&fence, vec![Unit::default().absent(&key).put(&key, &rec)])
                        .await?;
                    tracing::info!(node = %node_id, shards = held, force, "draining node");
                }
                Some(v) if force && !v.value.force => {
                    let mut rec = v.value.clone();
                    rec.force = true;
                    self.commit(&fence, vec![Unit::default().unchanged(v).put(&key, &rec)])
                        .await?;
                    tracing::warn!(node = %node_id, shards = held, "drain forced");
                }
                Some(_) => {}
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

    /// `ForceFailover`: starts a failover of HA shard `(table_id, shard_id)`
    /// toward `target` (a backup; empty: the first live one) and waits up to
    /// `timeout` for the shard to be `ACTIVE` at the new epoch.
    pub async fn force_failover(
        &self,
        table_id: &str,
        shard_id: u32,
        target: &str,
        timeout: Duration,
    ) -> Result<pb::ForceFailoverResponse> {
        let key = self.meta.keys().shard(table_id, shard_id);
        let epoch = {
            let fence = self.fence()?;
            let _g = self.lock.lock().await;
            let st = ClusterState::load(&self.meta).await?;
            let v = st
                .shards
                .get(table_id)
                .and_then(|m| m.get(&shard_id))
                .ok_or_else(|| ControlError::ShardNotFound(format!("{table_id}/{shard_id}")))?;
            let s = &v.value;
            if !s.ha_mode.is_ha() {
                return Err(ControlError::Precondition(
                    "not an HA shard: move it with DrainNode".into(),
                ));
            }
            if s.state != ShardState::Active {
                return Err(ControlError::Precondition(format!(
                    "shard is {:?}, not ACTIVE",
                    s.state
                )));
            }
            let target = if target.is_empty() {
                s.replicas
                    .iter()
                    .find(|r| st.is_alive(r))
                    .cloned()
                    .ok_or_else(|| ControlError::Precondition("no backup is up".into()))?
            } else if s.replicas.iter().any(|r| r == target) {
                if !st.is_alive(target) {
                    return Err(ControlError::Precondition(format!("node {target} is down")));
                }
                target.to_owned()
            } else {
                return Err(ControlError::Invalid(format!(
                    "node {target} is not a backup of this shard"
                )));
            };
            let mut n = s.clone();
            n.epoch += 1;
            n.state = ShardState::Fencing;
            n.handoff_from = None;
            n.joining = None;
            n.failover_to = Some(target.clone());
            let route_key = self
                .meta
                .keys()
                .route(&s.tenant_id, &s.table_name, shard_id);
            let route = route_for(&n, last_addr(&st, &route_key, &s.primary_node_id));
            self.commit(
                &fence,
                vec![
                    Unit::default()
                        .unchanged(v)
                        .put(&v.key, &n)
                        .put(&route_key, &route),
                ],
            )
            .await?;
            tracing::warn!(table = %s.table_name, shard = shard_id, primary = %s.primary_node_id,
                %target, epoch = n.epoch, "forced failover: fencing the shard's log");
            n.epoch
        };
        self.kick();
        let deadline = Instant::now() + timeout;
        loop {
            let s = self.meta.get::<ShardRecord>(&key).await?;
            let done = s
                .as_ref()
                .is_some_and(|s| s.value.epoch >= epoch && s.value.state == ShardState::Active);
            if done || Instant::now() >= deadline {
                return Ok(pb::ForceFailoverResponse {
                    epoch,
                    primary_node_id: s
                        .filter(|_| done)
                        .map(|s| s.value.primary_node_id)
                        .unwrap_or_default(),
                    complete: done,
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
        self.start_fences(&mut plan);
        self.down_since
            .lock()
            .unwrap()
            .retain(|k, _| plan.down.contains(k));
        if !plan.units.is_empty() {
            self.commit(&fence, plan.units).await?;
        }
        Ok(())
    }

    /// Starts the pass's `ReleaseShards` calls; forgets calls no drain waits for.
    fn start_releases(self: &Arc<Self>, plan: &Plan) {
        let mut releases = self.releases.lock().unwrap();
        releases.retain(|k, _| plan.awaiting.contains(k));
        for ((node, addr), shards) in &plan.releases {
            for r in shards {
                releases.insert(
                    (
                        node.clone(),
                        r.table_id.clone(),
                        r.shard_id,
                        r.new_epoch - 1,
                    ),
                    Release::InFlight,
                );
            }
            let c = Arc::clone(self);
            let (node, addr, shards) = (node.clone(), addr.clone(), shards.clone());
            tokio::spawn(async move {
                let asked = Instant::now();
                let outcome = c.release_on(&node, &addr, &shards).await;
                let mut releases = c.releases.lock().unwrap();
                for r in &shards {
                    let key = (
                        node.clone(),
                        r.table_id.clone(),
                        r.shard_id,
                        r.new_epoch - 1,
                    );
                    let Some(v) = releases.get_mut(&key) else {
                        continue;
                    };
                    *v = match outcome.get(&(r.table_id.clone(), r.shard_id)) {
                        Some(Ok(())) => Release::Released { asked },
                        Some(Err(e)) => Release::Failed {
                            at: Instant::now(),
                            error: e.clone(),
                        },
                        None => Release::Failed {
                            at: Instant::now(),
                            error: "no answer for this shard".into(),
                        },
                    };
                }
                drop(releases);
                c.kick();
            });
        }
    }

    /// Asks `node` to stop serving `shards` and flush them to S3, each as one
    /// step: a shard whose flush fails stays served and comes back as an error.
    async fn release_on(
        &self,
        node: &str,
        addr: &str,
        shards: &[pb::ShardRelease],
    ) -> HashMap<(String, u32), std::result::Result<(), String>> {
        tracing::info!(%node, %addr, shards = shards.len(), "asking node to release shards");
        let call = async {
            let ch = cheaptable_net::endpoint(addr, self.cfg.tls.as_deref())
                .map_err(|e| e.to_string())?
                .connect_timeout(Duration::from_secs(2))
                .timeout(self.cfg.release_timeout)
                .connect()
                .await
                .map_err(|e| format!("unreachable: {e}"))?;
            pb::node_control_client::NodeControlClient::new(ch)
                .release_shards(pb::ReleaseShardsRequest {
                    node_id: node.to_owned(),
                    shards: shards.to_vec(),
                    hold_ms: self.cfg.release_hold.as_millis() as u64,
                })
                .await
                .map(tonic::Response::into_inner)
                .map_err(|s| s.message().to_owned())
        };
        let res = match tokio::time::timeout(self.cfg.release_timeout, call).await {
            Ok(r) => r,
            Err(_) => Err("did not answer in time".to_owned()),
        };
        match res {
            Ok(resp) => resp
                .results
                .into_iter()
                .map(|r| {
                    let out = if r.released {
                        tracing::info!(%node, table = %r.table_id, shard = r.shard_id,
                            "node released the shard (flushed to S3, no longer serving it)");
                        Ok(())
                    } else {
                        tracing::warn!(%node, table = %r.table_id, shard = r.shard_id, error = %r.error,
                            "node could not release the shard; it keeps serving it");
                        Err(r.error)
                    };
                    ((r.table_id, r.shard_id), out)
                })
                .collect(),
            Err(e) => {
                tracing::warn!(%node, %addr, error = %e, "release call failed");
                shards
                    .iter()
                    .map(|r| ((r.table_id.clone(), r.shard_id), Err(e.clone())))
                    .collect()
            }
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
        let mut placer = None;
        for v in st.table_shards(&tr.table_id) {
            let route_key = keys.route(&tr.tenant_id, &tr.table_name, v.value.shard_id);
            if v.value.ha_mode.is_ha() {
                match v.value.state {
                    ShardState::Fencing => {
                        if self.plan_fencing(st, v, &route_key, plan) {
                            continue;
                        }
                    }
                    ShardState::Active => {
                        if let Some(why) = failover_reason(st, &v.value) {
                            self.start_failover(st, v, &why, &route_key, plan);
                            continue;
                        }
                        if v.value.joining.is_some() {
                            if self.plan_join(st, v, plan) {
                                continue;
                            }
                        } else if self.plan_heal(st, v, &mut placer, plan) {
                            continue;
                        }
                    }
                    _ => {}
                }
            } else if v.value.state == ShardState::Active
                && self.plan_non_ha_failover(st, v, &route_key, &mut placer, plan)
            {
                continue;
            }
            let mut s = v.value.clone();
            s.default_ttl_sec = tr.default_ttl_sec;
            s.idle_park_after_seconds = tr.idle_park_after_seconds;
            s.max_memtable_bytes = st
                .tenants
                .get(&tr.tenant_id)
                .and_then(|t| t.quotas.max_memtable_bytes)
                .or(self.cfg.default_quotas.max_memtable_bytes);
            s.max_cache_bytes = st
                .tenants
                .get(&tr.tenant_id)
                .and_then(|t| t.quotas.max_cache_bytes)
                .or(self.cfg.default_quotas.max_cache_bytes);
            if s.state == ShardState::Creating {
                s.state = ShardState::Active;
            }
            if s.state == ShardState::Moving
                && s.handoff_from
                    .as_deref()
                    .is_none_or(|h| !st.holds(h, &s.table_id, s.shard_id))
            {
                tracing::info!(table = %tr.table_name, shard = s.shard_id, epoch = s.epoch,
                    from = ?s.handoff_from, to = %s.primary_node_id, "shard handoff complete");
                s.state = ShardState::Active;
                s.handoff_from = None;
            }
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

    // ---- HA failover (spec §6.3) ----

    /// Starts a failover of HA shard `v`: epoch + 1, `FENCING`. Each member
    /// then serves as a backup at the new epoch, so the old primary stops
    /// writing even if its node is fine; the route keeps the last address.
    fn start_failover(
        &self,
        st: &ClusterState,
        v: &Versioned<ShardRecord>,
        why: &str,
        route_key: &str,
        plan: &mut Plan,
    ) {
        if plan.touched.contains(&v.key) {
            return;
        }
        let mut s = v.value.clone();
        s.epoch += 1;
        s.state = ShardState::Fencing;
        s.handoff_from = None;
        // A joining backup is not fenced; healing adds one again later.
        s.joining = None;
        tracing::warn!(table = %s.table_name, shard = s.shard_id, primary = %s.primary_node_id,
            epoch = s.epoch, %why, "failover: fencing the shard's log");
        let route = route_for(&s, last_addr(st, route_key, &s.primary_node_id));
        plan.push(
            Unit::default()
                .unchanged(v)
                .put(&v.key, &s)
                .put(route_key, &route),
        );
    }

    /// Drives a `FENCING` shard: fences its members at the new epoch
    /// (`Replication.FenceAndQueryTail`) and, once a majority answered and the
    /// old primary's read lease ran out, promotes the member with the longest
    /// log. Returns whether it planned the promotion.
    ///
    /// Why this loses no acknowledged write: a write is acked once it is on the
    /// primary and one backup, i.e. on a majority of the three members. Any
    /// majority of fenced members therefore holds every acked write in its
    /// longest log (compared by (last epoch, last lsn), as in Raft), and once
    /// fenced, no majority is left to ack writes at the old epoch.
    fn plan_fencing(
        &self,
        st: &ClusterState,
        v: &Versioned<ShardRecord>,
        route_key: &str,
        plan: &mut Plan,
    ) -> bool {
        let s = &v.value;
        let key: FenceKey = (s.table_id.clone(), s.shard_id, s.epoch);
        plan.fencing.insert(key.clone());
        let members = s.log_members();
        let calls = self
            .fences
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        let mut answers: Vec<(&str, (u64, u64), Instant)> = vec![];
        for &m in &members {
            match calls.get(m) {
                Some(FenceCall::Fenced { at, tail }) => answers.push((m, *tail, *at)),
                Some(FenceCall::InFlight) => {}
                Some(FenceCall::Failed { at }) if at.elapsed() < self.cfg.fence_retry => {}
                _ => {
                    let addr = fence_addr(st, route_key, m);
                    if !addr.is_empty() {
                        plan.fence_calls
                            .push((key.clone(), m.to_owned(), addr.to_owned()));
                    }
                }
            }
        }
        let majority = members.len() / 2 + 1;
        if answers.len() < majority || plan.touched.contains(&v.key) {
            return false;
        }
        // The old primary serves reads while a backup confirmed it within its
        // read lease; fenced backups confirm no more.
        let last = answers
            .iter()
            .map(|a| a.2)
            .max()
            .expect("a majority answered");
        if last.elapsed() < self.cfg.failover_lease_wait {
            return false;
        }
        let forced = |n: &str| st.drains.get(n).is_some_and(|d| d.value.force);
        // On equal logs: the operator's choice (ForceFailover), else the old
        // primary, else a node that is not draining.
        let rank = |n: &str, tail: (u64, u64)| {
            (
                tail,
                s.failover_to.as_deref() == Some(n),
                n == s.primary_node_id,
                !st.is_draining(n),
            )
        };
        let winner = answers
            .iter()
            // Promotable only if its log is the longest of some majority.
            .filter(|(n, tail, _)| {
                st.is_alive(n)
                    && !forced(n)
                    && answers.iter().filter(|a| a.1 <= *tail).count() >= majority
            })
            .max_by_key(|(n, tail, _)| rank(n, *tail));
        let Some(&(winner, tail, _)) = winner else {
            tracing::debug!(table = %s.table_name, shard = s.shard_id, answers = ?answers,
                "failover: no member can be promoted yet");
            return false;
        };
        let mut n = s.clone();
        n.primary_node_id = winner.to_owned();
        n.replicas = members
            .iter()
            .filter(|m| **m != winner)
            .map(|m| (*m).to_owned())
            .collect();
        n.state = ShardState::Active;
        n.handoff_from = None;
        n.failover_to = None;
        n.joining = None;
        tracing::info!(table = %s.table_name, shard = s.shard_id, epoch = s.epoch,
            primary = %winner, last_epoch = tail.0, last_lsn = tail.1,
            replicas = ?n.replicas, "failover: promoting");
        let route = route_for(&n, st.grpc_addr(winner));
        plan.push(
            Unit::default()
                .unchanged(v)
                .put(&v.key, &n)
                .put(route_key, &route),
        );
        true
    }

    /// Starts the pass's fence calls; forgets failovers no shard is in.
    fn start_fences(self: &Arc<Self>, plan: &mut Plan) {
        let mut fences = self.fences.lock().unwrap();
        fences.retain(|k, _| plan.fencing.contains(k));
        for (key, node, addr) in std::mem::take(&mut plan.fence_calls) {
            fences
                .entry(key.clone())
                .or_default()
                .insert(node.clone(), FenceCall::InFlight);
            let c = Arc::clone(self);
            tokio::spawn(async move {
                let res = c.fence_on(&key, &node, &addr).await;
                let wait = match res {
                    Ok(_) => c.cfg.failover_lease_wait,
                    Err(_) => c.cfg.fence_retry,
                };
                if let Some(slot) = c
                    .fences
                    .lock()
                    .unwrap()
                    .get_mut(&key)
                    .and_then(|m| m.get_mut(&node))
                {
                    let at = Instant::now();
                    *slot = match res {
                        Ok(tail) => FenceCall::Fenced { at, tail },
                        Err(_) => FenceCall::Failed { at },
                    };
                }
                c.kick();
                // Look again once the lease wait (or the retry delay) is over.
                tokio::time::sleep(wait).await;
                c.kick();
            });
        }
    }

    /// Fences `node`'s copy of the shard at the failover's epoch; returns
    /// where its log ends.
    async fn fence_on(
        &self,
        key: &FenceKey,
        node: &str,
        addr: &str,
    ) -> std::result::Result<(u64, u64), String> {
        let (table_id, shard_id, epoch) = key;
        let call = async {
            let ch = cheaptable_net::endpoint(addr, self.cfg.tls.as_deref())
                .map_err(|e| e.to_string())?
                .connect_timeout(self.cfg.fence_timeout)
                .timeout(self.cfg.fence_timeout)
                .connect()
                .await
                .map_err(|e| format!("unreachable: {e}"))?;
            pb::replication_client::ReplicationClient::new(ch)
                .fence_and_query_tail(pb::FenceRequest {
                    table_id: table_id.clone(),
                    shard_id: *shard_id,
                    new_epoch: *epoch,
                    node_id: node.to_owned(),
                })
                .await
                .map(tonic::Response::into_inner)
                .map_err(|s| s.message().to_owned())
        };
        let res = match tokio::time::timeout(self.cfg.fence_timeout, call).await {
            Ok(r) => r,
            Err(_) => Err("did not answer in time".to_owned()),
        };
        match res {
            Ok(r) => {
                tracing::info!(%node, table = %table_id, shard = shard_id, epoch,
                    last_epoch = r.last_epoch, last_lsn = r.last_fsynced_lsn, "fenced");
                Ok((r.last_epoch, r.last_fsynced_lsn))
            }
            Err(e) => {
                tracing::debug!(%node, %addr, table = %table_id, shard = shard_id, epoch,
                    error = %e, "fence failed");
                Err(e)
            }
        }
    }

    /// Replaces a backup whose node has been down for `heal_grace`. Returns
    /// whether it planned the swap.
    ///
    /// TODO(valkvork): the new backup copies the log from the primary while the
    /// shard has one live backup fewer; add it first, then drop the dead one.
    fn plan_heal<'a>(
        &'a self,
        st: &ClusterState,
        v: &Versioned<ShardRecord>,
        placer: &mut Option<Placer<'a>>,
        plan: &mut Plan,
    ) -> bool {
        let s = &v.value;
        let mut dead = None;
        for r in &s.replicas {
            if st.is_alive(r) {
                continue;
            }
            let k = (s.table_id.clone(), s.shard_id, r.clone());
            plan.down.insert(k.clone());
            let since = *self
                .down_since
                .lock()
                .unwrap()
                .entry(k)
                .or_insert_with(Instant::now);
            if dead.is_none() && since.elapsed() >= self.cfg.heal_grace {
                dead = Some(r.as_str());
            }
        }
        let Some(dead) = dead else { return false };
        if plan.touched.contains(&v.key) {
            return false;
        }
        let placer = placer.get_or_insert_with(|| {
            Placer::new(
                st.node_loads(),
                Isolation::Shared,
                &self.cfg.policy,
                HashMap::new(),
            )
        });
        let tier = st
            .tenants
            .get(&s.tenant_id)
            .map(|t| t.tier)
            .unwrap_or_default();
        placer.retarget(
            Isolation::for_tenant(&s.tenant_id, tier),
            st.table_shares(&s.table_id),
        );
        match move_off(st, placer, s, dead) {
            Ok(n) => {
                tracing::info!(table = %s.table_name, shard = s.shard_id, %dead,
                    replicas = ?n.replicas, "healing: replacing a backup on a down node");
                plan.push(Unit::default().unchanged(v).put(&v.key, &n));
                true
            }
            Err(why) => {
                tracing::debug!(table = %s.table_name, shard = s.shard_id, %dead, %why,
                    "healing: no replacement for a backup on a down node");
                false
            }
        }
    }

    /// Opt-in Non-HA failover ([`ControllerConfig::non_ha_failover_after`]):
    /// a shard whose owner's node has been down that long moves to another
    /// node, as a forced drain would (`MOVING` at epoch + 1; the new owner
    /// opens from S3 and fences the old one there).
    fn plan_non_ha_failover<'a>(
        &'a self,
        st: &ClusterState,
        v: &Versioned<ShardRecord>,
        route_key: &str,
        placer: &mut Option<Placer<'a>>,
        plan: &mut Plan,
    ) -> bool {
        let Some(after) = self.cfg.non_ha_failover_after else {
            return false;
        };
        let s = &v.value;
        if st.is_alive(&s.primary_node_id) || plan.touched.contains(&v.key) {
            return false;
        }
        let k = (s.table_id.clone(), s.shard_id, s.primary_node_id.clone());
        plan.down.insert(k.clone());
        let since = *self
            .down_since
            .lock()
            .unwrap()
            .entry(k)
            .or_insert_with(Instant::now);
        if since.elapsed() < after {
            return false;
        }
        let placer = placer.get_or_insert_with(|| {
            Placer::new(
                st.node_loads(),
                Isolation::Shared,
                &self.cfg.policy,
                HashMap::new(),
            )
        });
        let tier = st
            .tenants
            .get(&s.tenant_id)
            .map(|t| t.tier)
            .unwrap_or_default();
        placer.retarget(
            Isolation::for_tenant(&s.tenant_id, tier),
            st.table_shares(&s.table_id),
        );
        match move_off(st, placer, s, &s.primary_node_id) {
            Ok(moved) => {
                tracing::warn!(table = %s.table_name, shard = s.shard_id, from = %s.primary_node_id,
                    to = %moved.primary_node_id, epoch = moved.epoch,
                    "Non-HA failover: the owner's node is down; reopening from S3 (unflushed writes are lost)");
                let route = route_for(&moved, st.grpc_addr(&moved.primary_node_id));
                plan.push(
                    Unit::default()
                        .unchanged(v)
                        .put(&v.key, &moved)
                        .put(route_key, &route),
                );
                true
            }
            Err(why) => {
                tracing::debug!(table = %s.table_name, shard = s.shard_id, %why,
                    "Non-HA failover: nowhere to move the shard");
                false
            }
        }
    }

    /// A backup is joining HA shard `v` (healing, a drained backup): once the
    /// primary reports it holds everything acknowledged, swap it in for the
    /// backup it replaces; if its node went down, give up on it (healing
    /// starts over). Returns whether it planned a change.
    fn plan_join(&self, st: &ClusterState, v: &Versioned<ShardRecord>, plan: &mut Plan) -> bool {
        let s = &v.value;
        let Some(j) = &s.joining else { return false };
        if plan.touched.contains(&v.key) {
            return false;
        }
        let caught_up = st
            .report(&s.primary_node_id, &s.table_id, s.shard_id)
            .is_some_and(|r| r.epoch == s.epoch && r.caught_up.contains(&j.node_id));
        let draining = st.drains.contains_key(&j.node_id);
        let mut n = s.clone();
        n.joining = None;
        if caught_up && !draining {
            match n.replicas.iter_mut().find(|r| **r == j.replaces) {
                Some(r) => *r = j.node_id.clone(),
                None => n.replicas.push(j.node_id.clone()),
            }
            tracing::info!(table = %s.table_name, shard = s.shard_id, new = %j.node_id,
                old = %j.replaces, "joining backup caught up; swapped in");
        } else if !st.is_alive(&j.node_id) || draining {
            tracing::warn!(table = %s.table_name, shard = s.shard_id, node = %j.node_id,
                "joining backup's node is down or draining; dropping it");
        } else {
            return false;
        }
        plan.push(Unit::default().unchanged(v).put(&v.key, &n));
        true
    }

    /// Moves shards off draining nodes. Returns, per node, why shards could not move.
    ///
    /// A graceful drain writes nothing about a primary shard until its node
    /// confirmed (`NodeControl.ReleaseShards`) that it stopped serving the shard
    /// and flushed it to S3; then the shard moves in one txn (epoch + 1, new
    /// primary, `ACTIVE`, route). A node that cannot release leaves the shard
    /// where it is, and the drain reports why. A forced drain moves without
    /// asking (`MOVING` until the node withdraws its report or is gone): writes
    /// the node has not flushed are lost.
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
        for (node, drain) in &st.drains {
            let force = drain.value.force;
            for v in st.all_shards() {
                let s = &v.value;
                let is_member = s.primary_node_id == *node || s.replicas.contains(node);
                if !is_member || s.state != ShardState::Active || plan.touched.contains(&v.key) {
                    continue;
                }
                // A backup of the shard is being replaced: wait for that.
                if s.joining.is_some() && s.primary_node_id != *node {
                    continue;
                }
                let Some(t) = st.table_by_id(&s.table_id) else {
                    continue;
                };
                if t.value.status != TableStatus::Active {
                    continue;
                }
                let what = format!("{}/{} shard {}", s.tenant_id, s.table_name, s.shard_id);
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
                if s.primary_node_id == *node && force && s.ha_mode.is_ha() {
                    // A backup takes over through a failover, which fences
                    // the old primary and loses no acknowledged write.
                    self.start_failover(st, v, "forced drain", &route_key, plan);
                    continue;
                }
                // Check there is somewhere to go before asking the node to stop.
                let mut moved = match move_off(st, &mut placer, s, node) {
                    Ok(m) => m,
                    Err(why) => {
                        errors
                            .entry(node.clone())
                            .or_default()
                            .push(format!("{what}: {why}"));
                        continue;
                    }
                };
                if s.primary_node_id == *node && !force {
                    match self.drain_release(st, s, node, &route_key, plan) {
                        Ok(true) => {
                            // Released: nothing to hand off, the new primary opens now.
                            moved.state = ShardState::Active;
                            moved.handoff_from = None;
                        }
                        Ok(false) => continue,
                        Err(why) => {
                            errors.entry(node.clone()).or_default().push(format!(
                                "{what}: node did not release it: {why} \
                                 (drain with force to move it without its writes not yet in S3)"
                            ));
                            continue;
                        }
                    }
                }
                tracing::info!(table = %s.table_name, shard = s.shard_id, from = %node,
                    primary = %moved.primary_node_id, replicas = ?moved.replicas,
                    epoch = moved.epoch, forced = force, "moving shard off draining node");
                let route = route_for(&moved, st.grpc_addr(&moved.primary_node_id));
                plan.push(
                    Unit::default()
                        .unchanged(v)
                        .put(&v.key, &moved)
                        .put(&route_key, &route),
                );
            }
        }
        errors
    }

    /// Where the graceful release of primary shard `s` on `node` stands:
    /// `Ok(true)` released (commit the move now), `Ok(false)` asked (wait),
    /// `Err` the node did not release it (asked again after `release_retry`).
    fn drain_release(
        &self,
        st: &ClusterState,
        s: &ShardRecord,
        node: &str,
        route_key: &str,
        plan: &mut Plan,
    ) -> std::result::Result<bool, String> {
        let key: ReleaseKey = (node.to_owned(), s.table_id.clone(), s.shard_id, s.epoch);
        plan.awaiting.insert(key.clone());
        let state = self.releases.lock().unwrap().get(&key).cloned();
        let result = match state {
            // Commit well inside the node's hold, so it cannot have reopened.
            Some(Release::Released { asked }) if asked.elapsed() < self.cfg.release_hold / 2 => {
                return Ok(true);
            }
            Some(Release::InFlight) => return Ok(false),
            Some(Release::Failed { at, error }) if at.elapsed() < self.cfg.release_retry => {
                return Err(error);
            }
            Some(Release::Failed { error, .. }) => Err(error),
            Some(Release::Released { .. }) | None => Ok(false),
        };
        let addr = last_addr(st, route_key, node);
        if addr.is_empty() {
            return Err("no known API address for the node".into());
        }
        plan.releases
            .entry((node.to_owned(), addr.to_owned()))
            .or_default()
            .push(pb::ShardRelease {
                table_id: s.table_id.clone(),
                shard_id: s.shard_id,
                new_epoch: s.epoch + 1,
            });
        result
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

/// Where to fence `node`: its replication address, else (lease lapsed) the
/// API address the shard's route still names (it serves replication too).
fn fence_addr<'a>(st: &'a ClusterState, route_key: &str, node: &'a str) -> &'a str {
    match st.nodes.get(node) {
        Some(n) if !n.value.wal_addr.is_empty() => &n.value.wal_addr,
        _ => last_addr(st, route_key, node),
    }
}

/// Why HA shard `s` (`ACTIVE`) needs a new primary, if it does.
fn failover_reason(st: &ClusterState, s: &ShardRecord) -> Option<String> {
    if !st.is_alive(&s.primary_node_id) {
        return Some("the primary's node is down".into());
    }
    match st.report(&s.primary_node_id, &s.table_id, s.shard_id) {
        Some(r) if r.epoch == s.epoch && r.state == ReportState::NeedsEpoch => {
            Some("the primary reopened and needs a new epoch".into())
        }
        _ => None,
    }
}

/// The shard's record after moving `node` out of it.
fn move_off(
    st: &ClusterState,
    placer: &mut Placer<'_>,
    s: &ShardRecord,
    node: &str,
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
        // At the new epoch the log restarts from the new primary; a backup
        // that was joining is dropped (healing adds one again).
        out.joining = None;
    } else {
        // The new backup joins first (a learner) and replaces this one once
        // it copied the log from the primary (plan_join).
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
        out.joining = Some(JoiningBackup {
            node_id: backup,
            replaces: node.to_owned(),
        });
    }
    Ok(out)
}
