//! Values stored under `/cheaptable/v1/` (spec §5.1), as JSON.
//!
//! JSON keeps the records readable with `etcdctl` and decodable by `valkv-apg`'s
//! generic etcd mode. Enums use the proto's `SCREAMING_SNAKE_CASE` names. Readers
//! ignore unknown fields so later milestones can add some without a migration.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DurabilityMode {
    HaMultiAz,
    NonHaSingleNode,
}

impl DurabilityMode {
    pub fn is_ha(self) -> bool {
        self == DurabilityMode::HaMultiAz
    }
}

/// When a Non-HA write is acknowledged (spec §3.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WalSync {
    #[default]
    Fsync,
    Buffered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BackupTier {
    #[default]
    StandardSnapshots,
    PremiumPitr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TableStatus {
    /// Shards placed; waiting for every node to report `READY`.
    Creating,
    /// Routing published; serving.
    Active,
    /// Routing withdrawn; nodes are releasing the shards.
    Deleting,
    /// Provisioning failed; being torn down like `Deleting`.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ShardState {
    Creating,
    Active,
    /// The primary changed; the new one opens once `handoff_from` released it.
    Moving,
    /// HA failover (spec §5.3): the epoch was raised; every member holds its
    /// WAL and serves nothing while the controller fences them and picks the
    /// member with the longest log as the new primary.
    Fencing,
    /// Every node must release the shard (table deleted or creation failed).
    Deleting,
}

impl ShardState {
    pub fn as_str(self) -> &'static str {
        match self {
            ShardState::Creating => "CREATING",
            ShardState::Active => "ACTIVE",
            ShardState::Moving => "MOVING",
            ShardState::Fencing => "FENCING",
            ShardState::Deleting => "DELETING",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum NodeState {
    #[default]
    Ready,
    /// Shutting down gracefully: flushing and releasing its shards.
    Stopping,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Pool {
    #[default]
    Shared,
    Dedicated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Role {
    Primary,
    Backup,
    NonHaOwner,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReportState {
    /// Serving (primary / owner) or accepting frames (backup).
    Ready,
    /// Could not open, or could not release; `error` says why. Retried.
    Failed,
    /// An HA primary that already opened at this epoch (it restarted or
    /// failed): it may not write new frames at it. The controller fails the
    /// shard over to a new epoch, with this node as a candidate.
    NeedsEpoch,
}

/// `control/leader/<lease>`: the elected `cheaptable-control`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderRecord {
    pub controller_id: String,
    /// Admin gRPC endpoint, e.g. `http://10.0.1.5:7300`.
    pub endpoint: String,
    pub started_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct NodeCapacity {
    pub nvme_total_bytes: u64,
    pub nvme_free_bytes: u64,
    pub max_shards: u32,
    pub max_primaries: u32,
}

/// `nodes/<node_id>`, under the node's lease: present iff the node is alive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRecord {
    pub node_id: String,
    pub az: String,
    /// DataPlane gRPC address the proxy dials, `host:port`.
    pub grpc_addr: String,
    /// Replication address (`Replication` gRPC), `host:port`.
    pub wal_addr: String,
    #[serde(default)]
    pub pool: Pool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedicated_tenant_id: Option<String>,
    #[serde(default)]
    pub state: NodeState,
    pub capacity: NodeCapacity,
    pub started_at_ms: i64,
    #[serde(default)]
    pub version: String,
}

/// `drains/<node_id>`: operator asked to move every shard off the node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainRecord {
    pub node_id: String,
    pub requested_at_ms: i64,
    /// Move shards without the node's confirmation that it flushed them: what
    /// it has not flushed to S3 is lost.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub force: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TenantTier {
    #[default]
    Shared,
    Dedicated,
}

/// Per-tenant limits (spec §8.3). Unset: no limit (or the controller's default
/// for the table and shard counts).
///
/// The rate limits are enforced at the proxy (`valkv-apg` plugins in the
/// tenant's workspace), split evenly across the proxy fleet; the memtable cap
/// on each partition node.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Quotas {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tables: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_shards: Option<u32>,
    /// Write requests per second (inserts, updates, merges, deletes, batches).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wcu: Option<u32>,
    /// Read requests per second (gets, queries).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rcu: Option<u32>,
    /// Request and response bytes per second.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes_per_sec: Option<u64>,
    /// Requests in flight at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_inflight: Option<u32>,
    /// Unflushed (MemTable) bytes the tenant may hold on one node; past it the
    /// node flushes the tenant's largest shard to S3 early.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memtable_bytes: Option<u64>,
    /// A block cache of this size of the tenant's own on each node, instead
    /// of the node's shared one (applies when a shard opens).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cache_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TenantStatus {
    #[default]
    Active,
    /// Every request through the proxy is refused (`403`); data is kept.
    Suspended,
}

/// Bearer tokens from the tenant's identity provider (spec §8.1), verified at
/// the proxy. The token's `role_claim` names its role: `readonly`, `readwrite`
/// or `admin`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JwtConfig {
    pub issuer: String,
    pub jwks_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub audiences: Vec<String>,
    #[serde(default = "default_role_claim")]
    pub role_claim: String,
}

fn default_role_claim() -> String {
    "ct_role".into()
}

/// `tenants/<tenant_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TenantRecord {
    pub tenant_id: String,
    #[serde(default)]
    pub tier: TenantTier,
    #[serde(default)]
    pub status: TenantStatus,
    #[serde(default)]
    pub quotas: Quotas,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kms_key_arn: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwt: Option<JwtConfig>,
    #[serde(default)]
    pub created_at_ms: i64,
    #[serde(default)]
    pub updated_at_ms: i64,
}

/// What a credential may do (spec §8.1 RBAC).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ApiRole {
    /// `GetEntity`, `Query`, `GetTable`, `ListTables`.
    ReadOnly,
    /// Read-only plus writes and batches.
    ReadWrite,
    /// Read-write plus table management.
    TenantAdmin,
}

impl ApiRole {
    /// The proxy-side group (and JWT role claim value) of the role.
    pub fn group(self) -> &'static str {
        match self {
            ApiRole::ReadOnly => "readonly",
            ApiRole::ReadWrite => "readwrite",
            ApiRole::TenantAdmin => "admin",
        }
    }

    pub const ALL: [ApiRole; 3] = [ApiRole::ReadOnly, ApiRole::ReadWrite, ApiRole::TenantAdmin];
}

/// `apikeys/<tenant_id>/<key_id>`: one API key, `ct_live_<key_id>_<secret>`.
/// Only the SHA-256 of the whole key is stored; the key is shown once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub tenant_id: String,
    pub key_id: String,
    pub role: ApiRole,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Lower-case hex SHA-256 of the whole key.
    pub key_sha256: String,
    pub created_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
}

/// `tables/<tenant_id>/<table_name>`: `TableMetadata`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRecord {
    pub tenant_id: String,
    pub table_name: String,
    pub table_id: String,
    pub durability_mode: DurabilityMode,
    /// Non-HA only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub non_ha_wal_sync: Option<WalSync>,
    #[serde(default)]
    pub backup_tier: BackupTier,
    pub pitr_retention_days: u32,
    pub shard_count: u32,
    pub status: TableStatus,
    pub s3_prefix: String,
    pub default_ttl_sec: u64,
    pub idle_park_after_seconds: u64,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    /// Why provisioning failed (`FAILED`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl TableRecord {
    pub fn wal_sync(&self) -> WalSync {
        self.non_ha_wal_sync.unwrap_or_default()
    }
}

/// `shards/<table_id>/<shard_id>`: the authoritative `ShardAssignment`.
///
/// Carries the table settings a node needs to open the shard, so a node watches
/// only `shards/`. The controller keeps them in step with the table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRecord {
    pub tenant_id: String,
    pub table_name: String,
    pub table_id: String,
    pub shard_id: u32,
    pub epoch: u64,
    pub hash_start: u64,
    /// Inclusive.
    pub hash_end: u64,
    pub ha_mode: DurabilityMode,
    /// Primary (HA) or owner (Non-HA).
    pub primary_node_id: String,
    /// HA backups, in AZs other than the primary's and each other's.
    #[serde(default)]
    pub replicas: Vec<String>,
    pub state: ShardState,
    /// While `MOVING` (forced drain): the previous primary. The new primary opens
    /// the shard only after this node withdrew its report (it flushed to S3 and
    /// closed the shard) or is gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_from: Option<String>,
    #[serde(default)]
    pub flushed_lsn: u64,
    #[serde(default)]
    pub wal_sync: WalSync,
    pub default_ttl_sec: u64,
    pub idle_park_after_seconds: u64,
    /// The tenant's per-node MemTable cap ([`Quotas::max_memtable_bytes`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memtable_bytes: Option<u64>,
    /// The tenant's own block cache size ([`Quotas::max_cache_bytes`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cache_bytes: Option<u64>,
    /// While `FENCING` after `ForceFailover`: the member the operator asked
    /// for. It is promoted if its log is as long as any other candidate's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failover_to: Option<String>,
    /// HA: a backup joining to replace `replaces` (healing, a drained
    /// backup). It copies the log as a learner: not counted for acks, the
    /// read lease or failovers, until it caught up (reports `READY` at the
    /// epoch) and the controller swaps it in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub joining: Option<JoiningBackup>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoiningBackup {
    pub node_id: String,
    pub replaces: String,
}

impl ShardRecord {
    /// `node_id`'s role in this shard, if any.
    pub fn role_of(&self, node_id: &str) -> Option<Role> {
        if self.primary_node_id == node_id {
            Some(if self.ha_mode.is_ha() {
                Role::Primary
            } else {
                Role::NonHaOwner
            })
        } else if self.replicas.iter().any(|r| r == node_id)
            || self.joining.as_ref().is_some_and(|j| j.node_id == node_id)
        {
            Some(Role::Backup)
        } else {
            None
        }
    }

    /// Primary and backups: the nodes whose WALs hold the shard's log (HA).
    pub fn log_members(&self) -> Vec<&str> {
        let mut out: Vec<&str> = vec![self.primary_node_id.as_str()];
        for r in &self.replicas {
            if !out.contains(&r.as_str()) {
                out.push(r);
            }
        }
        out
    }

    /// Every node that may hold state for this shard.
    pub fn members(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.primary_node_id.as_str())
            .chain(self.replicas.iter().map(String::as_str))
            .chain(self.handoff_from.as_deref())
            .chain(self.joining.as_ref().map(|j| j.node_id.as_str()))
    }
}

/// `routing/<tenant_id>/<table_name>/<shard_id>`: the lean entry `valkv-apg` watches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingEntry {
    pub table_id: String,
    pub shard_id: u32,
    pub hash_start: u64,
    pub hash_end: u64,
    pub epoch: u64,
    pub primary_node_id: String,
    /// Empty while the primary is down.
    pub primary_grpc_addr: String,
    pub state: ShardState,
}

/// `reports/<node_id>/<table_id>/<shard_id>`, under the node's lease: what the
/// node actually hosts. Gone when the node released the shard or died.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardReport {
    pub node_id: String,
    pub table_id: String,
    pub shard_id: u32,
    pub epoch: u64,
    pub role: Role,
    pub state: ReportState,
    #[serde(default)]
    pub applied_lsn: u64,
    /// HA primary: joining backups that hold everything acknowledged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub caught_up: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub updated_at_ms: i64,
}

/// `gc/<table_id>`: a deleted table's S3 prefix, for the M5 garbage collector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcRecord {
    pub tenant_id: String,
    pub table_name: String,
    pub table_id: String,
    pub s3_prefix: String,
    pub deleted_at_ms: i64,
    pub reason: String,
    /// Why provisioning failed, for a table that never became active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `compactors/shards/<table_id>/<shard_id>` and `compactors/gc/<table_id>`,
/// under the compactor's lease: the `cheaptable-compactor` working on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactorClaim {
    pub compactor_id: String,
    pub claimed_at_ms: i64,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard() -> ShardRecord {
        ShardRecord {
            tenant_id: "t".into(),
            table_name: "orders".into(),
            table_id: "tid".into(),
            shard_id: 0,
            epoch: 1,
            hash_start: 0,
            hash_end: u64::MAX,
            ha_mode: DurabilityMode::HaMultiAz,
            primary_node_id: "a".into(),
            replicas: vec!["b".into(), "c".into()],
            state: ShardState::Active,
            handoff_from: None,
            flushed_lsn: 0,
            wal_sync: WalSync::Fsync,
            default_ttl_sec: 0,
            idle_park_after_seconds: 300,
            max_memtable_bytes: None,
            max_cache_bytes: None,
            failover_to: None,
            joining: None,
        }
    }

    #[test]
    fn json_shape() {
        let s = shard();
        let j = serde_json::to_value(&s).unwrap();
        assert_eq!(j["ha_mode"], "HA_MULTI_AZ");
        assert_eq!(j["state"], "ACTIVE");
        assert_eq!(j["hash_end"], u64::MAX);
        assert!(j.get("handoff_from").is_none());
        let back: ShardRecord = serde_json::from_value(j).unwrap();
        assert_eq!(back, s);
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let t: TenantRecord = serde_json::from_str(
            r#"{"tenant_id":"t","future":1,"quotas":{"max_wcu":5,"max_iops":9}}"#,
        )
        .unwrap();
        assert_eq!(t.tier, TenantTier::Shared);
        assert_eq!(t.status, TenantStatus::Active);
        assert_eq!(t.quotas.max_wcu, Some(5));
        assert_eq!(t.quotas.max_tables, None);
    }

    #[test]
    fn roles() {
        let mut s = shard();
        assert_eq!(s.role_of("a"), Some(Role::Primary));
        assert_eq!(s.role_of("c"), Some(Role::Backup));
        assert_eq!(s.role_of("z"), None);
        s.ha_mode = DurabilityMode::NonHaSingleNode;
        s.replicas.clear();
        s.handoff_from = Some("z".into());
        assert_eq!(s.role_of("a"), Some(Role::NonHaOwner));
        assert_eq!(s.members().collect::<Vec<_>>(), vec!["a", "z"]);
    }
}
