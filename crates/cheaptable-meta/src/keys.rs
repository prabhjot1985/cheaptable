//! `etcd` keyspace layout (spec §5.1).
//!
//! Every key lives under a root, `/cheaptable/v1` in production. Tests use a unique
//! root per run so they can share one etcd.
//!
//! | Key | Value | Lease |
//! | :--- | :--- | :--- |
//! | `control/leader/<lease>` | [`LeaderRecord`](crate::LeaderRecord) | controller's election lease |
//! | `nodes/<node_id>` | [`NodeRecord`](crate::NodeRecord) | node lease (3 s) |
//! | `drains/<node_id>` | [`DrainRecord`](crate::DrainRecord) | none: survives restarts |
//! | `tenants/<tenant_id>` | [`TenantRecord`](crate::TenantRecord) | none |
//! | `apikeys/<tenant_id>/<key_id>` | [`ApiKeyRecord`](crate::ApiKeyRecord) | none |
//! | `tables/<tenant_id>/<table_name>` | [`TableRecord`](crate::TableRecord) | none |
//! | `shards/<table_id>/<shard_id>` | [`ShardRecord`](crate::ShardRecord) | none |
//! | `routing/<tenant_id>/<table_name>/<shard_id>` | [`RoutingEntry`](crate::RoutingEntry) | none |
//! | `reports/<node_id>/<table_id>/<shard_id>` | [`ShardReport`](crate::ShardReport) | node lease |
//! | `gc/<table_id>` | [`GcRecord`](crate::GcRecord) | none |
//! | `compactors/shards/<table_id>/<shard_id>` | [`CompactorClaim`](crate::CompactorClaim) | compactor lease |
//! | `compactors/gc/<table_id>` | [`CompactorClaim`](crate::CompactorClaim) | compactor lease |
//!
//! Every prefix helper ends in `/`, so a prefix scan for table `a` never matches `ab`.

pub const DEFAULT_ROOT: &str = "/cheaptable/v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Keys {
    root: String,
}

impl Default for Keys {
    fn default() -> Self {
        Self::new(DEFAULT_ROOT)
    }
}

impl Keys {
    /// `root` without a trailing slash, e.g. `/cheaptable/v1`.
    pub fn new(root: impl Into<String>) -> Self {
        let mut root = root.into();
        while root.ends_with('/') {
            root.pop();
        }
        Self { root }
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    /// Everything this cluster stores, for a consistent snapshot.
    pub fn all(&self) -> String {
        format!("{}/", self.root)
    }

    /// etcd election name; the leader's key is `<name>/<lease id>`.
    pub fn leader_election(&self) -> String {
        format!("{}/control/leader", self.root)
    }

    pub fn nodes(&self) -> String {
        format!("{}/nodes/", self.root)
    }
    pub fn node(&self, node_id: &str) -> String {
        format!("{}/nodes/{node_id}", self.root)
    }

    pub fn drains(&self) -> String {
        format!("{}/drains/", self.root)
    }
    pub fn drain(&self, node_id: &str) -> String {
        format!("{}/drains/{node_id}", self.root)
    }

    pub fn tenants(&self) -> String {
        format!("{}/tenants/", self.root)
    }
    pub fn tenant(&self, tenant_id: &str) -> String {
        format!("{}/tenants/{tenant_id}", self.root)
    }

    pub fn api_keys(&self) -> String {
        format!("{}/apikeys/", self.root)
    }
    pub fn tenant_api_keys(&self, tenant_id: &str) -> String {
        format!("{}/apikeys/{tenant_id}/", self.root)
    }
    pub fn api_key(&self, tenant_id: &str, key_id: &str) -> String {
        format!("{}/apikeys/{tenant_id}/{key_id}", self.root)
    }

    pub fn tables(&self) -> String {
        format!("{}/tables/", self.root)
    }
    pub fn tenant_tables(&self, tenant_id: &str) -> String {
        format!("{}/tables/{tenant_id}/", self.root)
    }
    pub fn table(&self, tenant_id: &str, table_name: &str) -> String {
        format!("{}/tables/{tenant_id}/{table_name}", self.root)
    }

    pub fn shards(&self) -> String {
        format!("{}/shards/", self.root)
    }
    pub fn table_shards(&self, table_id: &str) -> String {
        format!("{}/shards/{table_id}/", self.root)
    }
    pub fn shard(&self, table_id: &str, shard_id: u32) -> String {
        format!("{}/shards/{table_id}/{shard_id}", self.root)
    }

    pub fn routing(&self) -> String {
        format!("{}/routing/", self.root)
    }
    pub fn table_routing(&self, tenant_id: &str, table_name: &str) -> String {
        format!("{}/routing/{tenant_id}/{table_name}/", self.root)
    }
    pub fn route(&self, tenant_id: &str, table_name: &str, shard_id: u32) -> String {
        format!("{}/routing/{tenant_id}/{table_name}/{shard_id}", self.root)
    }

    pub fn reports(&self) -> String {
        format!("{}/reports/", self.root)
    }
    pub fn node_reports(&self, node_id: &str) -> String {
        format!("{}/reports/{node_id}/", self.root)
    }
    pub fn report(&self, node_id: &str, table_id: &str, shard_id: u32) -> String {
        format!("{}/reports/{node_id}/{table_id}/{shard_id}", self.root)
    }

    pub fn gc_queue(&self) -> String {
        format!("{}/gc/", self.root)
    }
    pub fn gc(&self, table_id: &str) -> String {
        format!("{}/gc/{table_id}", self.root)
    }

    /// Which `cheaptable-compactor` maintains which shard, and which one
    /// deletes which table's S3 prefix.
    pub fn compactors(&self) -> String {
        format!("{}/compactors/", self.root)
    }
    pub fn compactor_shard(&self, table_id: &str, shard_id: u32) -> String {
        format!("{}/compactors/shards/{table_id}/{shard_id}", self.root)
    }
    pub fn compactor_gc(&self, table_id: &str) -> String {
        format!("{}/compactors/gc/{table_id}", self.root)
    }

    /// Post-MVP (M6); the keyspace stays empty until then.
    pub fn backup(&self, tenant_id: &str, table_id: &str, backup_id: &str) -> String {
        format!("{}/backups/{tenant_id}/{table_id}/{backup_id}", self.root)
    }

    /// Classifies a key under this root.
    pub fn kind(&self, key: &str) -> Option<KeyKind> {
        let rest = key.strip_prefix(&self.root)?.strip_prefix('/')?;
        let (head, _) = rest.split_once('/')?;
        Some(match head {
            "control" => KeyKind::Leader,
            "nodes" => KeyKind::Node,
            "drains" => KeyKind::Drain,
            "tenants" => KeyKind::Tenant,
            "apikeys" => KeyKind::ApiKey,
            "tables" => KeyKind::Table,
            "shards" => KeyKind::Shard,
            "routing" => KeyKind::Route,
            "reports" => KeyKind::Report,
            "gc" => KeyKind::Gc,
            "backups" => KeyKind::Backup,
            "compactors" => KeyKind::Compactor,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyKind {
    Leader,
    Node,
    Drain,
    Tenant,
    ApiKey,
    Table,
    Shard,
    Route,
    Report,
    Gc,
    Backup,
    Compactor,
}

/// Whether `s` can be one path segment of a key (ids, names).
pub fn valid_segment(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && s != "."
        && s != ".."
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout() {
        let k = Keys::new("/cheaptable/v1/");
        assert_eq!(k.root(), "/cheaptable/v1");
        assert_eq!(k.node("n1"), "/cheaptable/v1/nodes/n1");
        assert_eq!(k.table("t", "orders"), "/cheaptable/v1/tables/t/orders");
        assert_eq!(k.shard("tid", 3), "/cheaptable/v1/shards/tid/3");
        assert_eq!(
            k.route("t", "orders", 3),
            "/cheaptable/v1/routing/t/orders/3"
        );
        assert_eq!(k.table_routing("t", "a"), "/cheaptable/v1/routing/t/a/");
        assert!(
            !k.route("t", "ab", 0)
                .starts_with(&k.table_routing("t", "a"))
        );
        assert_eq!(k.report("n1", "tid", 0), "/cheaptable/v1/reports/n1/tid/0");
        assert_eq!(k.kind(&k.report("n", "t", 0)), Some(KeyKind::Report));
        assert_eq!(k.api_key("t", "k1"), "/cheaptable/v1/apikeys/t/k1");
        assert_eq!(k.kind(&k.api_key("t", "k1")), Some(KeyKind::ApiKey));
        assert_eq!(
            k.kind("/cheaptable/v1/control/leader/694d"),
            Some(KeyKind::Leader)
        );
        assert_eq!(
            k.compactor_shard("tid", 2),
            "/cheaptable/v1/compactors/shards/tid/2"
        );
        assert_eq!(k.kind(&k.compactor_gc("tid")), Some(KeyKind::Compactor));
        assert_eq!(k.kind("/other/v1/nodes/n"), None);
        assert_eq!(k.kind("/cheaptable/v1/nodes"), None);
    }

    #[test]
    fn segments() {
        assert!(valid_segment("node-1.us_west"));
        assert!(!valid_segment(""));
        assert!(!valid_segment("a/b"));
        assert!(!valid_segment(".."));
        assert!(!valid_segment(&"x".repeat(129)));
    }
}
