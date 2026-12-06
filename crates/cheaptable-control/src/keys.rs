//! `etcd` keyspace layout under `/cheaptable/v1/` (spec §5.1).

pub const ROOT: &str = "/cheaptable/v1";

pub fn leader() -> String {
    format!("{ROOT}/control/leader")
}
pub fn node(node_id: &str) -> String {
    format!("{ROOT}/nodes/{node_id}")
}
pub fn tenant(tenant_id: &str) -> String {
    format!("{ROOT}/tenants/{tenant_id}")
}
pub fn table(tenant_id: &str, table_name: &str) -> String {
    format!("{ROOT}/tables/{tenant_id}/{table_name}")
}
pub fn backup(tenant_id: &str, table_id: &str, backup_id: &str) -> String {
    format!("{ROOT}/backups/{tenant_id}/{table_id}/{backup_id}")
}
pub fn shard(table_id: &str, shard_id: u32) -> String {
    format!("{ROOT}/shards/{table_id}/{shard_id}")
}
pub fn routing(tenant_id: &str, table_name: &str, shard_id: u32) -> String {
    format!("{ROOT}/routing/{tenant_id}/{table_name}/{shard_id}")
}
