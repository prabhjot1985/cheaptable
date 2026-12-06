//! Static shard configuration for M1 (no etcd yet; M2 replaces this with
//! `ShardAssignment`s from the control plane).
//!
//! ```json
//! { "tables": [ { "tenant_id": "t1", "table_id": "orders", "shard_count": 4,
//!                 "wal_sync": "fsync", "default_ttl_sec": 0, "epoch": 1 } ] }
//! ```

use std::time::Duration;

use serde::Deserialize;

/// When a Non-HA write is acknowledged (spec §3.1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalSync {
    /// After the owner's local `fdatasync` of the group-commit batch (default).
    #[default]
    Fsync,
    /// After the MemTable apply; the WAL is synced in the background.
    Buffered,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableConfig {
    /// Empty means any tenant may use the table (no proxy in front yet).
    #[serde(default)]
    pub tenant_id: String,
    pub table_id: String,
    pub shard_count: u32,
    /// Shards this node hosts; all of them when omitted.
    #[serde(default)]
    pub shards: Option<Vec<u32>>,
    #[serde(default)]
    pub wal_sync: WalSync,
    #[serde(default)]
    pub default_ttl_sec: u64,
    /// Overrides the node's idle-park timeout for this table's shards.
    #[serde(default)]
    pub idle_park_after_sec: Option<u64>,
    /// Shard epoch. Static in M1; the control plane bumps it on failover (M3).
    #[serde(default = "one")]
    pub epoch: u64,
}

fn one() -> u64 {
    1
}

impl TableConfig {
    pub fn default_ttl_ms(&self) -> u64 {
        self.default_ttl_sec.saturating_mul(1000)
    }

    pub fn idle_park_after(&self) -> Option<Duration> {
        self.idle_park_after_sec.map(Duration::from_secs)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaticConfig {
    pub tables: Vec<TableConfig>,
}

impl StaticConfig {
    pub fn from_json(s: &str) -> anyhow::Result<Self> {
        let c: StaticConfig = serde_json::from_str(s)?;
        c.validate()?;
        Ok(c)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        let mut ids = std::collections::BTreeSet::new();
        for t in &self.tables {
            anyhow::ensure!(!t.table_id.is_empty(), "table_id must not be empty");
            anyhow::ensure!(
                !t.table_id.contains('/') && !t.tenant_id.contains('/'),
                "table_id and tenant_id must not contain '/'"
            );
            anyhow::ensure!(ids.insert(&t.table_id), "duplicate table {}", t.table_id);
            cheaptable_core::shard::split_ranges(t.shard_count)?;
            anyhow::ensure!(t.epoch > 0, "table {}: epoch must be >= 1", t.table_id);
            for s in t.shards.iter().flatten() {
                anyhow::ensure!(
                    *s < t.shard_count,
                    "table {}: shard {s} out of range",
                    t.table_id
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_validates() {
        let c = StaticConfig::from_json(
            r#"{"tables":[{"table_id":"a","shard_count":2,"wal_sync":"buffered"}]}"#,
        )
        .unwrap();
        assert_eq!(c.tables[0].wal_sync, WalSync::Buffered);
        assert_eq!(c.tables[0].epoch, 1);
        assert!(
            StaticConfig::from_json(r#"{"tables":[{"table_id":"a","shard_count":0}]}"#).is_err()
        );
        assert!(
            StaticConfig::from_json(
                r#"{"tables":[{"table_id":"a","shard_count":2,"shards":[2]}]}"#
            )
            .is_err()
        );
        assert!(
            StaticConfig::from_json(r#"{"tables":[{"table_id":"a","shard_count":1,"x":1}]}"#)
                .is_err()
        );
    }
}
