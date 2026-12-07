//! `cheaptable-node` — Partition Node (spec §1, §4.3, §7.1).
//!
//! Each hosted shard runs the WAL → MemTable → S3 pipeline in [`shard`] behind
//! the `DataPlane` gRPC service in [`service`]. Shards come either from a static
//! [`config::StaticConfig`] (single node, M1) or from the control plane through
//! etcd ([`cluster`], M2).
//!
//! TODO(M3): ReplicationService (Primary fan-out, Backup sink, fencing).
//! TODO(M4): mTLS, REST alongside gRPC, TenantContext auth, WFQ.

pub mod cluster;
pub mod config;
pub mod error;
pub mod node;
pub mod node_control;
pub mod ops;
pub mod server;
pub mod service;
pub mod shard;

pub use cluster::{ClusterAgent, ClusterConfig};
pub use config::{StaticConfig, TableConfig, WalSync};
pub use error::{NodeError, Result};
pub use node::{Node, NodeOptions, ShardParams};
