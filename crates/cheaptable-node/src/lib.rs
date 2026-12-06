//! `cheaptable-node` — Partition Node (spec §1, §4.3, §7.1).
//!
//! M1: single-node Non-HA owner. Shards come from a [`config::StaticConfig`]; each
//! runs the WAL → MemTable → S3 pipeline in [`shard`] behind the `DataPlane` gRPC
//! service in [`service`].
//!
//! TODO(M2): shard assignments from etcd instead of a static config.
//! TODO(M3): ReplicationService (Primary fan-out, Backup sink, fencing).
//! TODO(M4): mTLS, REST alongside gRPC, TenantContext auth, WFQ.

pub mod config;
pub mod error;
pub mod node;
pub mod ops;
pub mod server;
pub mod service;
pub mod shard;

pub use config::{StaticConfig, TableConfig, WalSync};
pub use error::{NodeError, Result};
pub use node::{Node, NodeOptions};
