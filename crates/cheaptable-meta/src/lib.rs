//! CheapTable's cluster metadata in etcd (spec §5.1): the key layout, the JSON
//! records stored there, and typed reads, guarded transactions, leases and
//! watches. Shared by `cheaptable-control` (writes the desired state) and
//! `cheaptable-node` (registers itself, follows its shard assignments, reports
//! what it hosts).

pub mod keys;
pub mod records;
pub mod store;

pub use keys::{DEFAULT_ROOT, KeyKind, Keys, valid_segment};
pub use records::*;
pub use store::{
    Fence, MAX_TXN_OPS, MetaError, MetaStore, RawKv, Result, Snapshot, TxnBuilder, Versioned,
    Watch, WatchEvent, decode, encode,
};
