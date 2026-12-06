//! Core data model and codecs shared by every CheapTable component.
//!
//! * [`entity`] – entity model, typed properties and validation limits (FR-5.1)
//! * [`key`] – order-preserving `(PartitionKey, RowKey)` SlateDB key codec (spec §10.2)
//! * [`value`] – canonical binary entity value codec (spec §10.2)
//! * [`merge`] – `CheapTableMergeOperator` records, operand codec and merge function (spec §10.2)
//! * [`shard`] – `xxh3_64` contiguous hash-range shard router (spec §4.1)

mod codec;
pub mod entity;
pub mod error;
pub mod key;
pub mod merge;
pub mod shard;
pub mod value;

pub use error::{CoreError, Result};
