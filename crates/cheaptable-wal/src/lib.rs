//! CheapTable hot-path WAL (spec §10.1), adapted from folio's
//! `WalrusJournal` / `WalrusUringJournal`.
//!
//! * [`frame`] – CTWL frame header + CRC32C encode/decode and torn-tail scan
//! * [`journal`] – group-commit journal trait and backends
//! * [`segment`] – pre-zeroed 64 MiB ring-buffer segment naming

pub mod frame;
pub mod journal;
pub mod segment;

pub use frame::{Frame, FrameFlags, FrameHeader};
pub use journal::{Journal, Lsn, WalError};
