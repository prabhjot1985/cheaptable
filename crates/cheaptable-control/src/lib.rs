//! Control plane (spec §4.2, §5, §6): leader election, AZ-aware placement, the
//! table lifecycle (`CreateTable` saga, update, delete) and cluster operations
//! (`ListNodes`, `DrainNode`, `GetShardMap`), all against the etcd schema in
//! `cheaptable-meta`, plus HA failover (`FENCING` -> `FenceAndQueryTail` on a
//! majority -> promote the longest log -> `ACTIVE`) and replica healing.

pub mod apg;
pub mod audit;
pub mod controller;
pub mod error;
pub mod leader;
pub mod placement;
pub mod rest;
pub mod service;
pub mod spec;
pub mod state;
pub mod tenants;

pub use controller::{Controller, ControllerConfig};
pub use error::{ControlError, Result};
pub use leader::ControllerHandle;
