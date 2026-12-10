//! Audit log (spec M5 task 3).
//!
//! Every change an operator or tenant makes through the control plane
//! (tables, tenants, API keys, drains, failovers, backups) emits one event on
//! the [`TARGET`] tracing target with who asked (`tenant`, `key_id`, `role`,
//! `actor`), what (`action`, `resource`) and how it ended (`outcome`, `error`).
//! The process log carries these events; with `--audit-log <path>` they are
//! also appended to that file as JSON lines ([`crate::init`]).

/// Tracing target of audit events.
pub const TARGET: &str = "audit";

/// Emits one audit event. `$outcome` is a `Result`; an error is logged with it.
///
/// ```ignore
/// audit!(&result, action = "CreateTable", resource = %name, tenant = %t);
/// ```
#[macro_export]
macro_rules! audit {
    ($outcome:expr, $($field:tt)*) => {{
        match $outcome {
            Ok(_) => ::tracing::info!(target: $crate::audit::TARGET, outcome = "ok", $($field)*),
            Err(e) => ::tracing::info!(target: $crate::audit::TARGET, outcome = "error",
                error = %e, $($field)*),
        }
    }};
}
