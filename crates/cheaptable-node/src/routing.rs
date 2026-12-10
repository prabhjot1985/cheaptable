//! Which hosted shard a data-plane request is for (spec §4.3, §7.1).
//!
//! Behind `valkv-apg` (shard-aware mode) the proxy hashes the PartitionKey
//! into the table's shard map and tells the node, in headers it sets itself
//! (any client copy is dropped), which shard and epoch it routed by:
//!
//! | Header | Value |
//! | :--- | :--- |
//! | `x-ct-shard` | `<table_id>:<shard_id>` |
//! | `x-ct-epoch` | the shard's epoch in the proxy's map |
//! | `x-ct-tenant` | the tenant of the proxy workspace the request came in on |
//!
//! Headers win over the route in a gRPC request body, which only direct
//! (internal) clients fill in. REST requests without headers are resolved
//! from the table name in the path and the PartitionKey.
//!
//! A node that does not serve the shard at that epoch refuses without acting
//! and says so with `x-ct-stale-epoch: <n>`: the proxy waits until its map
//! shows epoch `n` or later, then sends the request again to the new primary.
//! Answers without the header (an `If-Match` mismatch is also gRPC
//! `FAILED_PRECONDITION`) are never retried by the proxy.
//!
//! When the proxy's map is ahead of the node (the node was just promoted or
//! assigned the shard and is still opening it), the node waits up to
//! `route_wait` for the shard instead of refusing.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{NodeError, Result};
use crate::node::Node;
use crate::shard::Shard;

pub const SHARD_HEADER: &str = "x-ct-shard";
pub const EPOCH_HEADER: &str = "x-ct-epoch";
pub const TENANT_HEADER: &str = "x-ct-tenant";
/// The caller's role and API key id, set by the proxy (for logs, traces, metrics).
pub const ROLE_HEADER: &str = "x-ct-role";
pub const KEY_ID_HEADER: &str = "x-ct-key-id";
/// On a refusal: the epoch the caller should wait for before trying again.
pub const STALE_HEADER: &str = "x-ct-stale-epoch";
/// On a refusal: the epoch this node holds the shard at (0: not hosted).
pub const CURRENT_EPOCH_HEADER: &str = "x-ct-current-epoch";

/// A shard at an epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Target {
    pub table_id: String,
    pub shard_id: u32,
    /// 0: whatever epoch the node holds (direct clients without a shard map).
    pub expected_epoch: u64,
}

/// What the proxy said about a request, from its headers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProxyHeaders {
    pub target: Option<Target>,
    pub tenant: Option<String>,
}

/// `<table_id>:<shard_id>`, the shard id in the proxy's shard maps.
pub fn shard_ref(table_id: &str, shard_id: u32) -> String {
    format!("{table_id}:{shard_id}")
}

fn parse_shard_ref(s: &str) -> Option<(String, u32)> {
    let (table, shard) = s.rsplit_once(':')?;
    (!table.is_empty()).then(|| Some((table.to_owned(), shard.parse().ok()?)))?
}

impl ProxyHeaders {
    /// Reads the routing headers through `get` (HTTP headers or gRPC metadata).
    pub fn parse<'a>(get: impl Fn(&str) -> Option<&'a str>) -> Result<Self> {
        let bad = |what: &str| NodeError::Op(crate::ops::OpError::Invalid(what.to_owned()));
        let target = match get(SHARD_HEADER) {
            None => None,
            Some(s) => {
                let (table_id, shard_id) =
                    parse_shard_ref(s.trim()).ok_or_else(|| bad("malformed x-ct-shard"))?;
                let expected_epoch = match get(EPOCH_HEADER) {
                    None => 0,
                    Some(e) => e.trim().parse().map_err(|_| bad("malformed x-ct-epoch"))?,
                };
                Some(Target {
                    table_id,
                    shard_id,
                    expected_epoch,
                })
            }
        };
        let tenant = get(TENANT_HEADER)
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .map(str::to_owned);
        Ok(Self { target, tenant })
    }
}

/// For a refusal that a newer shard map can fix: the epoch to wait for.
/// `None` for every other error (the proxy passes it to the client).
pub fn stale_hint(e: &NodeError, expected: u64) -> Option<u64> {
    let next = expected.saturating_add(1);
    match e {
        NodeError::StaleEpoch { current } if *current > expected => Some(*current),
        NodeError::StaleEpoch { .. } => Some(next),
        NodeError::ShardClosed { current } => Some((*current).max(expected).saturating_add(1)),
        NodeError::NeedsEpoch { epoch } => Some(epoch.saturating_add(1).max(next)),
        NodeError::Storage(cheaptable_storage::StorageError::Fenced) => Some(next),
        _ => None,
    }
}

/// The epoch to report as the node's own in a refusal.
pub fn current_epoch(e: &NodeError) -> Option<u64> {
    match e {
        NodeError::StaleEpoch { current } | NodeError::ShardClosed { current } => Some(*current),
        NodeError::NeedsEpoch { epoch } => Some(*epoch),
        _ => None,
    }
}

impl Node {
    /// The shard `t` names, served at `t.expected_epoch`, for `tenant`.
    ///
    /// Refuses at once (`StaleEpoch`) when this node knows of a newer epoch
    /// (it holds the shard at one, is a backup at one, or released it for
    /// one) or closed the shard; otherwise waits up to `route_wait` for the
    /// shard to open at that epoch.
    pub async fn route(&self, t: &Target, tenant: Option<&str>) -> Result<Arc<Shard>> {
        let deadline = Instant::now() + self.options().route_wait;
        let mut changed = self.subscribe_shards();
        loop {
            changed.borrow_and_update();
            if self.is_killed() {
                return Err(NodeError::Unavailable("node is down".into()));
            }
            let hosted = self.shard(&t.table_id, t.shard_id);
            if let Some(sh) = &hosted {
                if t.expected_epoch == 0 || sh.epoch == t.expected_epoch {
                    check_tenant(sh, tenant)?;
                    // A new HA primary first replicates its WAL tail: wait for
                    // it (as for an opening shard) rather than fail the request.
                    if sh.is_ha() && !sh.is_ready() {
                        let left = deadline.saturating_duration_since(Instant::now());
                        let _ = tokio::time::timeout(left, sh.wait_ready()).await;
                    }
                    return Ok(Arc::clone(sh));
                }
                if sh.epoch > t.expected_epoch {
                    return Err(NodeError::StaleEpoch { current: sh.epoch });
                }
            }
            let hosted_epoch = hosted.as_ref().map_or(0, |s| s.epoch);
            // A backup or release at a newer epoch: the shard moved on.
            let newer = self.newer_epoch(&t.table_id, t.shard_id);
            // Closed here at (or after) the epoch asked for: it will not reopen at it.
            let closed = self.closed_at(&t.table_id, t.shard_id);
            if t.expected_epoch == 0
                || newer > t.expected_epoch
                || closed.is_some_and(|c| c >= t.expected_epoch)
            {
                return Err(NodeError::StaleEpoch {
                    current: newer.max(hosted_epoch).max(closed.unwrap_or(0)),
                });
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(NodeError::StaleEpoch {
                    current: hosted_epoch,
                });
            }
            let _ = tokio::time::timeout(left.min(Duration::from_secs(5)), changed.changed()).await;
        }
    }

    /// The hosted shard of table `table_name` that owns `pk`, for requests
    /// that name the table but carry no shard (REST without a proxy).
    pub fn find_shard(
        &self,
        table_name: &str,
        tenant: Option<&str>,
        pk: &str,
    ) -> Result<Arc<Shard>> {
        let mut found: Vec<Arc<Shard>> = self
            .shards()
            .into_iter()
            .filter(|s| s.table_name == table_name && s.owns(pk))
            .filter(|s| tenant.is_none_or(|t| s.tenant_id.is_empty() || s.tenant_id == t))
            .collect();
        match found.len() {
            0 => Err(NodeError::StaleEpoch { current: 0 }),
            1 => Ok(found.pop().unwrap()),
            _ => Err(NodeError::Op(crate::ops::OpError::Invalid(format!(
                "several tenants have a table {table_name:?} here; route through the proxy"
            )))),
        }
    }
}

fn check_tenant(sh: &Shard, tenant: Option<&str>) -> Result<()> {
    match tenant {
        Some(t) if !sh.tenant_id.is_empty() && t != sh.tenant_id => {
            Err(NodeError::PermissionDenied)
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers<'a>(h: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<&'a str> {
        move |name| h.iter().find(|(k, _)| *k == name).map(|(_, v)| *v)
    }

    #[test]
    fn proxy_headers() {
        let p = ProxyHeaders::parse(headers(&[
            ("x-ct-shard", "0193-ab:7"),
            ("x-ct-epoch", "4"),
            ("x-ct-tenant", "acme"),
        ]))
        .unwrap();
        assert_eq!(
            p.target,
            Some(Target {
                table_id: "0193-ab".into(),
                shard_id: 7,
                expected_epoch: 4
            })
        );
        assert_eq!(p.tenant.as_deref(), Some("acme"));
        assert_eq!(
            ProxyHeaders::parse(headers(&[])).unwrap(),
            ProxyHeaders::default()
        );
        assert_eq!(
            ProxyHeaders::parse(headers(&[("x-ct-shard", "t:1")]))
                .unwrap()
                .target
                .unwrap()
                .expected_epoch,
            0
        );
        for bad in [
            [("x-ct-shard", "nocolon"), ("x-ct-epoch", "1")],
            [("x-ct-shard", ":1"), ("x-ct-epoch", "1")],
            [("x-ct-shard", "t:x"), ("x-ct-epoch", "1")],
            [("x-ct-shard", "t:1"), ("x-ct-epoch", "-1")],
        ] {
            assert!(ProxyHeaders::parse(headers(&bad)).is_err(), "{bad:?}");
        }
        assert_eq!(shard_ref("t", 3), "t:3");
    }

    #[test]
    fn stale_hints_name_an_epoch_newer_than_the_callers() {
        let stale = |current| NodeError::StaleEpoch { current };
        assert_eq!(stale_hint(&stale(7), 5), Some(7), "the node is ahead");
        assert_eq!(stale_hint(&stale(0), 5), Some(6), "not hosted");
        assert_eq!(stale_hint(&stale(4), 5), Some(6), "the node is behind");
        assert_eq!(
            stale_hint(&NodeError::ShardClosed { current: 5 }, 5),
            Some(6)
        );
        assert_eq!(stale_hint(&NodeError::NeedsEpoch { epoch: 5 }, 5), Some(6));
        assert_eq!(
            stale_hint(&NodeError::Op(crate::ops::OpError::PreconditionFailed), 5),
            None
        );
        assert_eq!(stale_hint(&NodeError::WrongShard { shard_id: 1 }, 5), None);
        assert_eq!(stale_hint(&NodeError::Unavailable("x".into()), 5), None);
    }
}

/// Who a client request is from, as the proxy names it (spec §8.1): only
/// the proxy sets these headers, never the client.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequestContext {
    pub tenant: Option<String>,
    pub key_id: Option<String>,
    pub role: Option<String>,
}

impl RequestContext {
    pub fn from_headers(h: &axum::http::HeaderMap) -> Self {
        let get = |name: &str| {
            h.get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
        };
        Self {
            tenant: get(TENANT_HEADER),
            key_id: get(KEY_ID_HEADER),
            role: get(ROLE_HEADER),
        }
    }
}

#[cfg(test)]
mod request_context_tests {
    use super::*;

    #[test]
    fn reads_the_proxy_headers() {
        let mut h = axum::http::HeaderMap::new();
        h.insert(TENANT_HEADER, "acme".parse().unwrap());
        h.insert(ROLE_HEADER, "readwrite".parse().unwrap());
        // An anonymous caller: the proxy renders an empty key id.
        h.insert(KEY_ID_HEADER, "".parse().unwrap());
        assert_eq!(
            RequestContext::from_headers(&h),
            RequestContext {
                tenant: Some("acme".into()),
                key_id: None,
                role: Some("readwrite".into()),
            }
        );
    }
}
