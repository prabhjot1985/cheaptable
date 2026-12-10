//! Audit events for every change made through the controller's APIs (spec
//! M5 task 3; [`cheaptable_obs::audit`]).
//!
//! The actor is whoever the proxy authenticated (`x-ct-tenant`,
//! `x-ct-key-id`, `x-ct-role`), or, for operator calls that bypass the proxy
//! (`TenantAdmin`, `ClusterAdmin`, the ops portal), the `x-ct-actor` header
//! the operator tool sets, else `operator`.

use std::fmt::Display;

use axum::http::HeaderMap;

/// Names the operator behind a call that did not come through the proxy.
pub const ACTOR_HEADER: &str = "x-ct-actor";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Actor {
    pub tenant: String,
    pub key_id: String,
    pub role: String,
    pub actor: String,
}

impl Actor {
    pub fn from_headers(h: &HeaderMap) -> Self {
        let get = |n: &str| {
            h.get(n)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .unwrap_or("")
                .to_owned()
        };
        let tenant = get(crate::apg::TENANT_HEADER);
        let mut actor = get(ACTOR_HEADER);
        if actor.is_empty() {
            actor = if tenant.is_empty() {
                "operator".into()
            } else {
                format!("tenant:{tenant}")
            };
        }
        Self {
            tenant,
            key_id: get(crate::apg::KEY_ID_HEADER),
            role: get(crate::apg::ROLE_HEADER),
            actor,
        }
    }

    pub fn from_metadata(md: &tonic::metadata::MetadataMap) -> Self {
        Self::from_headers(&md.clone().into_headers())
    }

    /// Logs `action` on `resource` with its outcome.
    pub fn record<T, E: Display>(&self, action: &str, resource: &str, r: &Result<T, E>) {
        cheaptable_obs::audit!(r,
            action,
            resource,
            actor = %self.actor,
            tenant = %self.tenant,
            key_id = %self.key_id,
            role = %self.role,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actors() {
        let mut h = HeaderMap::new();
        assert_eq!(Actor::from_headers(&h).actor, "operator");
        h.insert(crate::apg::TENANT_HEADER, "acme".parse().unwrap());
        h.insert(crate::apg::KEY_ID_HEADER, "k1".parse().unwrap());
        h.insert(crate::apg::ROLE_HEADER, "admin".parse().unwrap());
        let a = Actor::from_headers(&h);
        assert_eq!(
            (
                a.actor.as_str(),
                a.tenant.as_str(),
                a.key_id.as_str(),
                a.role.as_str()
            ),
            ("tenant:acme", "acme", "k1", "admin")
        );
        h.insert(ACTOR_HEADER, "ops:alice".parse().unwrap());
        assert_eq!(Actor::from_headers(&h).actor, "ops:alice");
    }
}
