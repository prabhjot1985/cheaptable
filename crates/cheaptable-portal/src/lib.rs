//! `cheaptable-portal`: the two web portals and the JSON API behind them.
//!
//! | Path | Who | What |
//! | :--- | :--- | :--- |
//! | `/cheaptable/` | a tenant (tenant id + a `TENANT_ADMIN` API key) | tables, data explorer, API keys, health |
//! | `/ops/` | an operator (`--ops-token`) | etcd, controller, nodes (drain), shards, tenants, keys |
//! | `/api/customer/*` | the customer portal | see [`customer`] |
//! | `/api/ops/*` | the ops portal | see [`ops`] |
//! | `/healthz` | load balancers | `ok` |
//!
//! Reads come straight from etcd (so the ops portal still shows the cluster
//! while the controller is down); writes go to `cheaptable-control` over gRPC,
//! following the leader. A tenant's tables and data go through the public edge
//! (`valkv-apg`) with the tenant's own key, so the proxy's authentication,
//! ACLs and quotas apply exactly as they do to the tenant's own clients.

pub mod control;
pub mod customer;
pub mod etcd;
pub mod ops;
pub mod session;
pub mod topology;

use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use cheaptable_meta::MetaStore;
use serde_json::json;
use tower_http::services::{ServeDir, ServeFile};

use crate::control::Control;
use crate::customer::CustomerSession;
use crate::session::Sessions;

/// How the portal reaches the public edge for a tenant's tables and data.
#[derive(Debug, Clone)]
pub struct EdgeConfig {
    /// Where the portal sends requests, e.g. `http://apg:8080`.
    pub url: String,
    /// Tenant `T` is served at `T.<base_domain>` (the proxy routes on `Host`).
    pub base_domain: String,
    /// What customers are shown as their endpoint; `{tenant}` is replaced.
    /// Defaults to `http://{tenant}.<base_domain>`.
    pub public_endpoint: Option<String>,
}

impl EdgeConfig {
    pub fn host(&self, tenant: &str) -> String {
        format!("{tenant}.{}", self.base_domain)
    }

    pub fn public_endpoint(&self, tenant: &str) -> String {
        match &self.public_endpoint {
            Some(t) => t.replace("{tenant}", tenant),
            None => format!("http://{}", self.host(tenant)),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PortalConfig {
    pub etcd_endpoints: Vec<String>,
    /// The operator's shared secret for `/ops`.
    pub ops_token: String,
    pub edge: Option<EdgeConfig>,
    /// The built frontend (`web/dist`); without it only the API is served.
    pub web_dir: Option<PathBuf>,
    /// Mark session cookies `Secure` (the portal is behind HTTPS).
    pub secure_cookies: bool,
}

pub struct Portal {
    pub cfg: PortalConfig,
    pub meta: MetaStore,
    pub control: Control,
    pub http: reqwest::Client,
    pub ops_sessions: Sessions<()>,
    pub customer_sessions: Sessions<CustomerSession>,
}

pub type AppState = Arc<Portal>;

impl Portal {
    pub fn new(cfg: PortalConfig, meta: MetaStore, control: Control) -> AppState {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .expect("HTTP client");
        Arc::new(Self {
            cfg,
            meta,
            control,
            http,
            ops_sessions: Sessions::new(std::time::Duration::from_secs(12 * 3600)),
            customer_sessions: Sessions::new(std::time::Duration::from_secs(12 * 3600)),
        })
    }

    pub(crate) fn cookie(&self, name: &str, value: &str, max_age: u64) -> HeaderValue {
        let secure = if self.cfg.secure_cookies {
            "; Secure"
        } else {
            ""
        };
        HeaderValue::from_str(&format!(
            "{name}={value}; Path=/; HttpOnly; SameSite=Strict; Max-Age={max_age}{secure}"
        ))
        .expect("cookie")
    }
}

/// Every route: the API, the two portals and `/healthz`.
pub fn router(state: AppState) -> Router {
    let mut r = Router::new()
        .nest("/api/ops", ops::router(state.clone()))
        .nest("/api/customer", customer::router(state.clone()))
        .route("/healthz", get(|| async { "ok" }))
        .route("/", get(|| async { Redirect::temporary("/cheaptable/") }))
        .route(
            "/cheaptable",
            get(|| async { Redirect::permanent("/cheaptable/") }),
        )
        .route("/ops", get(|| async { Redirect::permanent("/ops/") }));
    if let Some(dir) = &state.cfg.web_dir {
        // Each portal is one page with hash routing; anything else is an asset.
        r = r
            .route_service(
                "/cheaptable/",
                ServeFile::new(dir.join("cheaptable/index.html")),
            )
            .route_service("/ops/", ServeFile::new(dir.join("ops/index.html")))
            .nest_service("/assets", ServeDir::new(dir.join("assets")));
    }
    r.with_state(state)
}

/// An error answered as `{"code", "message"}`.
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: String,
    pub message: String,
}

impl ApiError {
    pub fn new(status: StatusCode, code: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.to_owned(),
            message: message.into(),
        }
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidInput", message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "Unauthorized", message)
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "Forbidden", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "NotFound", message)
    }

    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "Unavailable", message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            axum::Json(json!({ "code": self.code, "message": self.message })),
        )
            .into_response()
    }
}

impl From<cheaptable_meta::MetaError> for ApiError {
    fn from(e: cheaptable_meta::MetaError) -> Self {
        ApiError::unavailable(format!("etcd: {e}"))
    }
}

impl From<tonic::Status> for ApiError {
    fn from(s: tonic::Status) -> Self {
        let code = s
            .metadata()
            .get("x-ct-code")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{:?}", s.code()));
        let status = match s.code() {
            tonic::Code::InvalidArgument | tonic::Code::OutOfRange => StatusCode::BAD_REQUEST,
            tonic::Code::NotFound => StatusCode::NOT_FOUND,
            tonic::Code::AlreadyExists | tonic::Code::Aborted | tonic::Code::FailedPrecondition => {
                StatusCode::CONFLICT
            }
            tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
            tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
            tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
            tonic::Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
            tonic::Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::SERVICE_UNAVAILABLE,
        };
        ApiError {
            status,
            code,
            message: s.message().to_owned(),
        }
    }
}

pub type ApiResult<T> = Result<T, ApiError>;

/// The value of cookie `name`.
pub(crate) fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|c| c.trim().split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v.to_owned())
}

/// Compares secrets without leaking where they differ.
pub(crate) fn same_secret(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// A DNS label: lower-case letters, digits and '-', 1-63 characters.
pub(crate) fn valid_tenant_id(id: &str) -> bool {
    (1..=63).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !id.starts_with('-')
        && !id.ends_with('-')
}

pub(crate) fn sha256_hex(s: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(s.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cookies_and_secrets() {
        let mut h = HeaderMap::new();
        h.insert(header::COOKIE, "a=1; ct_ops=xyz; b=2".parse().unwrap());
        assert_eq!(cookie_value(&h, "ct_ops").as_deref(), Some("xyz"));
        assert_eq!(cookie_value(&h, "ct_cust"), None);
        assert!(same_secret("abc", "abc"));
        assert!(!same_secret("abc", "abd"));
        assert!(!same_secret("abc", "abcd"));
    }

    #[test]
    fn edge_hosts() {
        let e = EdgeConfig {
            url: "http://apg:8080".into(),
            base_domain: "ct.localhost".into(),
            public_endpoint: Some("http://{tenant}.ct.localhost:8080".into()),
        };
        assert_eq!(e.host("dev"), "dev.ct.localhost");
        assert_eq!(e.public_endpoint("dev"), "http://dev.ct.localhost:8080");
    }
}
