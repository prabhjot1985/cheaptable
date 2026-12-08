//! `/api/customer`: a tenant's API. Signed in with the tenant id and one of
//! the tenant's `TENANT_ADMIN` API keys; the key is checked against etcd on
//! every request, so revoking it (or suspending the tenant) ends the session.
//!
//! | Request | Does |
//! | :--- | :--- |
//! | `POST /login` `{"tenant_id", "api_key"}`, `POST /logout`, `GET /session` | session |
//! | `GET /overview` | the tenant, its tables with health, keys, the edge |
//! | `GET /tables/{t}/health` | a table's shards and replicas (node ids hidden) |
//! | `GET/POST /keys`, `DELETE /keys/{k}` | the tenant's API keys |
//! | `ANY /edge/v1/tables...` | forwarded to the public edge (`valkv-apg`) as the tenant, with the session's key: table management and data |

use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{OriginalUri, Path, Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, delete, get, post};
use axum::{Extension, Json, Router};
use cheaptable_meta::{ApiKeyRecord, ApiRole, TableRecord, TenantRecord, TenantStatus, now_ms};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::ops::{CreateKeyBody, list_keys, mint_key, revoke, table_health};
use crate::{ApiError, ApiResult, AppState, cookie_value, same_secret, sha256_hex};

pub const COOKIE: &str = "ct_cust";
const EDGE_PREFIX: &str = "/api/customer/edge";

#[derive(Debug, Clone)]
pub struct CustomerSession {
    pub tenant_id: String,
    pub key_id: String,
    /// Sent to the edge as `x-api-key`; never returned to the browser.
    pub api_key: String,
}

pub fn router(state: AppState) -> Router<AppState> {
    let authed = Router::new()
        .route("/session", get(session))
        .route("/overview", get(overview))
        .route("/tables/{t}/health", get(health))
        .route("/keys", get(keys).post(create_key))
        .route("/keys/{k}", delete(revoke_key))
        .route("/edge/{*rest}", any(edge))
        .route_layer(middleware::from_fn_with_state(state, require_customer));
    Router::new()
        .route("/login", post(login))
        .route("/logout", post(logout))
        .merge(authed)
}

/// `ct_live_<key_id>_<secret>` → key id.
fn key_id(api_key: &str) -> Option<&str> {
    let (id, secret) = api_key.strip_prefix("ct_live_")?.split_once('_')?;
    let hex = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit());
    (hex(id) && hex(secret)).then_some(id)
}

/// The key's record and its tenant, if the key is valid for the portal now.
async fn verify(
    st: &AppState,
    tenant: &str,
    api_key: &str,
) -> ApiResult<(ApiKeyRecord, TenantRecord)> {
    let bad = || ApiError::unauthorized("unknown tenant or API key");
    let id = key_id(api_key).ok_or_else(bad)?;
    if !crate::valid_tenant_id(tenant) {
        return Err(bad());
    }
    let k = st.meta.keys();
    let (kk, tk) = (k.api_key(tenant, id), k.tenant(tenant));
    let (rec, t) = tokio::try_join!(
        st.meta.get::<ApiKeyRecord>(&kk),
        st.meta.get::<TenantRecord>(&tk),
    )?;
    let rec = rec.map(|v| v.value).ok_or_else(bad)?;
    let t = t.map(|v| v.value).ok_or_else(bad)?;
    if !same_secret(&sha256_hex(api_key), &rec.key_sha256) {
        return Err(bad());
    }
    if rec.expires_at_ms.is_some_and(|e| e <= now_ms()) {
        return Err(ApiError::unauthorized("this API key has expired"));
    }
    if rec.role != ApiRole::TenantAdmin {
        return Err(ApiError::forbidden(
            "the portal needs a TENANT_ADMIN key; this key can still call the API",
        ));
    }
    if t.status == TenantStatus::Suspended {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "TenantSuspended",
            "this tenant is suspended; contact your operator",
        ));
    }
    Ok((rec, t))
}

async fn require_customer(State(st): State<AppState>, mut req: Request, next: Next) -> Response {
    let Some(s) = cookie_value(req.headers(), COOKIE).and_then(|t| st.customer_sessions.get(&t))
    else {
        return ApiError::unauthorized("sign in to the CheapTable portal").into_response();
    };
    if let Err(e) = verify(&st, &s.tenant_id, &s.api_key).await {
        if e.status == StatusCode::UNAUTHORIZED || e.status == StatusCode::FORBIDDEN {
            st.customer_sessions
                .remove_where(|x| x.tenant_id == s.tenant_id && x.key_id == s.key_id);
        }
        return e.into_response();
    }
    req.extensions_mut().insert(s);
    next.run(req).await
}

#[derive(Deserialize)]
struct LoginBody {
    tenant_id: String,
    api_key: String,
}

async fn login(State(st): State<AppState>, Json(b): Json<LoginBody>) -> Response {
    let tenant = b.tenant_id.trim().to_lowercase();
    let key = b.api_key.trim().to_owned();
    match verify(&st, &tenant, &key).await {
        Ok((rec, _)) => {
            let token = st.customer_sessions.create(CustomerSession {
                tenant_id: tenant.clone(),
                key_id: rec.key_id.clone(),
                api_key: key,
            });
            let ttl = st.customer_sessions.ttl().as_secs();
            tracing::info!(%tenant, key_id = %rec.key_id, "customer portal sign-in");
            (
                [(header::SET_COOKIE, st.cookie(COOKIE, &token, ttl))],
                Json(json!({ "tenant_id": tenant, "key_id": rec.key_id })),
            )
                .into_response()
        }
        Err(e) => {
            tokio::time::sleep(Duration::from_millis(400)).await;
            e.into_response()
        }
    }
}

async fn logout(State(st): State<AppState>, h: HeaderMap) -> Response {
    if let Some(t) = cookie_value(&h, COOKIE) {
        st.customer_sessions.remove(&t);
    }
    (
        [(header::SET_COOKIE, st.cookie(COOKIE, "", 0))],
        StatusCode::NO_CONTENT,
    )
        .into_response()
}

fn tenant_view(st: &AppState, t: &TenantRecord) -> Value {
    json!({
        "tenant_id": t.tenant_id,
        "tier": t.tier,
        "status": t.status,
        "quotas": t.quotas,
        "created_at_ms": t.created_at_ms,
        "endpoint": st.cfg.edge.as_ref().map(|e| e.public_endpoint(&t.tenant_id)),
        "jwt": t.jwt.as_ref().map(|j| json!({ "issuer": j.issuer, "role_claim": j.role_claim })),
    })
}

async fn session(
    State(st): State<AppState>,
    Extension(s): Extension<CustomerSession>,
) -> ApiResult<Json<Value>> {
    let t = st
        .meta
        .get::<TenantRecord>(&st.meta.keys().tenant(&s.tenant_id))
        .await?
        .ok_or_else(|| ApiError::unauthorized("tenant is gone"))?;
    Ok(Json(json!({
        "tenant": tenant_view(&st, &t.value),
        "key_id": s.key_id,
        "edge_configured": st.cfg.edge.is_some(),
    })))
}

async fn overview(
    State(st): State<AppState>,
    Extension(s): Extension<CustomerSession>,
) -> ApiResult<Json<Value>> {
    let k = st.meta.keys();
    let (a, b, c) = (
        k.tenant(&s.tenant_id),
        k.tenant_tables(&s.tenant_id),
        k.tenant_api_keys(&s.tenant_id),
    );
    let (t, tables, keys) = tokio::try_join!(
        st.meta.get::<TenantRecord>(&a),
        st.meta.list::<TableRecord>(&b),
        st.meta.list::<ApiKeyRecord>(&c),
    )?;
    let t = t
        .ok_or_else(|| ApiError::unauthorized("tenant is gone"))?
        .value;
    let tables: Vec<TableRecord> = tables.into_iter().map(|v| v.value).collect();
    let ids: Vec<String> = tables.iter().map(|t| t.table_id.clone()).collect();
    let (c, edge) = tokio::join!(
        crate::topology::Cluster::load(&st.meta, crate::topology::Scope::Tables(&ids)),
        crate::ops::edge_reachable(&st),
    );
    let c = c?;
    let mut shard_total = 0;
    let views: Vec<Value> = tables
        .iter()
        .map(|t| {
            let shards = c.table_shards(t);
            shard_total += shards.len();
            json!({
                "table_name": t.table_name,
                "durability_mode": t.durability_mode,
                "non_ha_wal_sync": t.non_ha_wal_sync,
                "shard_count": t.shard_count,
                "status": t.status,
                "default_ttl_sec": t.default_ttl_sec,
                "created_at_ms": t.created_at_ms,
                "error": t.error,
                "health": c.rollup(shards.iter().copied()),
                "shard_health": c.health_counts(shards.iter().copied()),
            })
        })
        .collect();
    Ok(Json(json!({
        "tenant": tenant_view(&st, &t),
        "tables": views,
        "shards": shard_total,
        "keys": keys.len(),
        "edge_reachable": edge,
    })))
}

async fn health(
    State(st): State<AppState>,
    Extension(s): Extension<CustomerSession>,
    Path(t): Path<String>,
) -> ApiResult<Json<Value>> {
    Ok(Json(table_health(&st, &s.tenant_id, &t, true).await?))
}

async fn keys(
    State(st): State<AppState>,
    Extension(s): Extension<CustomerSession>,
) -> ApiResult<Json<Value>> {
    let mut keys = list_keys(&st, &s.tenant_id).await?;
    for k in &mut keys {
        k["current"] = json!(k["key_id"] == s.key_id.as_str());
    }
    Ok(Json(json!({ "keys": keys })))
}

async fn create_key(
    State(st): State<AppState>,
    Extension(s): Extension<CustomerSession>,
    Json(b): Json<CreateKeyBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    Ok((
        StatusCode::CREATED,
        Json(mint_key(&st, &s.tenant_id, b).await?),
    ))
}

async fn revoke_key(
    State(st): State<AppState>,
    Extension(s): Extension<CustomerSession>,
    Path(k): Path<String>,
) -> ApiResult<StatusCode> {
    if k == s.key_id {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "KeyInUse",
            "this is the key you are signed in with; sign in with another TENANT_ADMIN key to revoke it",
        ));
    }
    revoke(&st, &s.tenant_id, &k).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Request headers passed to the edge, and response headers passed back.
const FORWARD_REQ: [&str; 3] = ["content-type", "if-match", "accept"];
const FORWARD_RESP: [&str; 4] = ["content-type", "etag", "x-ct-code", "retry-after"];

/// Forwards `/api/customer/edge/v1/tables...` to the tenant's host on the edge.
async fn edge(
    State(st): State<AppState>,
    Extension(s): Extension<CustomerSession>,
    OriginalUri(uri): OriginalUri,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let e =
        st.cfg.edge.as_ref().ok_or_else(|| {
            ApiError::unavailable("the portal has no edge configured (--edge-url)")
        })?;
    // Keep the path as sent: segments stay percent-encoded.
    let path = uri.path().strip_prefix(EDGE_PREFIX).unwrap_or("");
    if !(path == "/v1/tables" || path.starts_with("/v1/tables/")) || path.contains("/../") {
        return Err(ApiError::not_found(
            "only /v1/tables is reachable through the portal",
        ));
    }
    let mut url = format!("{}{path}", e.url.trim_end_matches('/'));
    if let Some(q) = uri.query() {
        url.push('?');
        url.push_str(q);
    }
    let mut req = st
        .http
        .request(method, &url)
        .header(header::HOST, e.host(&s.tenant_id))
        .header("x-api-key", &s.api_key)
        .body(body);
    for h in FORWARD_REQ {
        if let Some(v) = headers.get(h) {
            req = req.header(h, v);
        }
    }
    let r = req.send().await.map_err(|err| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "EdgeUnreachable",
            format!("edge: {err}"),
        )
    })?;
    let status = StatusCode::from_u16(r.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut out = Response::builder().status(status);
    for h in FORWARD_RESP {
        if let Some(v) = r.headers().get(h) {
            out = out.header(h, v.as_bytes());
        }
    }
    let bytes = r.bytes().await.map_err(|err| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "EdgeUnreachable",
            format!("edge: {err}"),
        )
    })?;
    Ok(out.body(Body::from(bytes)).expect("response"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_ids() {
        assert_eq!(
            key_id("ct_live_0123456789abcdef_ff00"),
            Some("0123456789abcdef")
        );
        assert_eq!(key_id("ct_live_abc"), None);
        assert_eq!(key_id("nope"), None);
        assert_eq!(key_id("ct_live__ff"), None);
        assert_eq!(key_id("ct_live_../x_ff"), None);
    }
}
