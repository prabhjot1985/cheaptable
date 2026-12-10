//! `/api/ops`: the operator's API. Signed in with the ops token (cookie
//! session from `POST /login`, or `Authorization: Bearer <token>` for scripts).
//!
//! | Request | Does |
//! | :--- | :--- |
//! | `POST /login` `{"token"}`, `POST /logout`, `GET /session` | session |
//! | `GET /overview` | controllers, etcd, nodes, shards, tenants, tables, edge at a glance |
//! | `GET /etcd` | per-endpoint status, members, alarms |
//! | `GET /controllers` | the election: leader first |
//! | `GET /nodes`, `GET /nodes/{id}` | nodes; one node's shards |
//! | `POST /nodes/{id}/drain` `{"force"?, "timeout_sec"?}`, `POST /nodes/{id}/undrain` | drains |
//! | `GET /shards` | every shard with its health |
//! | `GET/POST /tenants`, `GET/PATCH/DELETE /tenants/{t}` | tenants |
//! | `GET/POST /tenants/{t}/keys`, `DELETE /tenants/{t}/keys/{k}` | API keys |
//! | `GET/POST /tenants/{t}/tables`, `DELETE /tenants/{t}/tables/{name}` | tables |
//! | `GET /tenants/{t}/tables/{name}/shards` | a table's shard map with health |

use std::collections::BTreeMap;
use std::time::Duration;

use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use cheaptable_meta::{ApiKeyRecord, TableRecord, TenantRecord};
use cheaptable_proto::v1 as pb;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::topology::{Cluster, Scope};
use crate::{ApiError, ApiResult, AppState, cookie_value, same_secret};

pub const COOKIE: &str = "ct_ops";

pub fn router(state: AppState) -> Router<AppState> {
    let authed = Router::new()
        .route("/overview", get(overview))
        .route("/etcd", get(etcd))
        .route("/controllers", get(controllers))
        .route("/nodes", get(nodes))
        .route("/nodes/{id}", get(node))
        .route("/nodes/{id}/drain", post(drain))
        .route("/nodes/{id}/undrain", post(undrain))
        .route("/shards", get(shards))
        .route("/tenants", get(tenants).post(create_tenant))
        .route(
            "/tenants/{t}",
            get(tenant).patch(update_tenant).delete(delete_tenant),
        )
        .route("/tenants/{t}/keys", get(keys).post(create_key))
        .route("/tenants/{t}/keys/{k}", delete(revoke_key))
        .route("/tenants/{t}/tables", get(tables).post(create_table))
        .route("/tenants/{t}/tables/{name}", delete(delete_table))
        .route("/tenants/{t}/tables/{name}/shards", get(table_shards))
        .route_layer(middleware::from_fn_with_state(state, require_ops));
    Router::new()
        .route("/login", post(login))
        .route("/logout", post(logout))
        .route("/session", get(session))
        .merge(authed)
}

fn signed_in(st: &AppState, h: &HeaderMap) -> bool {
    if st.cfg.ops_token.is_empty() {
        return false;
    }
    let bearer = h
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    bearer.is_some_and(|t| same_secret(t.trim(), &st.cfg.ops_token))
        || cookie_value(h, COOKIE).is_some_and(|t| st.ops_sessions.get(&t).is_some())
}

async fn require_ops(State(st): State<AppState>, req: Request, next: Next) -> Response {
    if !signed_in(&st, req.headers()) {
        return ApiError::unauthorized("sign in to the ops portal").into_response();
    }
    next.run(req).await
}

#[derive(Deserialize)]
struct LoginBody {
    token: String,
}

async fn login(State(st): State<AppState>, Json(b): Json<LoginBody>) -> Response {
    if st.cfg.ops_token.is_empty() || !same_secret(b.token.trim(), &st.cfg.ops_token) {
        // Slow down guessing.
        tokio::time::sleep(Duration::from_millis(400)).await;
        return ApiError::unauthorized("wrong ops token").into_response();
    }
    let token = st.ops_sessions.create(());
    let ttl = st.ops_sessions.ttl().as_secs();
    (
        [(header::SET_COOKIE, st.cookie(COOKIE, &token, ttl))],
        Json(json!({ "ok": true })),
    )
        .into_response()
}

async fn logout(State(st): State<AppState>, h: HeaderMap) -> Response {
    if let Some(t) = cookie_value(&h, COOKIE) {
        st.ops_sessions.remove(&t);
    }
    (
        [(header::SET_COOKIE, st.cookie(COOKIE, "", 0))],
        StatusCode::NO_CONTENT,
    )
        .into_response()
}

async fn session(State(st): State<AppState>, h: HeaderMap) -> ApiResult<Json<Value>> {
    if !signed_in(&st, &h) {
        return Err(ApiError::unauthorized("not signed in"));
    }
    Ok(Json(json!({
        "ok": true,
        "control_endpoint": st.control.endpoint(),
        "etcd_endpoints": st.cfg.etcd_endpoints,
        "edge": st.cfg.edge.as_ref().map(|e| json!({ "url": e.url, "base_domain": e.base_domain })),
    })))
}

// ---- cluster ----

/// Whether the edge proxy answers at all (any HTTP status).
pub(crate) async fn edge_reachable(st: &AppState) -> Option<bool> {
    let e = st.cfg.edge.as_ref()?;
    let r = st
        .http
        .get(format!("{}/", e.url.trim_end_matches('/')))
        .timeout(Duration::from_secs(3))
        .send()
        .await;
    Some(r.is_ok())
}

async fn control_reachable(st: &AppState) -> Value {
    let started = std::time::Instant::now();
    let r = tokio::time::timeout(
        Duration::from_secs(3),
        st.control.cluster(|mut c| async move {
            c.list_nodes(pb::ListNodesRequest {
                az_filter: "\u{0}none".into(),
                ..Default::default()
            })
            .await
        }),
    )
    .await;
    match r {
        Ok(Ok(_)) => json!({ "ok": true, "latency_ms": started.elapsed().as_millis() as u64 }),
        Ok(Err(s)) => json!({ "ok": false, "error": s.message() }),
        Err(_) => json!({ "ok": false, "error": "timed out" }),
    }
}

async fn overview(State(st): State<AppState>) -> ApiResult<Json<Value>> {
    let k = st.meta.keys();
    let (tk, tbk) = (k.tenants(), k.tables());
    let (cluster, ctrls, tenants, tables, etcd, control, edge) = tokio::join!(
        Cluster::load(&st.meta, Scope::All),
        crate::topology::controllers(&st.meta),
        st.meta.list::<TenantRecord>(&tk),
        st.meta.list::<TableRecord>(&tbk),
        crate::etcd::health(st.meta.client(), &st.cfg.etcd_endpoints),
        control_reachable(&st),
        edge_reachable(&st),
    );
    let cluster = cluster?;
    let nodes = cluster.nodes_view();
    let mut by_state: BTreeMap<String, u32> = BTreeMap::new();
    let mut by_az: BTreeMap<String, u32> = BTreeMap::new();
    for n in &nodes {
        *by_state
            .entry(n["state"].as_str().unwrap_or("?").to_owned())
            .or_default() += 1;
        if let Some(az) = n["az"].as_str() {
            *by_az.entry(az.to_owned()).or_default() += 1;
        }
    }
    let tables = tables?;
    let mut table_status: BTreeMap<String, u32> = BTreeMap::new();
    for t in &tables {
        *table_status
            .entry(
                serde_json::to_value(t.value.status)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default(),
            )
            .or_default() += 1;
    }
    let problems: Vec<Value> = cluster
        .shards
        .iter()
        .filter(|s| cluster.shard_health(s) != "healthy")
        .take(50)
        .map(|s| cluster.shard_view(s, false))
        .collect();
    Ok(Json(json!({
        "controllers": ctrls?,
        "control": control,
        "edge_reachable": edge,
        "etcd": {
            "healthy": etcd["healthy"], "quorum": etcd["quorum"],
            "up": etcd["up"], "total": etcd["total"], "alarms": etcd["alarms"],
        },
        "nodes": { "total": nodes.len(), "by_state": by_state, "by_az": by_az },
        "shards": {
            "total": cluster.shards.len(),
            "by_health": cluster.health_counts(&cluster.shards),
            "problems": problems,
        },
        "tenants": tenants?.len(),
        "tables": { "total": tables.len(), "by_status": table_status },
    })))
}

async fn etcd(State(st): State<AppState>) -> Json<Value> {
    Json(crate::etcd::health(st.meta.client(), &st.cfg.etcd_endpoints).await)
}

async fn controllers(State(st): State<AppState>) -> ApiResult<Json<Value>> {
    let (c, reach) = tokio::join!(
        crate::topology::controllers(&st.meta),
        control_reachable(&st)
    );
    Ok(Json(json!({ "controllers": c?, "control": reach })))
}

async fn nodes(State(st): State<AppState>) -> ApiResult<Json<Value>> {
    let c = Cluster::load(&st.meta, Scope::All).await?;
    Ok(Json(json!({ "nodes": c.nodes_view() })))
}

async fn node(State(st): State<AppState>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let c = Cluster::load(&st.meta, Scope::All).await?;
    let node = c
        .nodes_view()
        .into_iter()
        .find(|n| n["node_id"] == id.as_str())
        .ok_or_else(|| ApiError::not_found(format!("node {id}")))?;
    Ok(Json(json!({ "node": node, "shards": c.node_shards(&id) })))
}

#[derive(Deserialize, Default)]
struct DrainBody {
    #[serde(default)]
    force: bool,
    #[serde(default)]
    timeout_sec: Option<u32>,
}

async fn drain(
    State(st): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<DrainBody>>,
) -> ApiResult<Json<Value>> {
    let b = body.map(|b| b.0).unwrap_or_default();
    let req = pb::DrainNodeRequest {
        node_id: id.clone(),
        timeout_sec: b.timeout_sec.unwrap_or(20).clamp(1, 120),
        force: b.force,
    };
    let r = st
        .control
        .cluster(|mut c| {
            let req = req.clone();
            async move { c.drain_node(req).await }
        })
        .await?;
    tracing::info!(node = %id, force = b.force, moved = r.moved_shards, "drain requested from the ops portal");
    Ok(Json(json!({
        "moved_shards": r.moved_shards,
        "remaining_shards": r.remaining_shards,
        "complete": r.complete,
        "errors": r.errors,
    })))
}

async fn undrain(State(st): State<AppState>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    let req = pb::UndrainNodeRequest { node_id: id };
    st.control
        .cluster(|mut c| {
            let req = req.clone();
            async move { c.undrain_node(req).await }
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn shards(State(st): State<AppState>) -> ApiResult<Json<Value>> {
    let c = Cluster::load(&st.meta, Scope::All).await?;
    let mut v: Vec<_> = c.shards.iter().collect();
    v.sort_by(|a, b| {
        (&a.tenant_id, &a.table_name, a.shard_id).cmp(&(&b.tenant_id, &b.table_name, b.shard_id))
    });
    Ok(Json(json!({
        "by_health": c.health_counts(&c.shards),
        "shards": v.iter().map(|s| c.shard_view(s, false)).collect::<Vec<_>>(),
    })))
}

// ---- tenants ----

pub(crate) fn key_json(k: &ApiKeyRecord) -> Value {
    json!({
        "tenant_id": k.tenant_id,
        "key_id": k.key_id,
        "role": k.role,
        "description": k.description,
        "created_at_ms": k.created_at_ms,
        "expires_at_ms": k.expires_at_ms,
    })
}

fn tenant_json(st: &AppState, t: &TenantRecord) -> Value {
    let mut v = serde_json::to_value(t).expect("JSON");
    v["endpoint"] = json!(
        st.cfg
            .edge
            .as_ref()
            .map(|e| e.public_endpoint(&t.tenant_id))
    );
    v
}

async fn tenant_record(st: &AppState, id: &str) -> ApiResult<TenantRecord> {
    st.meta
        .get::<TenantRecord>(&st.meta.keys().tenant(id))
        .await?
        .map(|v| v.value)
        .ok_or_else(|| ApiError::not_found(format!("tenant {id}")))
}

async fn tenants(State(st): State<AppState>) -> ApiResult<Json<Value>> {
    let k = st.meta.keys();
    let (a, b, c) = (k.tenants(), k.tables(), k.api_keys());
    let (ts, tables, keys) = tokio::try_join!(
        st.meta.list::<TenantRecord>(&a),
        st.meta.list::<TableRecord>(&b),
        st.meta.list::<ApiKeyRecord>(&c),
    )?;
    let out: Vec<Value> = ts
        .iter()
        .map(|t| {
            let id = &t.value.tenant_id;
            let mut v = tenant_json(&st, &t.value);
            v["tables"] = json!(tables.iter().filter(|x| &x.value.tenant_id == id).count());
            v["keys"] = json!(keys.iter().filter(|x| &x.value.tenant_id == id).count());
            v
        })
        .collect();
    Ok(Json(json!({ "tenants": out })))
}

async fn tenant(State(st): State<AppState>, Path(id): Path<String>) -> ApiResult<Json<Value>> {
    let t = tenant_record(&st, &id).await?;
    Ok(Json(tenant_json(&st, &t)))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct QuotasBody {
    max_tables: Option<u32>,
    max_shards: Option<u32>,
    max_wcu: Option<u32>,
    max_rcu: Option<u32>,
    max_bytes_per_sec: Option<u64>,
    max_concurrent_inflight: Option<u32>,
    max_memtable_bytes: Option<u64>,
    max_cache_bytes: Option<u64>,
}

impl QuotasBody {
    fn pb(&self) -> pb::TenantQuotas {
        pb::TenantQuotas {
            max_tables: self.max_tables,
            max_shards: self.max_shards,
            max_wcu: self.max_wcu,
            max_rcu: self.max_rcu,
            max_bytes_per_sec: self.max_bytes_per_sec,
            max_concurrent_inflight: self.max_concurrent_inflight,
            max_memtable_bytes: self.max_memtable_bytes,
            max_cache_bytes: self.max_cache_bytes,
        }
    }
}

fn tier(s: &str) -> ApiResult<pb::TenantTier> {
    match s {
        "SHARED" => Ok(pb::TenantTier::Shared),
        "DEDICATED" => Ok(pb::TenantTier::Dedicated),
        _ => Err(ApiError::invalid(format!(
            "tier {s:?}: SHARED or DEDICATED"
        ))),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTenantBody {
    tenant_id: String,
    #[serde(default)]
    tier: Option<String>,
    #[serde(default)]
    quotas: Option<QuotasBody>,
}

async fn create_tenant(
    State(st): State<AppState>,
    Json(b): Json<CreateTenantBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let req = pb::CreateTenantRequest {
        tenant_id: b.tenant_id.trim().to_owned(),
        tier: tier(b.tier.as_deref().unwrap_or("SHARED"))? as i32,
        quotas: b.quotas.as_ref().map(QuotasBody::pb),
        ..Default::default()
    };
    st.control
        .tenants(|mut c| {
            let req = req.clone();
            async move { c.create_tenant(req).await }
        })
        .await?;
    let t = tenant_record(&st, &req.tenant_id).await?;
    Ok((StatusCode::CREATED, Json(tenant_json(&st, &t))))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateTenantBody {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    tier: Option<String>,
    #[serde(default)]
    quotas: Option<QuotasBody>,
}

async fn update_tenant(
    State(st): State<AppState>,
    Path(id): Path<String>,
    Json(b): Json<UpdateTenantBody>,
) -> ApiResult<Json<Value>> {
    let status = match b.status.as_deref() {
        None => None,
        Some("ACTIVE") => Some(pb::TenantStatus::Active as i32),
        Some("SUSPENDED") => Some(pb::TenantStatus::Suspended as i32),
        Some(s) => {
            return Err(ApiError::invalid(format!(
                "status {s:?}: ACTIVE or SUSPENDED"
            )));
        }
    };
    let req = pb::UpdateTenantRequest {
        tenant_id: id.clone(),
        status,
        tier: b.tier.as_deref().map(tier).transpose()?.map(|t| t as i32),
        quotas: b.quotas.as_ref().map(QuotasBody::pb),
        ..Default::default()
    };
    st.control
        .tenants(|mut c| {
            let req = req.clone();
            async move { c.update_tenant(req).await }
        })
        .await?;
    let t = tenant_record(&st, &id).await?;
    Ok(Json(tenant_json(&st, &t)))
}

async fn delete_tenant(
    State(st): State<AppState>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    let req = pb::DeleteTenantRequest {
        tenant_id: id.clone(),
    };
    st.control
        .tenants(|mut c| {
            let req = req.clone();
            async move { c.delete_tenant(req).await }
        })
        .await?;
    st.customer_sessions.remove_where(|s| s.tenant_id == id);
    Ok(StatusCode::NO_CONTENT)
}

// ---- keys (shared with the customer API) ----

pub(crate) async fn list_keys(st: &AppState, tenant: &str) -> ApiResult<Vec<Value>> {
    let mut v = st
        .meta
        .list::<ApiKeyRecord>(&st.meta.keys().tenant_api_keys(tenant))
        .await?;
    v.sort_by_key(|k| std::cmp::Reverse(k.value.created_at_ms));
    Ok(v.iter().map(|k| key_json(&k.value)).collect())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateKeyBody {
    role: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    expires_at_ms: Option<i64>,
}

pub(crate) async fn mint_key(st: &AppState, tenant: &str, b: CreateKeyBody) -> ApiResult<Value> {
    let role = match b.role.as_str() {
        "READ_ONLY" => pb::ApiKeyRole::ReadOnly,
        "READ_WRITE" => pb::ApiKeyRole::ReadWrite,
        "TENANT_ADMIN" => pb::ApiKeyRole::TenantAdmin,
        r => {
            return Err(ApiError::invalid(format!(
                "role {r:?}: READ_ONLY, READ_WRITE or TENANT_ADMIN"
            )));
        }
    };
    let req = pb::CreateApiKeyRequest {
        tenant_id: tenant.to_owned(),
        role: role as i32,
        description: b.description,
        expires_at_ms: b.expires_at_ms.unwrap_or(0),
    };
    let r = st
        .control
        .tenants(|mut c| {
            let req = req.clone();
            async move { c.create_api_key(req).await }
        })
        .await?;
    let key_id = r.key.map(|k| k.key_id).unwrap_or_default();
    let rec = st
        .meta
        .get::<ApiKeyRecord>(&st.meta.keys().api_key(tenant, &key_id))
        .await?
        .map(|v| key_json(&v.value));
    Ok(json!({ "key": rec, "api_key": r.api_key }))
}

pub(crate) async fn revoke(st: &AppState, tenant: &str, key_id: &str) -> ApiResult<()> {
    let req = pb::RevokeApiKeyRequest {
        tenant_id: tenant.to_owned(),
        key_id: key_id.to_owned(),
    };
    st.control
        .tenants(|mut c| {
            let req = req.clone();
            async move { c.revoke_api_key(req).await }
        })
        .await?;
    st.customer_sessions
        .remove_where(|s| s.tenant_id == tenant && s.key_id == key_id);
    Ok(())
}

async fn keys(State(st): State<AppState>, Path(t): Path<String>) -> ApiResult<Json<Value>> {
    Ok(Json(json!({ "keys": list_keys(&st, &t).await? })))
}

async fn create_key(
    State(st): State<AppState>,
    Path(t): Path<String>,
    Json(b): Json<CreateKeyBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    Ok((StatusCode::CREATED, Json(mint_key(&st, &t, b).await?)))
}

async fn revoke_key(
    State(st): State<AppState>,
    Path((t, k)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    revoke(&st, &t, &k).await?;
    Ok(StatusCode::NO_CONTENT)
}

// ---- tables ----

async fn tables(State(st): State<AppState>, Path(t): Path<String>) -> ApiResult<Json<Value>> {
    let tables: Vec<TableRecord> = st
        .meta
        .list::<TableRecord>(&st.meta.keys().tenant_tables(&t))
        .await?
        .into_iter()
        .map(|v| v.value)
        .collect();
    let ids: Vec<String> = tables.iter().map(|t| t.table_id.clone()).collect();
    let c = Cluster::load(&st.meta, Scope::Tables(&ids)).await?;
    let out: Vec<Value> = tables
        .iter()
        .map(|t| {
            let shards = c.table_shards(t);
            let mut v = serde_json::to_value(t).expect("JSON");
            v["health"] = json!(c.rollup(shards.iter().copied()));
            v["shard_health"] = c.health_counts(shards.iter().copied());
            v
        })
        .collect();
    Ok(Json(json!({ "tables": out })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTableBody {
    table_name: String,
    #[serde(default)]
    durability_mode: Option<String>,
    #[serde(default)]
    non_ha_wal_sync: Option<String>,
    #[serde(default)]
    shard_count: u32,
    #[serde(default)]
    default_ttl_sec: u64,
}

async fn create_table(
    State(st): State<AppState>,
    Path(t): Path<String>,
    Json(b): Json<CreateTableBody>,
) -> ApiResult<(StatusCode, Json<Value>)> {
    let mode = match b.durability_mode.as_deref() {
        None | Some("HA_MULTI_AZ") => pb::DurabilityMode::HaMultiAz,
        Some("NON_HA_SINGLE_NODE") => pb::DurabilityMode::NonHaSingleNode,
        Some(m) => {
            return Err(ApiError::invalid(format!(
                "durability_mode {m:?}: HA_MULTI_AZ or NON_HA_SINGLE_NODE"
            )));
        }
    };
    let sync = match b.non_ha_wal_sync.as_deref() {
        None => pb::NonHaWalSync::Unspecified,
        Some("FSYNC") => pb::NonHaWalSync::Fsync,
        Some("BUFFERED") => pb::NonHaWalSync::Buffered,
        Some(m) => {
            return Err(ApiError::invalid(format!(
                "non_ha_wal_sync {m:?}: FSYNC or BUFFERED"
            )));
        }
    };
    let req = pb::CreateTableRequest {
        tenant: Some(pb::TenantContext {
            tenant_id: t.clone(),
            ..Default::default()
        }),
        table_name: b.table_name,
        durability_mode: mode as i32,
        non_ha_wal_sync: sync as i32,
        shard_count: b.shard_count,
        default_ttl_seconds: b.default_ttl_sec,
        ..Default::default()
    };
    let r = st
        .control
        .admin(|mut c| {
            let req = req.clone();
            async move { c.create_table(req).await }
        })
        .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "table_name": r.table_name, "table_id": r.table_id, "status": r.status })),
    ))
}

async fn delete_table(
    State(st): State<AppState>,
    Path((t, name)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let req = pb::DeleteTableRequest {
        tenant: Some(pb::TenantContext {
            tenant_id: t,
            ..Default::default()
        }),
        table_name: name,
        if_exists: false,
    };
    st.control
        .admin(|mut c| {
            let req = req.clone();
            async move { c.delete_table(req).await }
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// A table's shard map with health; `redact` for the customer view.
pub(crate) async fn table_health(
    st: &AppState,
    tenant: &str,
    name: &str,
    redact: bool,
) -> ApiResult<Value> {
    let table = st
        .meta
        .get::<TableRecord>(&st.meta.keys().table(tenant, name))
        .await?
        .map(|v| v.value)
        .ok_or_else(|| ApiError::not_found(format!("table {name}")))?;
    let c = Cluster::load(
        &st.meta,
        Scope::Tables(std::slice::from_ref(&table.table_id)),
    )
    .await?;
    let shards = c.table_shards(&table);
    Ok(json!({
        "table": table,
        "health": c.rollup(shards.iter().copied()),
        "by_health": c.health_counts(shards.iter().copied()),
        "shards": shards.iter().map(|s| c.shard_view(s, redact)).collect::<Vec<_>>(),
    }))
}

async fn table_shards(
    State(st): State<AppState>,
    Path((t, name)): Path<(String, String)>,
) -> ApiResult<Json<Value>> {
    Ok(Json(table_health(&st, &t, &name, false).await?))
}
