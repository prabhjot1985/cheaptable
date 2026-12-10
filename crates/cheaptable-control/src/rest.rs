//! REST table API (spec §5.2.A), reached through the proxy at
//! `https://<tenant>.<base domain>/v1/tables` by `TenantAdmin` credentials
//! (reads: any role). The tenant is the proxy's `x-ct-tenant` header.
//!
//! | Request | Does |
//! | :--- | :--- |
//! | `POST /v1/tables` | `CreateTable`: `{"table_name", "durability_mode"?, "non_ha_wal_sync"?, "shard_count"?, "default_ttl_sec"?, "idle_park_after_seconds"?, "if_not_exists"?, "tags"?}` |
//! | `GET /v1/tables?prefix&cursor&limit` | `ListTables` |
//! | `GET /v1/tables/{t}` | `GetTable` |
//! | `PATCH /v1/tables/{t}` | `UpdateTable`: `{"default_ttl_sec"?, "idle_park_after_seconds"?, "tags"?}` |
//! | `DELETE /v1/tables/{t}[?if_exists=true]` | `DeleteTable` |
//!
//! Tables are answered as stored (`TableRecord`); errors as
//! `{"code", "message"}` with `x-ct-code`.

use std::collections::HashMap;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use cheaptable_proto::v1 as pb;
use serde::Deserialize;
use serde_json::json;

use crate::audit::Actor;
use crate::error::ControlError;
use crate::service::ControlService;
use crate::service::table_resource;

pub fn router(svc: ControlService) -> Router {
    Router::new()
        .route("/v1/tables", get(list).post(create))
        .route(
            "/v1/tables/{table}",
            get(get_one).patch(update).delete(delete),
        )
        .with_state(svc)
}

struct ApiError(StatusCode, String, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut r = (
            self.0,
            axum::Json(json!({ "code": self.1, "message": self.2 })),
        )
            .into_response();
        if let Ok(v) = HeaderValue::from_str(&self.1) {
            r.headers_mut().insert("x-ct-code", v);
        }
        r
    }
}

async fn fail(svc: &ControlService, e: ControlError) -> ApiError {
    let s = svc.status(e).await;
    let code = s
        .metadata()
        .get("x-ct-code")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("Internal")
        .to_owned();
    let status = match s.code() {
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        tonic::Code::AlreadyExists | tonic::Code::Aborted | tonic::Code::FailedPrecondition => {
            StatusCode::CONFLICT
        }
        tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
        tonic::Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
        tonic::Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    ApiError(status, code, s.message().to_owned())
}

fn invalid(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, "InvalidInput".into(), msg.into())
}

fn tenant(headers: &HeaderMap) -> Result<Option<pb::TenantContext>, ApiError> {
    let id = headers
        .get(crate::apg::TENANT_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| invalid("no tenant: call through the proxy"))?;
    Ok(Some(pb::TenantContext {
        tenant_id: id.to_owned(),
        ..Default::default()
    }))
}

fn body<T: for<'de> Deserialize<'de>>(b: &Bytes) -> Result<T, ApiError> {
    serde_json::from_slice(b).map_err(|e| invalid(format!("request body: {e}")))
}

fn table_json(t: &cheaptable_meta::TableRecord) -> Response {
    axum::Json(serde_json::to_value(t).expect("JSON")).into_response()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    table_name: String,
    #[serde(default)]
    durability_mode: Option<String>,
    #[serde(default)]
    non_ha_wal_sync: Option<String>,
    #[serde(default)]
    shard_count: u32,
    #[serde(default)]
    default_ttl_sec: u64,
    #[serde(default)]
    idle_park_after_seconds: u64,
    #[serde(default)]
    if_not_exists: bool,
    #[serde(default)]
    tags: HashMap<String, String>,
}

async fn create(State(svc): State<ControlService>, headers: HeaderMap, b: Bytes) -> Response {
    let run = async {
        let b: CreateBody = body(&b)?;
        let mode = match b.durability_mode.as_deref() {
            None | Some("HA_MULTI_AZ") => pb::DurabilityMode::HaMultiAz,
            Some("NON_HA_SINGLE_NODE") => pb::DurabilityMode::NonHaSingleNode,
            Some(m) => {
                return Err(invalid(format!(
                    "durability_mode {m:?}: HA_MULTI_AZ or NON_HA_SINGLE_NODE"
                )));
            }
        };
        let sync = match b.non_ha_wal_sync.as_deref() {
            None => pb::NonHaWalSync::Unspecified,
            Some("FSYNC") => pb::NonHaWalSync::Fsync,
            Some("BUFFERED") => pb::NonHaWalSync::Buffered,
            Some(m) => return Err(invalid(format!("non_ha_wal_sync {m:?}: FSYNC or BUFFERED"))),
        };
        let req = pb::CreateTableRequest {
            tenant: tenant(&headers)?,
            table_name: b.table_name,
            durability_mode: mode as i32,
            non_ha_wal_sync: sync as i32,
            shard_count: b.shard_count,
            default_ttl_seconds: b.default_ttl_sec,
            idle_park_after_seconds: b.idle_park_after_seconds,
            if_not_exists: b.if_not_exists,
            tags: b.tags,
            ..Default::default()
        };
        let res = svc.controller().create_table(&req).await;
        Actor::from_headers(&headers).record(
            "CreateTable",
            &table_resource(&req.tenant, &req.table_name),
            &res,
        );
        match res {
            Ok(t) => Ok((StatusCode::CREATED, table_json(&t)).into_response()),
            Err(e) => Err(fail(&svc, e).await),
        }
    };
    run.await.unwrap_or_else(IntoResponse::into_response)
}

async fn list(
    State(svc): State<ControlService>,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let run = async {
        let t = tenant(&headers)?.unwrap().tenant_id;
        let limit = match q.get("limit") {
            None => 0,
            Some(l) => l.parse().map_err(|_| invalid("limit must be a number"))?,
        };
        let empty = String::new();
        let res = svc
            .controller()
            .list_tables(
                &t,
                q.get("prefix").unwrap_or(&empty),
                q.get("cursor").unwrap_or(&empty),
                limit,
            )
            .await;
        match res {
            Ok((tables, next)) => {
                Ok(axum::Json(json!({ "tables": tables, "next_cursor": next })).into_response())
            }
            Err(e) => Err(fail(&svc, e).await),
        }
    };
    run.await.unwrap_or_else(IntoResponse::into_response)
}

async fn get_one(
    State(svc): State<ControlService>,
    headers: HeaderMap,
    Path(table): Path<String>,
) -> Response {
    let run = async {
        let t = tenant(&headers)?.unwrap().tenant_id;
        match svc.controller().get_table(&t, &table).await {
            Ok(v) => Ok(table_json(&v.value)),
            Err(e) => Err(fail(&svc, e).await),
        }
    };
    run.await.unwrap_or_else(IntoResponse::into_response)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateBody {
    #[serde(default)]
    default_ttl_sec: Option<u64>,
    #[serde(default)]
    idle_park_after_seconds: Option<u64>,
    #[serde(default)]
    tags: HashMap<String, String>,
}

async fn update(
    State(svc): State<ControlService>,
    headers: HeaderMap,
    Path(table): Path<String>,
    b: Bytes,
) -> Response {
    let run = async {
        let b: UpdateBody = body(&b)?;
        let req = pb::UpdateTableRequest {
            tenant: tenant(&headers)?,
            table_name: table,
            default_ttl_sec: b.default_ttl_sec,
            idle_park_after_seconds: b.idle_park_after_seconds,
            tags: b.tags,
            ..Default::default()
        };
        let res = svc.controller().update_table(&req).await;
        Actor::from_headers(&headers).record(
            "UpdateTable",
            &table_resource(&req.tenant, &req.table_name),
            &res,
        );
        match res {
            Ok(t) => Ok(table_json(&t)),
            Err(e) => Err(fail(&svc, e).await),
        }
    };
    run.await.unwrap_or_else(IntoResponse::into_response)
}

async fn delete(
    State(svc): State<ControlService>,
    headers: HeaderMap,
    Path(table): Path<String>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let run = async {
        let t = tenant(&headers)?.unwrap().tenant_id;
        let if_exists = q.get("if_exists").is_some_and(|v| v == "true");
        let res = svc.controller().delete_table(&t, &table, if_exists).await;
        Actor::from_headers(&headers).record(
            "DeleteTable",
            &format!("tenant/{t}/table/{table}"),
            &res,
        );
        match res {
            Ok(()) => Ok(StatusCode::NO_CONTENT.into_response()),
            Err(e) => Err(fail(&svc, e).await),
        }
    };
    run.await.unwrap_or_else(IntoResponse::into_response)
}
