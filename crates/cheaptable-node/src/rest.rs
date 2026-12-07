//! JSON REST data plane (spec §6.3), served beside gRPC on the API listener.
//!
//! The PartitionKey is a path segment, so the proxy routes every request
//! without reading its body (`valkv-apg`: shard map from `path_segment:3`,
//! key from `path_segment:5`):
//!
//! | Operation | Request |
//! | :--- | :--- |
//! | Insert | `POST /v1/tables/{t}/partitions/{pk}/entities` `{"RowKey", "properties", "expires_at_ms"?}` |
//! | Get | `GET .../partitions/{pk}/entities/{rk}?select=a,b` |
//! | Replace / upsert | `PUT .../entities/{rk}[?mode=upsert]` `{"properties", "expires_at_ms"?}` |
//! | Merge / upsert | `PATCH .../entities/{rk}[?mode=upsert]` |
//! | Delete | `DELETE .../entities/{rk}` |
//! | Query | `GET .../partitions/{pk}/entities?rk_start&rk_end&limit&cursor` |
//! | Batch (EGT) | `POST .../partitions/{pk}/batch` `{"operations": [{"op", "RowKey", "properties", "if_match"}]}` |
//!
//! `If-Match` is honoured on replace, merge and delete; writes answer with
//! `ETag`. Path segments are percent-decoded.
//!
//! Property values: JSON strings, booleans, integers (`Int64`) and other
//! numbers (`Double`) as themselves; other types tagged:
//! `{"$binary": "<base64>"}`, `{"$datetime": <epoch ms>}`, `{"$guid": "<uuid>"}`.
//!
//! Errors: `{"code", "message"}` with the status below, `x-ct-code`, and on
//! an EGT `failed_op`. A request routed at an epoch this node does not serve
//! answers `503` with `x-ct-stale-epoch` (see [`crate::routing`]).
//!
//! | Code | Status |
//! | :--- | :--- |
//! | `ResourceNotFound` | 404 |
//! | `EntityAlreadyExists` | 409 |
//! | `PreconditionFailed` | 412 |
//! | `InvalidInput`, `PartitionKeyRequired`, `CrossPartitionBatchNotSupported` | 400 |
//! | `AuthorizationFailure` | 403 |
//! | `WRONG_SHARD` | 421 |
//! | `STALE_EPOCH` | 503 + `x-ct-stale-epoch` |
//! | `ShardUnavailable` | 503 |

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use cheaptable_core::entity::PropertyValue;
use cheaptable_core::value::StoredValue;
use serde::Deserialize;
use serde_json::{Map, Number, Value, json};

use crate::error::NodeError;
use crate::node::Node;
use crate::ops::{IfMatch, OpError, WriteKind, WriteOp, format_etag, parse_if_match};
use crate::routing::{CURRENT_EPOCH_HEADER, ProxyHeaders, STALE_HEADER, current_epoch, stale_hint};
use crate::service::{Core, Failed, decode_cursor, encode_cursor, run_query};
use crate::shard::Shard;

/// Largest REST request body: a 4 MB EGT in JSON, with room for encoding.
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

pub fn router(node: Arc<Node>) -> Router {
    Router::new()
        .route(
            "/v1/tables/{table}/partitions/{pk}/entities",
            post(insert).get(query),
        )
        .route(
            "/v1/tables/{table}/partitions/{pk}/entities/{rk}",
            get(get_entity)
                .put(put_entity)
                .patch(patch_entity)
                .delete(delete_entity),
        )
        .route("/v1/tables/{table}/partitions/{pk}/batch", post(batch))
        .layer(axum::extract::DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(Core::new(node))
}

/// An error answer.
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    stale: Option<u64>,
    current: Option<u64>,
    failed_op: Option<usize>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            stale: None,
            current: None,
            failed_op: None,
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "InvalidInput", message)
    }

    fn node(e: NodeError, expected: u64) -> Self {
        let stale = stale_hint(&e, expected);
        let current = current_epoch(&e);
        let msg = e.to_string();
        let mut out = match e {
            NodeError::Op(op) => op_error(op),
            NodeError::Batch { index, source } => {
                let mut a = op_error(source);
                a.message = format!("operation {index}: {}", a.message);
                a.failed_op = Some(index);
                a
            }
            NodeError::WrongShard { .. } => {
                Self::new(StatusCode::MISDIRECTED_REQUEST, "WRONG_SHARD", msg)
            }
            NodeError::PermissionDenied => {
                Self::new(StatusCode::FORBIDDEN, "AuthorizationFailure", msg)
            }
            NodeError::Storage(cheaptable_storage::StorageError::Core(c)) => {
                Self::invalid(c.to_string())
            }
            _ if stale.is_some() => Self::new(StatusCode::SERVICE_UNAVAILABLE, "STALE_EPOCH", msg),
            NodeError::Storage(_) | NodeError::Wal(_) => {
                tracing::error!(error = %msg, "internal error");
                Self::new(StatusCode::SERVICE_UNAVAILABLE, "ShardUnavailable", msg)
            }
            _ => Self::new(StatusCode::SERVICE_UNAVAILABLE, "ShardUnavailable", msg),
        };
        out.stale = stale;
        out.current = current;
        out
    }
}

fn op_error(e: OpError) -> ApiError {
    let msg = e.to_string();
    match e {
        OpError::NotFound => ApiError::new(StatusCode::NOT_FOUND, "ResourceNotFound", msg),
        OpError::AlreadyExists => ApiError::new(StatusCode::CONFLICT, "EntityAlreadyExists", msg),
        OpError::PreconditionFailed => {
            ApiError::new(StatusCode::PRECONDITION_FAILED, "PreconditionFailed", msg)
        }
        OpError::Invalid(m) => ApiError::invalid(m),
    }
}

impl From<Failed> for ApiError {
    fn from(f: Failed) -> Self {
        ApiError::node(f.error, f.expected)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut body = json!({ "code": self.code, "message": self.message });
        if let Some(i) = self.failed_op {
            body["failed_op"] = json!(i);
        }
        let mut r = (self.status, axum::Json(body)).into_response();
        let h = r.headers_mut();
        h.insert("x-ct-code", HeaderValue::from_static(self.code));
        if let Some(e) = self.stale {
            h.insert(STALE_HEADER, HeaderValue::from(e));
        }
        if let Some(e) = self.current {
            h.insert(CURRENT_EPOCH_HEADER, HeaderValue::from(e));
        }
        if let Some(i) = self.failed_op {
            h.insert("x-ct-failed-op", HeaderValue::from(i));
        }
        r
    }
}

type ApiResult = Result<Response, ApiError>;

/// The shard for `table`/`pk`: the proxy's headers, else the hosted shard of
/// that table owning `pk` (direct clients).
async fn shard_for(
    core: &Core,
    headers: &HeaderMap,
    table: &str,
    pk: &str,
) -> Result<(Arc<Shard>, u64), ApiError> {
    if pk.is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "PartitionKeyRequired",
            "PartitionKey is required",
        ));
    }
    let hdr = ProxyHeaders::parse(|n| headers.get(n).and_then(|v| v.to_str().ok()))
        .map_err(|e| ApiError::node(e, 0))?;
    let (shard, expected) = match &hdr.target {
        Some(_) => core.resolve(&hdr, None, None).await?,
        None => {
            if core.node.is_killed() {
                return Err(ApiError::node(
                    NodeError::Unavailable("node is down".into()),
                    0,
                ));
            }
            let s = core
                .node
                .find_shard(table, hdr.tenant.as_deref(), pk)
                .map_err(|e| ApiError::node(e, 0))?;
            (s, 0)
        }
    };
    if !shard.table_name.is_empty() && shard.table_name != table {
        return Err(ApiError::node(
            NodeError::WrongShard {
                shard_id: shard.shard_id(),
            },
            expected,
        ));
    }
    if !shard.owns(pk) {
        return Err(ApiError::node(
            NodeError::WrongShard {
                shard_id: shard.shard_id(),
            },
            expected,
        ));
    }
    Ok((shard, expected))
}

async fn write(
    core: &Core,
    headers: &HeaderMap,
    table: &str,
    pk: &str,
    ops: Vec<WriteOp>,
    egt: bool,
) -> Result<Vec<Option<u64>>, ApiError> {
    let (shard, expected) = shard_for(core, headers, table, pk).await?;
    core.write(shard, ops, egt)
        .await
        .map_err(|e| ApiError::node(e, expected))
}

fn if_match(headers: &HeaderMap) -> Result<Option<IfMatch>, ApiError> {
    match headers.get("if-match") {
        None => Ok(None),
        Some(v) => {
            let s = v
                .to_str()
                .map_err(|_| ApiError::invalid("If-Match is not text"))?;
            parse_if_match(s).map(Some).map_err(op_error)
        }
    }
}

fn parse_body<T: for<'de> Deserialize<'de>>(body: &Bytes) -> Result<T, ApiError> {
    serde_json::from_slice(body).map_err(|e| ApiError::invalid(format!("request body: {e}")))
}

fn with_etag(status: StatusCode, etag: Option<u64>, body: Value) -> Response {
    let mut r = (status, axum::Json(body)).into_response();
    if let Some(e) = etag
        && let Ok(v) = HeaderValue::from_str(&format_etag(e))
    {
        r.headers_mut().insert("etag", v);
    }
    r
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InsertBody {
    #[serde(rename = "PartitionKey", default)]
    partition_key: Option<String>,
    #[serde(rename = "RowKey")]
    row_key: String,
    #[serde(default)]
    properties: Map<String, Value>,
    #[serde(default)]
    expires_at_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EntityBody {
    #[serde(default)]
    properties: Map<String, Value>,
    #[serde(default)]
    expires_at_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchBody {
    operations: Vec<BatchOpBody>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchOpBody {
    op: String,
    #[serde(rename = "RowKey")]
    row_key: String,
    #[serde(default)]
    properties: Map<String, Value>,
    #[serde(default)]
    if_match: Option<String>,
    #[serde(default)]
    expires_at_ms: Option<i64>,
}

fn upsert_mode(q: &HashMap<String, String>) -> Result<bool, ApiError> {
    match q.get("mode").map(String::as_str) {
        None | Some("") => Ok(false),
        Some("upsert") => Ok(true),
        Some(m) => Err(ApiError::invalid(format!(
            "mode must be \"upsert\", not {m:?}"
        ))),
    }
}

async fn insert(
    State(core): State<Core>,
    Path((table, pk)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let b: InsertBody = parse_body(&body)?;
    if b.partition_key.as_ref().is_some_and(|p| *p != pk) {
        return Err(ApiError::invalid(
            "PartitionKey in the body differs from the path",
        ));
    }
    let op = WriteOp {
        kind: WriteKind::Insert,
        pk: pk.clone(),
        rk: b.row_key,
        properties: from_json_props(b.properties)?,
        expires_at_ms: b.expires_at_ms,
        if_match: None,
    };
    let etags = write(&core, &headers, &table, &pk, vec![op], false).await?;
    Ok(with_etag(
        StatusCode::CREATED,
        etags[0],
        json!({ "etag": etags[0].map(format_etag) }),
    ))
}

async fn put_entity(
    State(core): State<Core>,
    Path((table, pk, rk)): Path<(String, String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let kind = if upsert_mode(&q)? {
        WriteKind::UpsertReplace
    } else {
        WriteKind::Update
    };
    write_entity(core, table, pk, rk, kind, headers, body).await
}

async fn patch_entity(
    State(core): State<Core>,
    Path((table, pk, rk)): Path<(String, String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let kind = if upsert_mode(&q)? {
        WriteKind::UpsertMerge
    } else {
        WriteKind::Merge
    };
    write_entity(core, table, pk, rk, kind, headers, body).await
}

async fn write_entity(
    core: Core,
    table: String,
    pk: String,
    rk: String,
    kind: WriteKind,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let b: EntityBody = parse_body(&body)?;
    let upsert = matches!(kind, WriteKind::UpsertReplace | WriteKind::UpsertMerge);
    let im = if_match(&headers)?;
    if upsert && im.is_some() {
        return Err(ApiError::invalid("an upsert takes no If-Match"));
    }
    let op = WriteOp {
        kind,
        pk: pk.clone(),
        rk,
        properties: from_json_props(b.properties)?,
        expires_at_ms: b.expires_at_ms,
        if_match: im,
    };
    let etags = write(&core, &headers, &table, &pk, vec![op], false).await?;
    Ok(with_etag(
        StatusCode::OK,
        etags[0],
        json!({ "etag": etags[0].map(format_etag) }),
    ))
}

async fn delete_entity(
    State(core): State<Core>,
    Path((table, pk, rk)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> ApiResult {
    let op = WriteOp {
        kind: WriteKind::Delete,
        pk: pk.clone(),
        rk,
        properties: BTreeMap::new(),
        expires_at_ms: None,
        if_match: if_match(&headers)?,
    };
    write(&core, &headers, &table, &pk, vec![op], false).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn get_entity(
    State(core): State<Core>,
    Path((table, pk, rk)): Path<(String, String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> ApiResult {
    let (shard, expected) = shard_for(&core, &headers, &table, &pk).await?;
    let v = shard
        .get(&pk, &rk)
        .await
        .map_err(|e| ApiError::node(e, expected))?
        .ok_or_else(|| op_error(OpError::NotFound))?;
    let select: Option<BTreeSet<&str>> = q
        .get("select")
        .filter(|s| !s.is_empty())
        .map(|s| s.split(',').map(str::trim).collect());
    let etag = v.etag;
    Ok(with_etag(
        StatusCode::OK,
        Some(etag),
        to_json_entity(&pk, &rk, v, select.as_ref()),
    ))
}

async fn query(
    State(core): State<Core>,
    Path((table, pk)): Path<(String, String)>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> ApiResult {
    let (shard, expected) = shard_for(&core, &headers, &table, &pk).await?;
    let resume = match q.get("cursor").filter(|c| !c.is_empty()) {
        Some(c) => {
            let raw = URL_SAFE_NO_PAD
                .decode(c)
                .map_err(|_| ApiError::invalid("malformed continuation token"))?;
            Some(decode_cursor(&pk, &raw).map_err(|s| ApiError::invalid(s.message()))?)
        }
        None => None,
    };
    let limit = match q.get("limit") {
        None => 0,
        Some(l) => l
            .parse::<u32>()
            .map_err(|_| ApiError::invalid("limit must be a number"))?,
    };
    let page = run_query(
        &shard,
        &pk,
        resume.as_deref().or(q.get("rk_start").map(String::as_str)),
        q.get("rk_end").map(String::as_str),
        limit,
    )
    .await
    .map_err(|e| ApiError::node(e, expected))?;
    let next = page
        .next_rk
        .map(|rk| URL_SAFE_NO_PAD.encode(encode_cursor(&pk, &rk)));
    let entities: Vec<Value> = page
        .entities
        .into_iter()
        .map(|(rk, v)| to_json_entity(&pk, &rk, v, None))
        .collect();
    let mut r = axum::Json(json!({ "entities": entities, "next_cursor": next })).into_response();
    if let Some(n) = next.and_then(|n| HeaderValue::from_str(&n).ok()) {
        r.headers_mut().insert("x-ct-next-cursor", n);
    }
    Ok(r)
}

async fn batch(
    State(core): State<Core>,
    Path((table, pk)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let b: BatchBody = parse_body(&body)?;
    let mut ops = Vec::with_capacity(b.operations.len());
    for (i, o) in b.operations.into_iter().enumerate() {
        let at = |mut e: ApiError| {
            e.message = format!("operation {i}: {}", e.message);
            e.failed_op = Some(i);
            e
        };
        let kind = match o.op.as_str() {
            "insert" => WriteKind::Insert,
            "update" => WriteKind::Update,
            "merge" => WriteKind::Merge,
            "upsert_replace" => WriteKind::UpsertReplace,
            "upsert_merge" => WriteKind::UpsertMerge,
            "delete" => WriteKind::Delete,
            other => {
                return Err(at(ApiError::invalid(format!(
                    "unknown op {other:?} (insert, update, merge, upsert_replace, upsert_merge, delete)"
                ))));
            }
        };
        let if_match = o
            .if_match
            .as_deref()
            .map(parse_if_match)
            .transpose()
            .map_err(|e| at(op_error(e)))?;
        ops.push(WriteOp {
            kind,
            pk: pk.clone(),
            rk: o.row_key,
            properties: if kind == WriteKind::Delete {
                BTreeMap::new()
            } else {
                from_json_props(o.properties).map_err(at)?
            },
            expires_at_ms: o.expires_at_ms,
            if_match,
        });
    }
    let etags = write(&core, &headers, &table, &pk, ops, true).await?;
    let etags: Vec<Option<String>> = etags.into_iter().map(|e| e.map(format_etag)).collect();
    Ok(axum::Json(json!({ "etags": etags })).into_response())
}

// ---- property values ----

fn from_json_props(m: Map<String, Value>) -> Result<BTreeMap<String, PropertyValue>, ApiError> {
    m.into_iter()
        .map(|(k, v)| {
            let p = from_json_value(v)
                .map_err(|e| ApiError::invalid(format!("property {k:?}: {e}")))?;
            Ok((k, p))
        })
        .collect()
}

pub fn from_json_value(v: Value) -> Result<PropertyValue, String> {
    Ok(match v {
        Value::String(s) => PropertyValue::String(s),
        Value::Bool(b) => PropertyValue::Boolean(b),
        Value::Number(n) => match n.as_i64() {
            Some(i) => PropertyValue::Int64(i),
            None if n.is_u64() => return Err(format!("{n} does not fit in Int64")),
            None => PropertyValue::Double(n.as_f64().ok_or("not a number")?),
        },
        Value::Object(o) if o.len() == 1 => {
            let (tag, inner) = o.into_iter().next().unwrap();
            match (tag.as_str(), inner) {
                ("$binary", Value::String(b)) => PropertyValue::Binary(
                    STANDARD
                        .decode(b)
                        .map_err(|_| "$binary must be base64".to_owned())?,
                ),
                ("$datetime", Value::Number(n)) => {
                    PropertyValue::DateTime(n.as_i64().ok_or("$datetime is epoch ms")?)
                }
                ("$guid", Value::String(g)) => PropertyValue::Guid(
                    *uuid::Uuid::parse_str(&g)
                        .map_err(|_| "$guid must be a UUID".to_owned())?
                        .as_bytes(),
                ),
                (t, _) => {
                    return Err(format!(
                        "unknown or malformed typed value {t:?} ($binary, $datetime, $guid)"
                    ));
                }
            }
        }
        Value::Null => return Err("null is not a value; leave the property out".into()),
        _ => return Err("arrays and objects are not values".into()),
    })
}

pub fn to_json_value(p: PropertyValue) -> Value {
    match p {
        PropertyValue::String(s) => Value::String(s),
        PropertyValue::Boolean(b) => Value::Bool(b),
        PropertyValue::Int64(i) => Value::Number(i.into()),
        PropertyValue::Double(d) => Number::from_f64(d).map_or_else(
            // NaN and infinities have no JSON number.
            || json!({ "$double": d.to_string() }),
            Value::Number,
        ),
        PropertyValue::Binary(b) => json!({ "$binary": STANDARD.encode(b) }),
        PropertyValue::DateTime(ms) => json!({ "$datetime": ms }),
        PropertyValue::Guid(g) => json!({ "$guid": uuid::Uuid::from_bytes(g).to_string() }),
    }
}

fn to_json_entity(pk: &str, rk: &str, v: StoredValue, select: Option<&BTreeSet<&str>>) -> Value {
    let props: Map<String, Value> = v
        .properties
        .into_iter()
        .filter(|(k, _)| select.is_none_or(|s| s.contains(k.as_str())))
        .map(|(k, p)| (k, to_json_value(p)))
        .collect();
    let mut e = json!({
        "PartitionKey": pk,
        "RowKey": rk,
        "etag": format_etag(v.etag),
        "properties": props,
    });
    if v.expires_at_ms != 0 {
        e["expires_at_ms"] = json!(v.expires_at_ms);
    }
    e
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn property_values_round_trip() {
        let vals = [
            PropertyValue::String("s".into()),
            PropertyValue::Int64(-1),
            PropertyValue::Int64(i64::MAX),
            PropertyValue::Double(1.0),
            PropertyValue::Double(2.5),
            PropertyValue::Boolean(true),
            PropertyValue::Binary(vec![0, 1, 255]),
            PropertyValue::DateTime(1_733_500_000_000),
            PropertyValue::Guid([7; 16]),
        ];
        for v in vals {
            let j = to_json_value(v.clone());
            let back = from_json_value(serde_json::from_str(&j.to_string()).unwrap()).unwrap();
            assert_eq!(back, v, "{j}");
        }
    }

    #[test]
    fn json_values() {
        assert_eq!(from_json_value(json!(3)).unwrap(), PropertyValue::Int64(3));
        assert_eq!(
            from_json_value(json!(3.5)).unwrap(),
            PropertyValue::Double(3.5)
        );
        for bad in [
            json!(null),
            json!([1]),
            json!({"a": 1, "b": 2}),
            json!({"$binary": "!!"}),
            json!({"$guid": "nope"}),
            json!({"$datetime": "2026-01-01"}),
            json!({"$what": 1}),
            json!(u64::MAX),
        ] {
            assert!(from_json_value(bad.clone()).is_err(), "{bad}");
        }
    }
}
