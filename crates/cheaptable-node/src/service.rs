//! `DataPlane` gRPC service (spec §5.2.B, §5.3).
//!
//! Status mapping (the proxy turns these into HTTP codes in M4):
//!
//! | Condition | gRPC | `x-ct-code` |
//! | :--- | :--- | :--- |
//! | entity exists (Insert) | `ALREADY_EXISTS` | `EntityAlreadyExists` |
//! | entity missing / expired | `NOT_FOUND` | `ResourceNotFound` |
//! | `If-Match` mismatch | `FAILED_PRECONDITION` | `PreconditionFailed` |
//! | route epoch ≠ shard epoch, shard not hosted, or shard closed | `FAILED_PRECONDITION` | `STALE_EPOCH` (+ `x-ct-current-epoch`) |
//! | PK not in the routed shard | `FAILED_PRECONDITION` | `WRONG_SHARD` |
//! | bad input | `INVALID_ARGUMENT` | `InvalidInput` |
//! | shard failed (WAL / storage error) | `UNAVAILABLE` | `ShardUnavailable` |
//!
//! A failed EGT operation also carries `x-ct-failed-op: <index>`.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

use tracing::Instrument;

use cheaptable_core::entity::PropertyValue;
use cheaptable_core::value::StoredValue;
use cheaptable_proto::v1::{
    self, BatchOpType, BatchRequest, BatchResponse, DeleteEntityRequest, DeleteEntityResponse,
    GetEntityRequest, GetEntityResponse, QueryRequest, QueryResponse, ShardRoute, TenantContext,
    UpsertMode, WriteEntityRequest, WriteEntityResponse, data_plane_server::DataPlane,
    property_value::Value as PV,
};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Request, Response, Status};

use crate::error::NodeError;
use crate::node::Node;
use crate::ops::{OpError, WriteKind, WriteOp, format_etag, parse_if_match};
use crate::routing::{CURRENT_EPOCH_HEADER, ProxyHeaders, STALE_HEADER, Target, stale_hint};
use crate::shard::Shard;

pub struct DataPlaneService {
    core: Core,
}

impl DataPlaneService {
    pub fn new(node: Arc<Node>) -> Self {
        Self {
            core: Core::new(node),
        }
    }
}

/// What the gRPC and REST front ends share: finding the shard and running a
/// write on it.
#[derive(Clone)]
pub(crate) struct Core {
    pub node: Arc<Node>,
}

/// A failed request, with the epoch the caller routed by (for the stale hint).
pub(crate) struct Failed {
    pub error: NodeError,
    pub expected: u64,
}

impl From<NodeError> for Failed {
    fn from(error: NodeError) -> Self {
        Failed { error, expected: 0 }
    }
}

impl Core {
    pub fn new(node: Arc<Node>) -> Self {
        Self { node }
    }

    /// The shard a request is for: the proxy's headers, else the body's route.
    pub async fn resolve(
        &self,
        hdr: &ProxyHeaders,
        body_route: Option<&ShardRoute>,
        body_tenant: Option<&TenantContext>,
    ) -> Result<(Arc<Shard>, u64), Failed> {
        let target = match (&hdr.target, body_route) {
            (Some(t), _) => t.clone(),
            (None, Some(r)) => Target {
                table_id: r.table_id.clone(),
                shard_id: r.shard_id,
                expected_epoch: r.expected_epoch,
            },
            (None, None) => {
                return Err(NodeError::Op(OpError::Invalid("route is required".into())).into());
            }
        };
        let tenant = hdr.tenant.as_deref().or_else(|| {
            body_tenant
                .map(|t| t.tenant_id.as_str())
                .filter(|t| !t.is_empty())
        });
        let expected = target.expected_epoch;
        let shard = self
            .node
            .route(&target, tenant)
            .await
            .map_err(|error| Failed { error, expected })?;
        Ok((shard, expected))
    }

    /// Runs `ops` on `shard` (one EGT when `egt`); the ETag of each.
    pub async fn write(
        &self,
        shard: Arc<Shard>,
        ops: Vec<WriteOp>,
        egt: bool,
    ) -> Result<Vec<Option<u64>>, NodeError> {
        // Run in its own task: once a frame is queued it must be applied even if the
        // client goes away, or later writes would wait on the LSN forever.
        // It stays in the request's span (and trace).
        let node = Arc::clone(&self.node);
        let task = tokio::spawn(
            async move {
                let r = shard.write(ops, egt).await;
                // Past its MemTable cap, the tenant's writers wait for a flush.
                node.enforce_memtable_cap(&shard.tenant_id).await;
                r
            }
            .instrument(tracing::Span::current()),
        );
        match tokio::time::timeout(self.node.options().write_timeout, task).await {
            Ok(r) => r.map_err(|e| NodeError::Unavailable(format!("write task failed: {e}")))?,
            // An HA write waiting for a backup: it may still be applied.
            Err(_) => Err(NodeError::Unavailable(
                "write not acknowledged in time; its outcome is unknown".into(),
            )),
        }
    }
}

fn proxy_headers(md: &MetadataMap) -> Result<ProxyHeaders, Status> {
    ProxyHeaders::parse(|name| md.get(name).and_then(|v| v.to_str().ok())).map_err(to_status)
}

fn failed(f: Failed) -> Status {
    to_status_at(f.error, f.expected)
}

impl DataPlaneService {
    async fn write(
        &self,
        hdr: &ProxyHeaders,
        tenant: Option<&TenantContext>,
        route: Option<&ShardRoute>,
        ops: Vec<WriteOp>,
        egt: bool,
    ) -> Result<Vec<Option<u64>>, Status> {
        let (shard, expected) = self
            .core
            .resolve(hdr, route, tenant)
            .await
            .map_err(failed)?;
        self.core
            .write(shard, ops, egt)
            .await
            .map_err(|e| to_status_at(e, expected))
    }

    async fn write_one(
        &self,
        req: Request<WriteEntityRequest>,
        kind: impl FnOnce(UpsertMode) -> Result<WriteKind, Status>,
    ) -> Result<Response<WriteEntityResponse>, Status> {
        let hdr = proxy_headers(req.metadata())?;
        let r = req.into_inner();
        let mode = r.upsert_mode();
        let entity = r.entity.ok_or_else(|| invalid("entity is required"))?;
        let op = write_op(kind(mode)?, entity, r.if_match.as_deref())?;
        let etags = self
            .write(&hdr, r.tenant.as_ref(), r.route.as_ref(), vec![op], false)
            .await?;
        Ok(Response::new(WriteEntityResponse {
            etag: etags[0].map(format_etag).unwrap_or_default(),
        }))
    }
}

#[tonic::async_trait]
impl DataPlane for DataPlaneService {
    async fn insert(
        &self,
        req: Request<WriteEntityRequest>,
    ) -> Result<Response<WriteEntityResponse>, Status> {
        self.write_one(req, |_| Ok(WriteKind::Insert)).await
    }

    async fn update(
        &self,
        req: Request<WriteEntityRequest>,
    ) -> Result<Response<WriteEntityResponse>, Status> {
        self.write_one(req, |_| Ok(WriteKind::Update)).await
    }

    async fn merge(
        &self,
        req: Request<WriteEntityRequest>,
    ) -> Result<Response<WriteEntityResponse>, Status> {
        self.write_one(req, |_| Ok(WriteKind::Merge)).await
    }

    async fn upsert(
        &self,
        req: Request<WriteEntityRequest>,
    ) -> Result<Response<WriteEntityResponse>, Status> {
        self.write_one(req, |m| match m {
            UpsertMode::UpsertReplace | UpsertMode::Unspecified => Ok(WriteKind::UpsertReplace),
            UpsertMode::UpsertMerge => Ok(WriteKind::UpsertMerge),
        })
        .await
    }

    async fn delete(
        &self,
        req: Request<DeleteEntityRequest>,
    ) -> Result<Response<DeleteEntityResponse>, Status> {
        let hdr = proxy_headers(req.metadata())?;
        let r = req.into_inner();
        let op = WriteOp {
            kind: WriteKind::Delete,
            pk: r.partition_key,
            rk: r.row_key,
            properties: BTreeMap::new(),
            expires_at_ms: None,
            if_match: if_match(r.if_match.as_deref())?,
        };
        self.write(&hdr, r.tenant.as_ref(), r.route.as_ref(), vec![op], false)
            .await?;
        Ok(Response::new(DeleteEntityResponse {}))
    }

    async fn get_entity(
        &self,
        req: Request<GetEntityRequest>,
    ) -> Result<Response<GetEntityResponse>, Status> {
        let hdr = proxy_headers(req.metadata())?;
        let r = req.into_inner();
        let (shard, expected) = self
            .core
            .resolve(&hdr, r.route.as_ref(), r.tenant.as_ref())
            .await
            .map_err(failed)?;
        check_pk(&shard, &r.partition_key)?;
        let v = shard
            .get(&r.partition_key, &r.row_key)
            .await
            .map_err(|e| to_status_at(e, expected))?
            .ok_or_else(|| to_status(OpError::NotFound.into()))?;
        let select: Option<BTreeSet<&str>> =
            (!r.select.is_empty()).then(|| r.select.iter().map(String::as_str).collect());
        Ok(Response::new(GetEntityResponse {
            entity: Some(to_proto_entity(
                r.partition_key.clone(),
                r.row_key.clone(),
                v,
                select.as_ref(),
            )),
        }))
    }

    async fn query(&self, req: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
        let hdr = proxy_headers(req.metadata())?;
        let r = req.into_inner();
        if r.partition_key.is_empty() {
            return Err(status(
                Code::InvalidArgument,
                "PartitionKeyRequired",
                "cross-partition scans are not supported",
            ));
        }
        let (shard, expected) = self
            .core
            .resolve(&hdr, r.route.as_ref(), r.tenant.as_ref())
            .await
            .map_err(failed)?;
        check_pk(&shard, &r.partition_key)?;
        let resume = match &r.cursor {
            Some(c) => Some(decode_cursor(&r.partition_key, c)?),
            None => None,
        };
        let page = run_query(
            &shard,
            &r.partition_key,
            resume.as_deref().or(r.rk_start.as_deref()),
            r.rk_end.as_deref(),
            r.limit,
        )
        .await
        .map_err(|e| to_status_at(e, expected))?;
        Ok(Response::new(QueryResponse {
            entities: page
                .entities
                .into_iter()
                .map(|(rk, v)| to_proto_entity(r.partition_key.clone(), rk, v, None))
                .collect(),
            next_cursor: page.next_rk.map(|rk| encode_cursor(&r.partition_key, &rk)),
        }))
    }

    async fn batch(&self, req: Request<BatchRequest>) -> Result<Response<BatchResponse>, Status> {
        let hdr = proxy_headers(req.metadata())?;
        let r = req.into_inner();
        let mut ops = Vec::with_capacity(r.operations.len());
        for (i, o) in r.operations.into_iter().enumerate() {
            let op = batch_op(o).map_err(|s| with_index(s, i))?;
            ops.push(op);
        }
        check_one_partition(&ops)?;
        let etags = self
            .write(&hdr, r.tenant.as_ref(), r.route.as_ref(), ops, true)
            .await?;
        Ok(Response::new(BatchResponse {
            etags: etags
                .into_iter()
                .map(|e| e.map(format_etag).unwrap_or_default())
                .collect(),
        }))
    }
}

/// An EGT's operations must share one PartitionKey.
pub(crate) fn check_one_partition(ops: &[WriteOp]) -> Result<(), Status> {
    if let Some(first) = ops.first()
        && ops.iter().any(|o| o.pk != first.pk)
    {
        return Err(status(
            Code::InvalidArgument,
            "CrossPartitionBatchNotSupported",
            "all operations must share one PartitionKey",
        ));
    }
    Ok(())
}

/// One page of `pk`'s rows from `start` (inclusive) to `end` (exclusive).
pub(crate) async fn run_query(
    shard: &Shard,
    pk: &str,
    start: Option<&str>,
    end: Option<&str>,
    limit: u32,
) -> crate::Result<cheaptable_storage::store::Page> {
    let start = start.map_or(Bound::Unbounded, Bound::Included);
    let end = end.map_or(Bound::Unbounded, Bound::Excluded);
    let limit = if limit == 0 {
        cheaptable_storage::store::MAX_PAGE_ENTITIES
    } else {
        limit as usize
    };
    shard.query(pk, start, end, limit).await
}

fn batch_op(o: v1::BatchOperation) -> Result<WriteOp, Status> {
    let kind = match o.op() {
        BatchOpType::BatchInsert => WriteKind::Insert,
        BatchOpType::BatchUpdate => WriteKind::Update,
        BatchOpType::BatchMerge => WriteKind::Merge,
        BatchOpType::BatchUpsertReplace => WriteKind::UpsertReplace,
        BatchOpType::BatchUpsertMerge => WriteKind::UpsertMerge,
        BatchOpType::BatchDelete => WriteKind::Delete,
        BatchOpType::Unspecified => return Err(invalid("operation type is required")),
    };
    let entity = o.entity.ok_or_else(|| invalid("entity is required"))?;
    if kind == WriteKind::Delete {
        return Ok(WriteOp {
            kind,
            pk: entity.partition_key,
            rk: entity.row_key,
            properties: BTreeMap::new(),
            expires_at_ms: None,
            if_match: if_match(o.if_match.as_deref())?,
        });
    }
    write_op(kind, entity, o.if_match.as_deref())
}

fn write_op(kind: WriteKind, e: v1::Entity, im: Option<&str>) -> Result<WriteOp, Status> {
    let mut properties = BTreeMap::new();
    for (name, v) in e.properties {
        let v = from_proto_value(v).map_err(|m| invalid(format!("property {name:?}: {m}")))?;
        properties.insert(name, v);
    }
    Ok(WriteOp {
        kind,
        pk: e.partition_key,
        rk: e.row_key,
        properties,
        expires_at_ms: e.expires_at_ms,
        if_match: if_match(im)?,
    })
}

fn if_match(s: Option<&str>) -> Result<Option<crate::ops::IfMatch>, Status> {
    s.map(parse_if_match)
        .transpose()
        .map_err(|e| to_status(e.into()))
}

fn check_pk(shard: &Shard, pk: &str) -> Result<(), Status> {
    if pk.is_empty() {
        return Err(invalid("PartitionKey is required"));
    }
    if !shard.owns(pk) {
        return Err(to_status(NodeError::WrongShard {
            shard_id: shard.shard_id(),
        }));
    }
    Ok(())
}

pub fn from_proto_value(v: v1::PropertyValue) -> Result<PropertyValue, &'static str> {
    Ok(match v.value.ok_or("missing value")? {
        PV::StringValue(s) => PropertyValue::String(s),
        PV::Int64Value(i) => PropertyValue::Int64(i),
        PV::DoubleValue(d) => PropertyValue::Double(d),
        PV::BoolValue(b) => PropertyValue::Boolean(b),
        PV::BinaryValue(b) => PropertyValue::Binary(b),
        PV::DatetimeMs(t) => PropertyValue::DateTime(t),
        PV::Guid(g) => PropertyValue::Guid(g.try_into().map_err(|_| "GUID must be 16 bytes")?),
    })
}

pub fn to_proto_value(v: PropertyValue) -> v1::PropertyValue {
    v1::PropertyValue {
        value: Some(match v {
            PropertyValue::String(s) => PV::StringValue(s),
            PropertyValue::Int64(i) => PV::Int64Value(i),
            PropertyValue::Double(d) => PV::DoubleValue(d),
            PropertyValue::Boolean(b) => PV::BoolValue(b),
            PropertyValue::Binary(b) => PV::BinaryValue(b),
            PropertyValue::DateTime(t) => PV::DatetimeMs(t),
            PropertyValue::Guid(g) => PV::Guid(g.to_vec()),
        }),
    }
}

fn to_proto_entity(
    pk: String,
    rk: String,
    v: StoredValue,
    select: Option<&BTreeSet<&str>>,
) -> v1::Entity {
    v1::Entity {
        partition_key: pk,
        row_key: rk,
        properties: v
            .properties
            .into_iter()
            .filter(|(k, _)| select.is_none_or(|s| s.contains(k.as_str())))
            .map(|(k, p)| (k, to_proto_value(p)))
            .collect(),
        etag: format_etag(v.etag),
        expires_at_ms: (v.expires_at_ms != 0).then_some(v.expires_at_ms),
    }
}

const CURSOR_VERSION: u8 = 1;

/// Opaque continuation token: `[1][pk_len: u16 LE][pk][next_rk]`. Bound to its
/// PartitionKey so it cannot be replayed against another partition.
pub(crate) fn encode_cursor(pk: &str, next_rk: &str) -> Vec<u8> {
    let mut c = Vec::with_capacity(3 + pk.len() + next_rk.len());
    c.push(CURSOR_VERSION);
    c.extend_from_slice(&(pk.len() as u16).to_le_bytes());
    c.extend_from_slice(pk.as_bytes());
    c.extend_from_slice(next_rk.as_bytes());
    c
}

pub(crate) fn decode_cursor(pk: &str, c: &[u8]) -> Result<String, Status> {
    let bad = || invalid("malformed continuation token");
    let (&[CURSOR_VERSION, a, b], rest) = c.split_at_checked(3).ok_or_else(bad)? else {
        return Err(bad());
    };
    let n = u16::from_le_bytes([a, b]) as usize;
    let (cpk, rk) = rest.split_at_checked(n).ok_or_else(bad)?;
    if cpk != pk.as_bytes() {
        return Err(invalid(
            "continuation token belongs to another PartitionKey",
        ));
    }
    String::from_utf8(rk.to_vec()).map_err(|_| bad())
}

fn status(code: Code, ct_code: &'static str, msg: impl Into<String>) -> Status {
    let mut s = Status::new(code, msg);
    s.metadata_mut()
        .insert("x-ct-code", MetadataValue::from_static(ct_code));
    s
}

fn invalid(msg: impl Into<String>) -> Status {
    status(Code::InvalidArgument, "InvalidInput", msg)
}

fn with_index(mut s: Status, index: usize) -> Status {
    s.metadata_mut()
        .insert("x-ct-failed-op", MetadataValue::from(index as u64));
    s
}

fn op_status(e: OpError) -> Status {
    let msg = e.to_string();
    match e {
        OpError::NotFound => status(Code::NotFound, "ResourceNotFound", msg),
        OpError::AlreadyExists => status(Code::AlreadyExists, "EntityAlreadyExists", msg),
        OpError::PreconditionFailed => status(Code::FailedPrecondition, "PreconditionFailed", msg),
        OpError::Invalid(m) => invalid(m),
    }
}

/// [`to_status`], plus `x-ct-stale-epoch` on a refusal a newer shard map
/// fixes, for a request routed at epoch `expected`.
pub fn to_status_at(e: NodeError, expected: u64) -> Status {
    let hint = stale_hint(&e, expected);
    let mut s = to_status(e);
    if let Some(h) = hint {
        s.metadata_mut()
            .insert(STALE_HEADER, MetadataValue::from(h));
    }
    s
}

pub fn to_status(e: NodeError) -> Status {
    let msg = e.to_string();
    match e {
        NodeError::Op(e) => op_status(e),
        NodeError::Batch { index, source } => {
            let mut s = op_status(source);
            s = Status::with_metadata(
                s.code(),
                format!("operation {index}: {}", s.message()),
                s.metadata().clone(),
            );
            with_index(s, index)
        }
        NodeError::StaleEpoch { current } => {
            let mut s = status(Code::FailedPrecondition, "STALE_EPOCH", msg);
            s.metadata_mut()
                .insert(CURRENT_EPOCH_HEADER, MetadataValue::from(current));
            s
        }
        NodeError::ShardClosed { current } => {
            let mut s = status(Code::FailedPrecondition, "STALE_EPOCH", msg);
            s.metadata_mut()
                .insert(CURRENT_EPOCH_HEADER, MetadataValue::from(current));
            s
        }
        NodeError::WrongShard { .. } => status(Code::FailedPrecondition, "WRONG_SHARD", msg),
        NodeError::PermissionDenied => status(Code::PermissionDenied, "AuthorizationFailure", msg),
        NodeError::Unavailable(_) | NodeError::NeedsEpoch { .. } => {
            status(Code::Unavailable, "ShardUnavailable", msg)
        }
        NodeError::Storage(cheaptable_storage::StorageError::Core(c)) => invalid(c.to_string()),
        NodeError::Storage(cheaptable_storage::StorageError::Fenced) => {
            status(Code::FailedPrecondition, "STALE_EPOCH", msg)
        }
        NodeError::Storage(_) | NodeError::Wal(_) => {
            tracing::error!(error = %msg, "internal error");
            status(Code::Unavailable, "ShardUnavailable", msg)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_roundtrip_and_binding() {
        let c = encode_cursor("pk", "row\u{1}9");
        assert_eq!(decode_cursor("pk", &c).unwrap(), "row\u{1}9");
        assert!(decode_cursor("other", &c).is_err());
        assert!(decode_cursor("pk", &c[..2]).is_err());
        assert!(decode_cursor("pk", &[]).is_err());
        assert!(decode_cursor("pk", &[9, 0, 0]).is_err());
    }

    #[test]
    fn property_roundtrip() {
        let vals = [
            PropertyValue::String("s".into()),
            PropertyValue::Int64(-1),
            PropertyValue::Double(1.5),
            PropertyValue::Boolean(true),
            PropertyValue::Binary(vec![1, 2]),
            PropertyValue::DateTime(7),
            PropertyValue::Guid([3; 16]),
        ];
        for v in vals {
            assert_eq!(from_proto_value(to_proto_value(v.clone())).unwrap(), v);
        }
        assert!(
            from_proto_value(v1::PropertyValue {
                value: Some(PV::Guid(vec![1]))
            })
            .is_err()
        );
        assert!(from_proto_value(v1::PropertyValue { value: None }).is_err());
    }

    #[test]
    fn status_codes() {
        let s = to_status(NodeError::StaleEpoch { current: 4 });
        assert_eq!(s.code(), Code::FailedPrecondition);
        assert_eq!(s.metadata().get("x-ct-code").unwrap(), "STALE_EPOCH");
        assert_eq!(s.metadata().get("x-ct-current-epoch").unwrap(), "4");
        let s = to_status(NodeError::Batch {
            index: 3,
            source: OpError::PreconditionFailed,
        });
        assert_eq!(s.code(), Code::FailedPrecondition);
        assert_eq!(s.metadata().get("x-ct-failed-op").unwrap(), "3");
        assert_eq!(s.metadata().get("x-ct-code").unwrap(), "PreconditionFailed");
    }
}
