//! Helpers shared by the node integration tests.
#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cheaptable_core::shard::{partition_hash, split_ranges};
use cheaptable_node::{Node, NodeOptions, StaticConfig, server};
use cheaptable_proto::v1::data_plane_client::DataPlaneClient;
use cheaptable_proto::v1::property_value::Value as PV;
use cheaptable_proto::v1::{
    BatchOpType, BatchOperation, BatchRequest, DeleteEntityRequest, Entity, GetEntityRequest,
    PropertyValue, QueryRequest, ShardRoute, WriteEntityRequest,
};
use cheaptable_storage::ShardStoreConfig;
use cheaptable_wal::{IoMode, WalConfig};
use slatedb::object_store::ObjectStore;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::Channel;

pub type Client = DataPlaneClient<Channel>;

pub const TABLE: &str = "tbl";

pub fn wal_io() -> IoMode {
    match std::env::var("CT_WAL_IO").as_deref() {
        Ok("std") => IoMode::Std,
        Ok("uring") => IoMode::Uring,
        _ => IoMode::Auto,
    }
}

pub fn config(shard_count: u32, wal_sync: &str, default_ttl_sec: u64) -> StaticConfig {
    StaticConfig::from_json(&format!(
        r#"{{"tables":[{{"tenant_id":"t1","table_id":"{TABLE}","shard_count":{shard_count},
            "wal_sync":"{wal_sync}","default_ttl_sec":{default_ttl_sec}}}]}}"#
    ))
    .unwrap()
}

pub fn options(wal_root: &Path) -> NodeOptions {
    NodeOptions {
        wal_root: wal_root.to_path_buf(),
        wal_config: WalConfig {
            segment_bytes: 1024 * 1024,
            io: wal_io(),
            ..WalConfig::default()
        },
        store_config: ShardStoreConfig {
            manifest_poll_interval: Duration::from_millis(100),
            ..ShardStoreConfig::default()
        },
        maintenance_interval: Duration::from_millis(100),
        ..NodeOptions::new(wal_root)
    }
}

/// An in-process node serving gRPC on a loopback port.
pub struct TestNode {
    pub node: Arc<Node>,
    pub addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<()>>,
}

impl TestNode {
    pub async fn start(
        config: StaticConfig,
        os: Arc<dyn ObjectStore>,
        opts: NodeOptions,
    ) -> anyhow::Result<TestNode> {
        let node = Node::open(config, os, None, opts).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = oneshot::channel();
        let n = Arc::clone(&node);
        let server = tokio::spawn(async move {
            server::serve(listener, n, async {
                let _ = rx.await;
            })
            .await
            .unwrap();
        });
        Ok(TestNode {
            node,
            addr,
            stop: Some(tx),
            server: Some(server),
        })
    }

    pub async fn client(&self) -> Client {
        connect(self.addr).await
    }

    /// Graceful stop: drain, flush to S3, close WALs.
    pub async fn stop(mut self) {
        self.stop_server().await;
        self.node.shutdown().await.unwrap();
    }

    /// Simulated crash: stop serving and drop everything without flushing.
    pub async fn crash(mut self) {
        self.stop_server().await;
    }

    async fn stop_server(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(h) = self.server.take() {
            h.abort();
            let _ = h.await;
        }
    }
}

pub async fn connect(addr: SocketAddr) -> Client {
    for _ in 0..100 {
        if let Ok(c) = DataPlaneClient::connect(format!("http://{addr}")).await {
            return c;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("could not connect to {addr}");
}

/// Routes PartitionKeys the way the proxy does.
#[derive(Clone)]
pub struct Router {
    ranges: Vec<cheaptable_core::shard::ShardRange>,
}

impl Router {
    pub fn new(shard_count: u32) -> Self {
        Self {
            ranges: split_ranges(shard_count).unwrap(),
        }
    }

    pub fn route(&self, pk: &str) -> ShardRoute {
        let h = partition_hash(pk);
        let s = self.ranges.iter().find(|r| r.contains(h)).unwrap();
        ShardRoute {
            table_id: TABLE.into(),
            shard_id: s.shard_id,
            expected_epoch: 1,
        }
    }
}

pub fn int(v: i64) -> PropertyValue {
    PropertyValue {
        value: Some(PV::Int64Value(v)),
    }
}

pub fn string(v: &str) -> PropertyValue {
    PropertyValue {
        value: Some(PV::StringValue(v.into())),
    }
}

pub fn entity(pk: &str, rk: &str, props: &[(&str, PropertyValue)]) -> Entity {
    Entity {
        partition_key: pk.into(),
        row_key: rk.into(),
        properties: props
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        etag: String::new(),
        expires_at_ms: None,
    }
}

pub fn write_req(r: &Router, e: Entity, if_match: Option<&str>) -> WriteEntityRequest {
    WriteEntityRequest {
        tenant: None,
        route: Some(r.route(&e.partition_key)),
        entity: Some(e),
        if_match: if_match.map(Into::into),
        upsert_mode: 0,
    }
}

pub fn get_req(r: &Router, pk: &str, rk: &str) -> GetEntityRequest {
    GetEntityRequest {
        tenant: None,
        route: Some(r.route(pk)),
        partition_key: pk.into(),
        row_key: rk.into(),
        select: vec![],
    }
}

pub fn delete_req(r: &Router, pk: &str, rk: &str, if_match: Option<&str>) -> DeleteEntityRequest {
    DeleteEntityRequest {
        tenant: None,
        route: Some(r.route(pk)),
        partition_key: pk.into(),
        row_key: rk.into(),
        if_match: if_match.map(Into::into),
    }
}

pub fn query_req(r: &Router, pk: &str, limit: u32) -> QueryRequest {
    QueryRequest {
        tenant: None,
        route: Some(r.route(pk)),
        partition_key: pk.into(),
        rk_start: None,
        rk_end: None,
        limit,
        cursor: None,
    }
}

pub fn batch_req(
    r: &Router,
    pk: &str,
    ops: Vec<(BatchOpType, Entity, Option<&str>)>,
) -> BatchRequest {
    BatchRequest {
        tenant: None,
        route: Some(r.route(pk)),
        operations: ops
            .into_iter()
            .map(|(op, e, im)| BatchOperation {
                op: op as i32,
                entity: Some(e),
                if_match: im.map(Into::into),
            })
            .collect(),
    }
}

/// Reads an Int64 property.
pub fn int_prop(e: &Entity, name: &str) -> Option<i64> {
    match e.properties.get(name)?.value {
        Some(PV::Int64Value(v)) => Some(v),
        _ => None,
    }
}

/// Every entity in a partition, following continuation tokens.
pub async fn scan_all(c: &mut Client, r: &Router, pk: &str) -> HashMap<String, Entity> {
    let mut out = HashMap::new();
    let mut req = query_req(r, pk, 0);
    loop {
        let resp = c.query(req.clone()).await.unwrap().into_inner();
        for e in resp.entities {
            out.insert(e.row_key.clone(), e);
        }
        match resp.next_cursor {
            Some(cur) => req.cursor = Some(cur),
            None => return out,
        }
    }
}
