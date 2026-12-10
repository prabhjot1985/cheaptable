//! In-process cluster harness: controllers and partition nodes sharing one etcd
//! (each test under its own key root) and one local-directory object store.
//!
//! Tests need an etcd: set `CT_TEST_ETCD_ENDPOINTS` (e.g. `http://127.0.0.1:2379`,
//! `docker compose -f deploy/local/docker-compose.yml up etcd-1 etcd-2 etcd-3`).
//! Without it they print a notice and pass.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub mod apg;
pub mod pki;

use cheaptable_control::{Controller, ControllerConfig, ControllerHandle};
use cheaptable_core::shard::partition_hash;
use cheaptable_meta::{MetaStore, RoutingEntry, ShardRecord, TableRecord, TenantRecord};
pub use cheaptable_net::InternalTls;
use cheaptable_node::{ClusterAgent, ClusterConfig, Node, NodeOptions, server};
use cheaptable_proto::v1 as pb;
use cheaptable_storage::ShardStoreConfig;
use cheaptable_wal::{IoMode, SyncDelay, WalConfig};
use pb::admin_client::AdminClient;
use pb::cluster_admin_client::ClusterAdminClient;
use pb::data_plane_client::DataPlaneClient;
use slatedb::object_store::ObjectStore;
use slatedb::object_store::local::LocalFileSystem;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::Code;
use tonic::transport::Channel;

pub use pb::{DurabilityMode, NodeState, TableStatus};

/// etcd endpoints for tests, or `None` (with a notice) to skip.
pub fn etcd() -> Option<Vec<String>> {
    match std::env::var("CT_TEST_ETCD_ENDPOINTS") {
        Ok(v) if !v.is_empty() => Some(v.split(',').map(String::from).collect()),
        _ => {
            eprintln!("CT_TEST_ETCD_ENDPOINTS is not set: skipping (needs a running etcd)");
            None
        }
    }
}

pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}

pub async fn wait_until<F, Fut>(what: &str, timeout: Duration, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    while !f().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

struct Served {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl Served {
    async fn stop(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.task.take() {
            t.abort();
            let _ = t.await;
        }
    }
}

pub struct TestController {
    pub id: String,
    tls: Option<Arc<InternalTls>>,
    pub handle: Option<ControllerHandle>,
    served: Served,
}

impl TestController {
    pub fn controller(&self) -> &Arc<Controller> {
        &self.handle.as_ref().expect("running").controller
    }
    pub fn endpoint(&self) -> String {
        cheaptable_net::url(&self.served.addr.to_string(), self.tls.as_deref())
    }
}

pub struct TestNode {
    pub id: String,
    pub az: String,
    pub node: Arc<Node>,
    pub agent: Option<ClusterAgent>,
    pub wal_root: PathBuf,
    /// Slows every WAL `fdatasync` on this node (a slow disk).
    pub sync_delay: SyncDelay,
    served: Served,
}

impl TestNode {
    pub fn addr(&self) -> SocketAddr {
        self.served.addr
    }
}

/// Builds a controller's config from its id and endpoint.
pub type ConfigFn = Box<dyn Fn(&str, &str) -> ControllerConfig + Send + Sync>;

pub struct Cluster {
    pub meta: MetaStore,
    pub endpoints: Vec<String>,
    pub os: Arc<dyn ObjectStore>,
    dir: tempfile::TempDir,
    pub controllers: Vec<TestController>,
    pub nodes: BTreeMap<String, TestNode>,
    /// Controller settings for [`Self::start_controller`].
    pub controller_config: ConfigFn,
    /// Mutual TLS for every listener and client, set before starting anything.
    pub tls: Option<Arc<InternalTls>>,
    /// The tenant the next started node is dedicated to (`DEDICATED` pool).
    pub dedicate_next: Option<String>,
    /// Shard storage settings for nodes started from now on.
    pub store_config: ShardStoreConfig,
    /// `NodeOptions::max_inflight` for nodes started from now on.
    pub node_max_inflight: Option<usize>,
}

impl Cluster {
    pub async fn new(endpoints: Vec<String>) -> Cluster {
        init_tracing();
        let root = format!("/ct-test/{}/v1", uuid::Uuid::now_v7());
        let meta = MetaStore::connect(&endpoints, &root).await.expect("etcd");
        let dir = tempfile::tempdir().unwrap();
        let s3 = dir.path().join("s3");
        std::fs::create_dir_all(&s3).unwrap();
        let os: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&s3).unwrap());
        Cluster {
            meta,
            endpoints,
            os,
            dir,
            controllers: vec![],
            nodes: BTreeMap::new(),
            tls: None,
            dedicate_next: None,
            store_config: ShardStoreConfig {
                manifest_poll_interval: Duration::from_millis(100),
                ..ShardStoreConfig::default()
            },
            node_max_inflight: None,
            controller_config: Box::new(|id, endpoint| {
                let mut c = ControllerConfig::new(id, endpoint);
                c.create_timeout = Duration::from_secs(10);
                c.reconcile_interval = Duration::from_millis(250);
                c.election_ttl = Duration::from_secs(2);
                c
            }),
        }
    }

    pub async fn start_controller(&mut self, id: &str) -> usize {
        let meta = MetaStore::connect(&self.endpoints, self.meta.keys().root())
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut cfg = (self.controller_config)(
            id,
            &cheaptable_net::url(&addr.to_string(), self.tls.as_deref()),
        );
        cfg.tls = self.tls.clone();
        if cfg.object_store.is_none() {
            cfg.object_store = Some(Arc::clone(&self.os));
        }
        let handle = ControllerHandle::spawn(Controller::new(meta, cfg));
        let (tx, rx) = oneshot::channel();
        let c = Arc::clone(&handle.controller);
        let task = tokio::spawn(async move {
            cheaptable_control::service::serve(listener, c, async {
                let _ = rx.await;
            })
            .await
            .unwrap();
        });
        self.controllers.push(TestController {
            id: id.into(),
            tls: self.tls.clone(),
            handle: Some(handle),
            served: Served {
                addr,
                stop: Some(tx),
                task: Some(task),
            },
        });
        self.controllers.len() - 1
    }

    pub async fn stop_controller(&mut self, i: usize) {
        let c = &mut self.controllers[i];
        c.served.stop().await;
        if let Some(h) = c.handle.take() {
            h.shutdown().await;
        }
    }

    /// `DrainNode` through the leader.
    pub async fn drain(&self, node: &str, force: bool, timeout_sec: u32) -> pb::DrainNodeResponse {
        self.cluster_admin()
            .await
            .drain_node(pb::DrainNodeRequest {
                node_id: node.into(),
                timeout_sec,
                force,
            })
            .await
            .unwrap()
            .into_inner()
    }

    /// Index of the elected leader, waiting for one.
    pub async fn leader(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(i) = self
                .controllers
                .iter()
                .position(|c| c.handle.as_ref().is_some_and(|h| h.controller.is_leader()))
            {
                return i;
            }
            assert!(Instant::now() < deadline, "no leader elected");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub async fn admin(&self) -> AdminClient<Channel> {
        let i = self.leader().await;
        AdminClient::new(self.channel(&self.controllers[i].endpoint()).await)
    }

    pub async fn cluster_admin(&self) -> ClusterAdminClient<Channel> {
        let i = self.leader().await;
        ClusterAdminClient::new(self.channel(&self.controllers[i].endpoint()).await)
    }

    pub async fn tenant_admin(&self) -> pb::tenant_admin_client::TenantAdminClient<Channel> {
        let i = self.leader().await;
        pb::tenant_admin_client::TenantAdminClient::new(
            self.channel(&self.controllers[i].endpoint()).await,
        )
    }

    /// A channel to `addr`, over mutual TLS when the cluster uses it.
    pub async fn channel(&self, addr: &str) -> Channel {
        cheaptable_net::endpoint(addr, self.tls.as_deref())
            .unwrap()
            .connect()
            .await
            .unwrap()
    }

    pub fn wal_root(&self, node_id: &str) -> PathBuf {
        self.dir.path().join("nodes").join(node_id).join("wal")
    }

    pub async fn start_node(&mut self, id: &str, az: &str) {
        let endpoints = self.endpoints.clone();
        self.start_node_with(id, az, endpoints).await;
    }

    /// Starts a node that reaches etcd only through an [`EtcdLink`] the test
    /// can cut, like a network partition between that node and etcd.
    pub async fn start_linked_node(&mut self, id: &str, az: &str) -> EtcdLink {
        let link = EtcdLink::start(&self.endpoints[0]).await;
        self.start_node_with(id, az, vec![link.endpoint()]).await;
        link
    }

    async fn start_node_with(&mut self, id: &str, az: &str, endpoints: Vec<String>) {
        let wal_root = self.wal_root(id);
        let sync_delay = SyncDelay::default();
        let opts = NodeOptions {
            wal_root: wal_root.clone(),
            wal_config: WalConfig {
                segment_bytes: 1024 * 1024,
                io: IoMode::Auto,
                sync_delay: sync_delay.clone(),
                ..WalConfig::default()
            },
            store_config: self.store_config.clone(),
            maintenance_interval: Duration::from_millis(200),
            // A write that cannot reach a backup fails fast.
            write_timeout: Duration::from_secs(3),
            tls: self.tls.clone(),
            ..NodeOptions::new(&wal_root)
        };
        let opts = NodeOptions {
            max_inflight: self.node_max_inflight.unwrap_or(opts.max_inflight),
            ..opts
        };
        let node = Node::new(Arc::clone(&self.os), None, opts);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        let n = Arc::clone(&node);
        let task = tokio::spawn(async move {
            server::serve(listener, n, async {
                let _ = rx.await;
            })
            .await
            .unwrap();
        });
        let meta = MetaStore::connect(&endpoints, self.meta.keys().root())
            .await
            .unwrap();
        let mut cfg = ClusterConfig::new(id, az, addr.to_string());
        cfg.resync_every = Duration::from_millis(500);
        // Plenty of room on any dev machine's disk.
        cfg.nvme_total_bytes = Some(u64::MAX / 2);
        if let Some(t) = self.dedicate_next.take() {
            cfg.pool = cheaptable_meta::Pool::Dedicated;
            cfg.dedicated_tenant_id = Some(t);
        }
        let agent = ClusterAgent::start(Arc::clone(&node), meta, cfg)
            .await
            .unwrap();
        self.nodes.insert(
            id.into(),
            TestNode {
                id: id.into(),
                az: az.into(),
                node,
                agent: Some(agent),
                wal_root,
                sync_delay,
                served: Served {
                    addr,
                    stop: Some(tx),
                    task: Some(task),
                },
            },
        );
    }

    /// `per_az` nodes in each of `azs`, named `<az>-<i>`.
    pub async fn start_nodes(&mut self, azs: &[&str], per_az: usize) {
        for az in azs {
            for i in 1..=per_az {
                self.start_node(&format!("{az}-{i}"), az).await;
            }
        }
        let n = self.nodes.len();
        let meta = self.meta.clone();
        wait_until("nodes to register", Duration::from_secs(10), || {
            let meta = meta.clone();
            async move {
                meta.list::<cheaptable_meta::NodeRecord>(&meta.keys().nodes())
                    .await
                    .unwrap()
                    .len()
                    == n
            }
        })
        .await;
    }

    /// Graceful stop: flush and release every shard, leave the cluster.
    pub async fn stop_node(&mut self, id: &str) -> TestNode {
        let mut n = self.nodes.remove(id).expect("node");
        n.served.stop().await;
        if let Some(a) = n.agent.take() {
            a.shutdown().await.unwrap();
        }
        n
    }

    /// Closes a node's API port (DataPlane + NodeControl); it keeps running
    /// and hosting its shards otherwise.
    pub async fn stop_api(&mut self, id: &str) {
        self.nodes.get_mut(id).expect("node").served.stop().await;
    }

    /// Crash: stop serving and heartbeating without flushing; the lease expires.
    pub async fn crash_node(&mut self, id: &str) {
        let mut n = self.nodes.remove(id).expect("node");
        // Fail open streams (replication) too, which outlive the listener.
        n.node.kill().await;
        n.served.stop().await;
        if let Some(a) = n.agent.take() {
            a.abort().await;
        }
        // Dropping the node drops its shards without a flush, like SIGKILL.
    }

    /// Partitions node `id` from the other nodes (replication and fencing in
    /// both directions), or heals it. Its API and etcd links are unaffected.
    pub fn cut_peers(&self, id: &str, cut: bool) {
        self.nodes[id].node.peers().set_cut(cut);
    }

    /// A data-plane client of node `id` itself, whatever the routes say.
    pub async fn data_plane(&self, id: &str) -> DataPlaneClient<Channel> {
        DataPlaneClient::new(self.channel(&self.nodes[id].addr().to_string()).await)
    }

    pub async fn shard(&self, table_id: &str, shard_id: u32) -> ShardRecord {
        self.shards(table_id)
            .await
            .into_iter()
            .find(|s| s.shard_id == shard_id)
            .expect("shard")
    }

    pub async fn table(&self, tenant: &str, name: &str) -> Option<TableRecord> {
        self.meta
            .get::<TableRecord>(&self.meta.keys().table(tenant, name))
            .await
            .unwrap()
            .map(|v| v.value)
    }

    pub async fn shards(&self, table_id: &str) -> Vec<ShardRecord> {
        self.meta
            .list::<ShardRecord>(&self.meta.keys().table_shards(table_id))
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.value)
            .collect()
    }

    pub async fn routes(&self, tenant: &str, name: &str) -> Vec<RoutingEntry> {
        let mut r: Vec<RoutingEntry> = self
            .meta
            .list::<RoutingEntry>(&self.meta.keys().table_routing(tenant, name))
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.value)
            .collect();
        r.sort_by_key(|r| r.shard_id);
        r
    }

    pub async fn put_tenant(&self, t: &TenantRecord) {
        self.meta
            .put(&self.meta.keys().tenant(&t.tenant_id), t, None)
            .await
            .unwrap();
    }

    /// Stops everything and removes the test's keys.
    pub async fn shutdown(mut self) {
        let ids: Vec<String> = self.nodes.keys().cloned().collect();
        for id in ids {
            self.stop_node(&id).await;
        }
        for i in 0..self.controllers.len() {
            self.stop_controller(i).await;
        }
        let _ = self
            .meta
            .client()
            .delete(
                self.meta.keys().all(),
                Some(etcd_client::DeleteOptions::new().with_prefix()),
            )
            .await;
    }
}

/// A TCP relay between one node and etcd. [`Self::cut`] drops every
/// connection and refuses new ones until [`Self::heal`].
pub struct EtcdLink {
    addr: SocketAddr,
    cut: tokio::sync::watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl EtcdLink {
    async fn start(upstream: &str) -> EtcdLink {
        let upstream = upstream
            .trim_start_matches("http://")
            .trim_start_matches("https://")
            .to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (cut, rx) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut down, _)) = listener.accept().await else {
                    continue;
                };
                if *rx.borrow() {
                    continue; // dropped: connection reset
                }
                let upstream = upstream.clone();
                let mut rx = rx.clone();
                tokio::spawn(async move {
                    let Ok(mut up) = tokio::net::TcpStream::connect(&upstream).await else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut down, &mut up) => {}
                        _ = rx.wait_for(|c| *c) => {}
                    }
                });
            }
        });
        EtcdLink { addr, cut, task }
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn cut(&self) {
        self.cut.send_replace(true);
    }

    pub fn heal(&self) {
        self.cut.send_replace(false);
    }
}

impl Drop for EtcdLink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// ---- requests ----

pub fn tenant(id: &str) -> Option<pb::TenantContext> {
    Some(pb::TenantContext {
        tenant_id: id.into(),
        ..Default::default()
    })
}

pub fn create_req(
    tenant_id: &str,
    name: &str,
    mode: DurabilityMode,
    shards: u32,
) -> pb::CreateTableRequest {
    pb::CreateTableRequest {
        tenant: tenant(tenant_id),
        table_name: name.into(),
        durability_mode: mode as i32,
        shard_count: shards,
        ..Default::default()
    }
}

pub fn x_code(s: &tonic::Status) -> String {
    s.metadata()
        .get("x-ct-code")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned()
}

pub fn entity(pk: &str, rk: &str, v: i64) -> pb::Entity {
    pb::Entity {
        partition_key: pk.into(),
        row_key: rk.into(),
        properties: [(
            "v".to_string(),
            pb::PropertyValue {
                value: Some(pb::property_value::Value::Int64Value(v)),
            },
        )]
        .into(),
        etag: String::new(),
        expires_at_ms: None,
    }
}

pub fn int_prop(e: &pb::Entity) -> Option<i64> {
    match e.properties.get("v")?.value {
        Some(pb::property_value::Value::Int64Value(v)) => Some(v),
        _ => None,
    }
}

/// A data-plane client that routes like the proxy: by `routing/` entries,
/// refreshing them and retrying on `STALE_EPOCH` / `UNAVAILABLE` (handoffs).
pub struct Router<'a> {
    cluster: &'a Cluster,
    tenant: String,
    table: String,
}

impl<'a> Router<'a> {
    pub fn new(cluster: &'a Cluster, tenant: &str, table: &str) -> Self {
        Self {
            cluster,
            tenant: tenant.into(),
            table: table.into(),
        }
    }

    async fn route(&self, pk: &str) -> Option<(String, pb::ShardRoute)> {
        let h = partition_hash(pk);
        let r = self
            .cluster
            .routes(&self.tenant, &self.table)
            .await
            .into_iter()
            .find(|r| h >= r.hash_start && h <= r.hash_end)?;
        if r.primary_grpc_addr.is_empty() {
            return None;
        }
        Some((
            r.primary_grpc_addr,
            pb::ShardRoute {
                table_id: r.table_id,
                shard_id: r.shard_id,
                expected_epoch: r.epoch,
            },
        ))
    }

    async fn call<T, F, Fut>(&self, pk: &str, f: F) -> Result<T, tonic::Status>
    where
        F: Fn(DataPlaneClient<Channel>, pb::ShardRoute) -> Fut,
        Fut: std::future::Future<Output = Result<T, tonic::Status>>,
    {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let res = match self.route(pk).await {
                Some((ep, route)) => {
                    match cheaptable_net::endpoint(&ep, self.cluster.tls.as_deref())
                        .unwrap()
                        .connect()
                        .await
                    {
                        Ok(c) => f(DataPlaneClient::new(c), route).await,
                        Err(e) => Err(tonic::Status::unavailable(e.to_string())),
                    }
                }
                None => Err(tonic::Status::unavailable("no route")),
            };
            match res {
                Err(s)
                    if (s.code() == Code::Unavailable || x_code(&s) == "STALE_EPOCH")
                        && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                r => return r,
            }
        }
    }

    pub async fn upsert(&self, pk: &str, rk: &str, v: i64) -> Result<(), tonic::Status> {
        self.call(pk, |mut c, route| async move {
            c.upsert(pb::WriteEntityRequest {
                tenant: tenant(&self.tenant),
                route: Some(route),
                entity: Some(entity(pk, rk, v)),
                if_match: None,
                upsert_mode: 0,
            })
            .await
            .map(|_| ())
        })
        .await
    }

    pub async fn get(&self, pk: &str, rk: &str) -> Result<Option<i64>, tonic::Status> {
        let r = self
            .call(pk, |mut c, route| async move {
                c.get_entity(pb::GetEntityRequest {
                    tenant: tenant(&self.tenant),
                    route: Some(route),
                    partition_key: pk.into(),
                    row_key: rk.into(),
                    select: vec![],
                })
                .await
            })
            .await;
        match r {
            Ok(r) => Ok(r.into_inner().entity.as_ref().and_then(int_prop)),
            Err(s) if s.code() == Code::NotFound => Ok(None),
            Err(s) => Err(s),
        }
    }

    /// Upserts an entity with one string property `s`.
    pub async fn upsert_props(&self, pk: &str, rk: &str, s: &str) -> Result<(), tonic::Status> {
        self.call(pk, |mut c, route| async move {
            let mut e = entity(pk, rk, 0);
            e.properties.insert(
                "s".into(),
                pb::PropertyValue {
                    value: Some(pb::property_value::Value::StringValue(s.to_owned())),
                },
            );
            c.upsert(pb::WriteEntityRequest {
                tenant: tenant(&self.tenant),
                route: Some(route),
                entity: Some(e),
                if_match: None,
                upsert_mode: 0,
            })
            .await
            .map(|_| ())
        })
        .await
    }

    /// Whether the entity exists.
    pub async fn get_raw(&self, pk: &str, rk: &str) -> Result<bool, tonic::Status> {
        let r = self
            .call(pk, |mut c, route| async move {
                c.get_entity(pb::GetEntityRequest {
                    tenant: tenant(&self.tenant),
                    route: Some(route),
                    partition_key: pk.into(),
                    row_key: rk.into(),
                    select: vec![],
                })
                .await
            })
            .await;
        match r {
            Ok(r) => Ok(r.into_inner().entity.is_some()),
            Err(s) if s.code() == Code::NotFound => Ok(false),
            Err(s) => Err(s),
        }
    }
}
