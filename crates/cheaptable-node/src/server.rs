//! The node's listeners: the API port serves `DataPlane`, `NodeControl`,
//! `Replication` (gRPC), the REST data plane ([`crate::rest`]) and
//! `GET /healthz`, over HTTP/1.1 and HTTP/2 (h2c, or mutual TLS with
//! [`crate::node::NodeOptions::tls`]); an optional separate
//! replication port serves `Replication` only.

use std::future::Future;
use std::sync::Arc;

use cheaptable_proto::v1::data_plane_server::DataPlaneServer;
use cheaptable_proto::v1::node_control_server::NodeControlServer;
use cheaptable_proto::v1::replication_server::ReplicationServer;
use tokio::net::TcpListener;

use crate::node::Node;
use crate::node_control::NodeControlService;
use crate::replication::{MAX_MESSAGE_BYTES as MAX_REPL_BYTES, ReplicationService};
use crate::service::DataPlaneService;

/// Largest request: a 4 MB EGT plus protobuf framing.
const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;

fn replication(node: Arc<Node>) -> ReplicationServer<ReplicationService> {
    ReplicationServer::new(ReplicationService::new(node))
        .max_decoding_message_size(MAX_REPL_BYTES)
        .max_encoding_message_size(MAX_REPL_BYTES)
}

pub fn router(node: Arc<Node>) -> axum::Router {
    let control = NodeControlServer::new(NodeControlService::new(Arc::clone(&node)));
    let repl = replication(Arc::clone(&node));
    let grpc = DataPlaneServer::new(DataPlaneService::new(Arc::clone(&node)))
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    tonic::service::Routes::new(grpc)
        .add_service(control)
        .add_service(repl)
        .into_axum_router()
        .merge(crate::rest::router(Arc::clone(&node)))
        .layer(axum::middleware::from_fn_with_state(node, admit))
        .route("/healthz", axum::routing::get(|| async { "ok" }))
}

/// Client data-plane requests (gRPC `DataPlane`, REST) take an admission
/// slot for their tenant (`x-ct-tenant`, set by the proxy) while they run;
/// node-to-node and controller traffic does not.
async fn admit(
    axum::extract::State(node): axum::extract::State<Arc<Node>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let path = req.uri().path();
    if !(path.starts_with("/cheaptable.v1.DataPlane/") || path.starts_with("/v1/tables/")) {
        return next.run(req).await;
    }
    let tenant = req
        .headers()
        .get(crate::routing::TENANT_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or(crate::admission::NO_TENANT)
        .to_owned();
    // A large request counts as several small ones.
    let cost = 1 + req
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .unwrap_or(0)
        / (64 * 1024);
    let _permit = node.admission().acquire(&tenant, cost).await;
    next.run(req).await
}

/// `Replication` only, for a dedicated replication port.
pub fn replication_router(node: Arc<Node>) -> axum::Router {
    tonic::service::Routes::new(replication(node)).into_axum_router()
}

/// Serves `Replication` on its own port until `shutdown` resolves.
pub async fn serve_replication(
    listener: TcpListener,
    node: Arc<Node>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let tls = node.options().tls.clone();
    cheaptable_net::serve(listener, replication_router(node), tls, shutdown).await
}

/// Serves until `shutdown` resolves, then drains in-flight requests.
pub async fn serve(
    listener: TcpListener,
    node: Arc<Node>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let tls = node.options().tls.clone();
    cheaptable_net::serve(listener, router(node), tls, shutdown).await
}
