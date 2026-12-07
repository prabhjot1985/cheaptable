//! The node's listeners: the API port serves `DataPlane`, `NodeControl`,
//! `Replication` (h2c) and `GET /healthz`; an optional separate replication
//! port serves `Replication` only.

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
    let grpc = DataPlaneServer::new(DataPlaneService::new(node))
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    tonic::service::Routes::new(grpc)
        .add_service(control)
        .add_service(repl)
        .into_axum_router()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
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
    axum::serve(listener, replication_router(node))
        .with_graceful_shutdown(shutdown)
        .await
}

/// Serves until `shutdown` resolves, then drains in-flight requests.
pub async fn serve(
    listener: TcpListener,
    node: Arc<Node>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router(node))
        .with_graceful_shutdown(shutdown)
        .await
}
