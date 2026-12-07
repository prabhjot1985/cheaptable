//! One listener serving the `DataPlane` and `NodeControl` gRPC services (h2c)
//! and `GET /healthz`.

use std::future::Future;
use std::sync::Arc;

use cheaptable_proto::v1::data_plane_server::DataPlaneServer;
use cheaptable_proto::v1::node_control_server::NodeControlServer;
use tokio::net::TcpListener;

use crate::node::Node;
use crate::node_control::NodeControlService;
use crate::service::DataPlaneService;

/// Largest request: a 4 MB EGT plus protobuf framing.
const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;

pub fn router(node: Arc<Node>) -> axum::Router {
    let control = NodeControlServer::new(NodeControlService::new(Arc::clone(&node)));
    let grpc = DataPlaneServer::new(DataPlaneService::new(node))
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    tonic::service::Routes::new(grpc)
        .add_service(control)
        .into_axum_router()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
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
