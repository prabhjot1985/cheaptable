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
        .route(
            "/metrics",
            axum::routing::get(cheaptable_obs::metrics::handler),
        )
}

/// Client data-plane requests (gRPC `DataPlane`, REST) take an admission
/// slot for their tenant (`x-ct-tenant`, set by the proxy) while they run;
/// node-to-node and controller traffic does not. Each runs in a `request`
/// span that continues the caller's trace (`traceparent`), and is counted
/// per tenant.
async fn admit(
    axum::extract::State(node): axum::extract::State<Arc<Node>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use tracing::Instrument;
    let path = req.uri().path();
    let grpc = path.starts_with("/cheaptable.v1.DataPlane/");
    if !(grpc || path.starts_with("/v1/tables/")) {
        return next.run(req).await;
    }
    let ctx = crate::routing::RequestContext::from_headers(req.headers());
    let tenant = ctx
        .tenant
        .clone()
        .unwrap_or_else(|| crate::admission::NO_TENANT.to_owned());
    let op = if grpc {
        path.rsplit('/').next().unwrap_or("").to_owned()
    } else {
        req.method().as_str().to_owned()
    };
    let span = tracing::info_span!("request", %tenant, %op, path = %path,
        key_id = ctx.key_id.as_deref().unwrap_or(""), role = ctx.role.as_deref().unwrap_or(""));
    cheaptable_obs::trace::set_parent_from_headers(&span, req.headers());
    let bytes = req
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
        .unwrap_or(0);
    // A large request counts as several small ones.
    let cost = 1 + bytes / (64 * 1024);
    let protocol = if grpc { "grpc" } else { "rest" };
    async move {
        let queued = std::time::Instant::now();
        let _permit = node.admission().acquire(&tenant, cost).await;
        metrics::ADMISSION_WAIT
            .with_label_values(&[tenant.as_str()])
            .observe(queued.elapsed().as_secs_f64());
        let started = std::time::Instant::now();
        let resp = next.run(req).await;
        let code = match resp.headers().get("grpc-status") {
            Some(v) => v.to_str().unwrap_or("?").to_owned(),
            None if grpc => "0".to_owned(),
            None => resp.status().as_u16().to_string(),
        };
        metrics::REQUESTS
            .with_label_values(&[tenant.as_str(), protocol, op.as_str(), code.as_str()])
            .inc();
        metrics::REQUEST_SECONDS
            .with_label_values(&[tenant.as_str(), protocol])
            .observe(started.elapsed().as_secs_f64());
        metrics::REQUEST_BYTES
            .with_label_values(&[tenant.as_str()])
            .inc_by(bytes);
        resp
    }
    .instrument(span)
    .await
}

/// Data-plane metrics, per tenant (spec M5 task 3).
mod metrics {
    use std::sync::LazyLock;

    use cheaptable_obs::metrics::prometheus::{HistogramVec, IntCounterVec};
    use cheaptable_obs::metrics::{counter_vec, histogram_vec};

    pub static REQUESTS: LazyLock<IntCounterVec> = LazyLock::new(|| {
        counter_vec(
            "ct_requests_total",
            "Data-plane requests by tenant, protocol, operation and status code",
            &["tenant", "protocol", "op", "code"],
        )
    });
    pub static REQUEST_SECONDS: LazyLock<HistogramVec> = LazyLock::new(|| {
        histogram_vec(
            "ct_request_seconds",
            "Data-plane request latency after admission",
            &["tenant", "protocol"],
        )
    });
    pub static ADMISSION_WAIT: LazyLock<HistogramVec> = LazyLock::new(|| {
        histogram_vec(
            "ct_admission_wait_seconds",
            "Time a request queued for an admission slot (weighted fair queueing)",
            &["tenant"],
        )
    });
    pub static REQUEST_BYTES: LazyLock<IntCounterVec> = LazyLock::new(|| {
        counter_vec(
            "ct_request_bytes_total",
            "Data-plane request body bytes",
            &["tenant"],
        )
    });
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
