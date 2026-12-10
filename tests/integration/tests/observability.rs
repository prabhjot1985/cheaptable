//! Observability (spec M5 task 3): a write's trace context flows from the
//! client (the proxy's `traceparent`) to the primary and on to its backups;
//! nodes and controllers serve Prometheus metrics.

use std::time::Duration;

use cheaptable_integration_tests::*;
use cheaptable_proto::v1 as pb;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use tracing_subscriber::prelude::*;

const AZS: [&str; 3] = ["az-a", "az-b", "az-c"];
const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn traces_cross_proxy_node_and_replica_and_metrics_are_served() {
    let Some(etcd) = etcd() else { return };
    // This test binary's global subscriber: spans into memory.
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let _ = tracing_subscriber::registry()
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("test"))
                .with_filter(tracing_subscriber::filter::LevelFilter::INFO),
        )
        .try_init();

    let mut c = Cluster::new(etcd).await;
    c.start_controller("ctl-1").await;
    c.start_nodes(&AZS, 1).await;
    let mut admin = c.admin().await;
    admin
        .create_table(create_req("t1", "orders", DurabilityMode::HaMultiAz, 1))
        .await
        .unwrap();
    let route = c.routes("t1", "orders").await.remove(0);
    let primary = c.nodes[&route.primary_node_id].addr();
    // Wait until the primary serves (replication up).
    let r = Router::new(&c, "t1", "orders");
    r.upsert("warm", "up", 0).await.unwrap();

    let mut dp = c.data_plane(&route.primary_node_id).await;
    let mut req = tonic::Request::new(pb::WriteEntityRequest {
        tenant: tenant("t1"),
        route: Some(pb::ShardRoute {
            table_id: route.table_id.clone(),
            shard_id: route.shard_id,
            expected_epoch: route.epoch,
        }),
        entity: Some(entity("p1", "r1", 7)),
        if_match: None,
        upsert_mode: 0,
    });
    let md = req.metadata_mut();
    md.insert("x-ct-tenant", "t1".parse().unwrap());
    md.insert("x-ct-key-id", "k1".parse().unwrap());
    md.insert("x-ct-role", "readwrite".parse().unwrap());
    md.insert(
        "traceparent",
        format!("00-{TRACE_ID}-00f067aa0ba902b7-01")
            .parse()
            .unwrap(),
    );
    dp.upsert(req).await.unwrap();

    // The node's request span and both backups' append spans join the trace.
    let spans = || {
        let _ = provider.force_flush();
        exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .filter(|s| s.span_context.trace_id().to_string() == TRACE_ID)
            .map(|s| s.name.to_string())
            .collect::<Vec<_>>()
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    let _ = provider.force_flush();
    for sp in exporter.get_finished_spans().unwrap() {
        eprintln!(
            "SPAN {} {} parent={}",
            sp.name,
            sp.span_context.trace_id(),
            sp.parent_span_id
        );
    }
    wait_until("spans exported", Duration::from_secs(10), || async {
        let s = spans();
        s.iter().filter(|n| *n == "replica_append").count() >= 2 && s.iter().any(|n| n == "request")
    })
    .await;

    // Metrics: WAL, per-tenant requests, replication, SlateDB (object store, cache).
    let http = reqwest::Client::new();
    let text = http
        .get(format!("http://{primary}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for want in [
        "ct_wal_fdatasync_seconds_count",
        r#"ct_requests_total{code="0",op="Upsert",protocol="grpc",tenant="t1"}"#,
        "ct_admission_wait_seconds_count",
        r#"ct_replication_quorum_lag_frames{shard="0""#,
        "slatedb_object_store_request_count",
    ] {
        assert!(text.contains(want), "missing {want} in node metrics");
    }
    let ctl = c.controllers[0].endpoint();
    let ok = http
        .get(format!("{ctl}/metrics"))
        .send()
        .await
        .unwrap()
        .status()
        .is_success();
    assert!(ok);
    c.shutdown().await;
}
