//! Observability shared by every CheapTable process (spec M5 task 3):
//!
//! * [`metrics`] – Prometheus registry, `GET /metrics`, SlateDB metrics bridge
//! * [`trace`] – OpenTelemetry (OTLP) export and W3C trace-context propagation
//! * [`audit`] – audit events and the JSON-lines audit log
//!
//! A binary calls [`init`] once with its [`ObsArgs`].

use std::path::PathBuf;
use std::sync::Mutex;

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::prelude::*;
use tracing_subscriber::{EnvFilter, Layer};

pub mod audit;
pub mod metrics;
pub mod trace;

/// Command-line flags shared by the binaries.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct ObsArgs {
    /// OTLP/gRPC collector for traces, e.g. `http://otel-collector:4317`.
    /// Traces are off when unset.
    #[arg(long, env = "OTEL_EXPORTER_OTLP_ENDPOINT")]
    pub otlp_endpoint: Option<String>,
    /// Fraction of new traces sampled (a sampled parent is always followed).
    #[arg(long, env = "CT_TRACE_SAMPLE_RATIO", default_value_t = 1.0)]
    pub trace_sample_ratio: f64,
    /// Append audit events to this file as JSON lines.
    #[arg(long, env = "CT_AUDIT_LOG")]
    pub audit_log: Option<PathBuf>,
    /// Log as JSON lines instead of text.
    #[arg(long, env = "CT_LOG_JSON")]
    pub log_json: bool,
}

/// Flushes exported spans on [`ObsGuard::shutdown`].
pub struct ObsGuard {
    provider: Option<SdkTracerProvider>,
}

impl ObsGuard {
    pub fn shutdown(self) {
        if let Some(p) = self.provider {
            let _ = p.shutdown();
        }
    }
}

/// Installs the global tracing subscriber: logs to stderr (filtered by
/// `RUST_LOG`), spans to OTLP, audit events to the audit log.
pub fn init(service: &'static str, args: &ObsArgs) -> anyhow::Result<ObsGuard> {
    let log = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let log = if args.log_json {
        log.json()
            .with_filter(EnvFilter::from_default_env())
            .boxed()
    } else {
        log.with_filter(EnvFilter::from_default_env()).boxed()
    };

    let audit = match &args.audit_log {
        Some(path) => {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| anyhow::anyhow!("audit log {}: {e}", path.display()))?;
            Some(
                tracing_subscriber::fmt::layer()
                    .json()
                    .with_current_span(false)
                    .with_span_list(false)
                    .with_writer(Mutex::new(file))
                    .with_filter(Targets::new().with_target(audit::TARGET, tracing::Level::INFO)),
            )
        }
        None => None,
    };

    let provider = match &args.otlp_endpoint {
        Some(endpoint) => Some(tracer_provider(service, endpoint, args.trace_sample_ratio)?),
        None => None,
    };
    let otel = provider.as_ref().map(|p| {
        tracing_opentelemetry::layer()
            .with_tracer(p.tracer(service))
            .with_filter(Targets::new().with_default(tracing::Level::INFO))
    });

    tracing_subscriber::registry()
        .with(log)
        .with(audit)
        .with(otel)
        .try_init()?;
    Ok(ObsGuard { provider })
}

fn tracer_provider(
    service: &'static str,
    endpoint: &str,
    ratio: f64,
) -> anyhow::Result<SdkTracerProvider> {
    use opentelemetry_sdk::trace::Sampler;
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()?;
    Ok(SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            ratio,
        ))))
        .with_resource(Resource::builder().with_service_name(service).build())
        .build())
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_sdk::trace::InMemorySpanExporter;

    #[test]
    fn context_flows_from_headers_to_frames() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let mut headers = http::HeaderMap::new();
            headers.insert(
                trace::TRACEPARENT,
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
                    .parse()
                    .unwrap(),
            );
            let request = tracing::info_span!("request");
            trace::set_parent_from_headers(&request, &headers);
            let tp = request.in_scope(|| {
                assert_eq!(
                    trace::current_trace_id().as_deref(),
                    Some("0af7651916cd43dd8448eb211c80319c")
                );
                trace::current_traceparent().unwrap()
            });
            assert!(
                tp.starts_with("00-0af7651916cd43dd8448eb211c80319c-"),
                "{tp}"
            );
            // The replica's span joins the same trace.
            let append = tracing::info_span!("replica_append");
            trace::set_parent_from_traceparent(&append, &tp);
            append.in_scope(|| {
                assert_eq!(
                    trace::current_trace_id().as_deref(),
                    Some("0af7651916cd43dd8448eb211c80319c")
                );
            });
        });
        let _ = provider.force_flush();
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 2);
        assert!(
            spans.iter().all(
                |s| s.span_context.trace_id().to_string() == "0af7651916cd43dd8448eb211c80319c"
            )
        );
    }

    #[test]
    fn no_context_without_a_trace() {
        assert_eq!(trace::current_traceparent(), None);
        let mut md = tonic::metadata::MetadataMap::new();
        trace::inject_metadata(&mut md);
        assert!(md.is_empty());
    }

    #[test]
    fn audit_events_are_json_lines() {
        let dir = std::env::temp_dir().join(format!("ct-audit-{}", std::process::id()));
        let file = std::fs::File::create(&dir).unwrap();
        let layer = tracing_subscriber::fmt::layer()
            .json()
            .with_writer(Mutex::new(file))
            .with_filter(Targets::new().with_target(audit::TARGET, tracing::Level::INFO));
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            let ok: Result<(), String> = Ok(());
            let err: Result<(), String> = Err("nope".into());
            audit!(
                &ok,
                action = "CreateTable",
                tenant = "t1",
                resource = "orders"
            );
            audit!(
                &err,
                action = "DeleteTable",
                tenant = "t1",
                resource = "orders"
            );
            tracing::info!("not an audit event");
        });
        let text = std::fs::read_to_string(&dir).unwrap();
        let _ = std::fs::remove_file(&dir);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2, "{text}");
        assert!(
            lines[0].contains(r#""action":"CreateTable""#)
                && lines[0].contains(r#""outcome":"ok""#)
        );
        assert!(lines[1].contains(r#""error":"nope""#));
    }
}
