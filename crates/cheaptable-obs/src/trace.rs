//! OpenTelemetry trace propagation: proxy → node → replica (spec M5 task 3).
//!
//! Context travels as W3C `traceparent` / `tracestate`: in HTTP and gRPC
//! headers from the proxy (or any client) to the node, and in each
//! replicated WAL frame from the primary to its backups. Spans are exported
//! over OTLP when [`crate::init`] was given an endpoint; without one, no
//! context is created and these helpers do nothing.

use std::collections::HashMap;

use opentelemetry::Context;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::TraceContextExt;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use tracing_opentelemetry::OpenTelemetrySpanExt;

pub const TRACEPARENT: &str = "traceparent";

struct Headers<'a>(&'a http::HeaderMap);

impl Extractor for Headers<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }
    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|k| k.as_str()).collect()
    }
}

struct HeadersMut<'a>(&'a mut http::HeaderMap);

impl Injector for HeadersMut<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(k), Ok(v)) = (
            http::HeaderName::from_bytes(key.as_bytes()),
            http::HeaderValue::from_str(&value),
        ) {
            self.0.insert(k, v);
        }
    }
}

/// Makes the context in `headers` (if any) the parent of `span`.
pub fn set_parent_from_headers(span: &tracing::Span, headers: &http::HeaderMap) {
    if headers.contains_key(TRACEPARENT) {
        let cx = TraceContextPropagator::new().extract(&Headers(headers));
        let _ = span.set_parent(cx);
    }
}

/// Makes a `traceparent` value (as carried in a WAL frame) the parent of `span`.
pub fn set_parent_from_traceparent(span: &tracing::Span, traceparent: &str) {
    if traceparent.is_empty() {
        return;
    }
    let mut m = HashMap::new();
    m.insert(TRACEPARENT.to_string(), traceparent.to_string());
    let cx = TraceContextPropagator::new().extract(&m);
    let _ = span.set_parent(cx);
}

fn current_context() -> Option<Context> {
    let cx = tracing::Span::current().context();
    cx.span().span_context().is_valid().then_some(cx)
}

/// The current span's `traceparent`, if it is part of a trace.
pub fn current_traceparent() -> Option<String> {
    let cx = current_context()?;
    let mut m: HashMap<String, String> = HashMap::new();
    TraceContextPropagator::new().inject_context(&cx, &mut m);
    m.remove(TRACEPARENT)
}

/// Adds the current span's context to outgoing headers.
pub fn inject_headers(headers: &mut http::HeaderMap) {
    if let Some(cx) = current_context() {
        TraceContextPropagator::new().inject_context(&cx, &mut HeadersMut(headers));
    }
}

/// Adds the current span's context to an outgoing gRPC request.
pub fn inject_metadata(md: &mut tonic::metadata::MetadataMap) {
    if let Some(tp) = current_traceparent()
        && let Ok(v) = tp.parse()
    {
        md.insert(TRACEPARENT, v);
    }
}

/// The trace id of the current span, hex, if it is part of a trace.
pub fn current_trace_id() -> Option<String> {
    current_context().map(|cx| cx.span().span_context().trace_id().to_string())
}
