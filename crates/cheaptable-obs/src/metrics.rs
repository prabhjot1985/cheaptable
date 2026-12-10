//! Prometheus metrics (spec M5 task 3).
//!
//! Every process registers its metrics in the default registry and serves
//! them at `GET /metrics` ([`handler`]). SlateDB's own metrics (object-store
//! requests by API, block-cache hits and misses, compaction, GC) reach the
//! same registry through [`SlateRecorder`].

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

pub use prometheus;
use prometheus::core::Collector;
use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Opts, TextEncoder,
};
use slatedb_common::metrics::{CounterFn, GaugeFn, HistogramFn, MetricsRecorder, UpDownCounterFn};

/// The default registry in Prometheus text format.
pub fn render() -> String {
    let mut buf = vec![];
    let _ = TextEncoder::new().encode(&prometheus::gather(), &mut buf);
    String::from_utf8(buf).unwrap_or_default()
}

/// `GET /metrics` for an axum router.
pub async fn handler() -> impl axum::response::IntoResponse {
    (
        [(http::header::CONTENT_TYPE, prometheus::TEXT_FORMAT)],
        render(),
    )
}

/// Registers `c` in the default registry; a second registration of the same
/// name (two nodes in one test process) returns the first one.
pub fn register<C: Collector + Clone + 'static>(c: C) -> C {
    let _ = prometheus::register(Box::new(c.clone()));
    c
}

/// Seconds buckets from 50 µs to 10 s, for disk and network latencies.
pub const LATENCY_BUCKETS: &[f64] = &[
    0.000_05, 0.000_1, 0.000_25, 0.000_5, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
    1.0, 2.5, 10.0,
];

pub fn histogram_vec(name: &str, help: &str, labels: &[&str]) -> HistogramVec {
    register(
        HistogramVec::new(
            HistogramOpts::new(name, help).buckets(LATENCY_BUCKETS.to_vec()),
            labels,
        )
        .expect("valid histogram"),
    )
}

pub fn counter_vec(name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    register(IntCounterVec::new(Opts::new(name, help), labels).expect("valid counter"))
}

pub fn gauge_vec(name: &str, help: &str, labels: &[&str]) -> IntGaugeVec {
    register(IntGaugeVec::new(Opts::new(name, help), labels).expect("valid gauge"))
}

// ---- SlateDB bridge ----

enum Family {
    Counter(IntCounterVec),
    Gauge(IntGaugeVec),
    Histogram(HistogramVec),
}

/// Metric families by name, with their label names (SlateDB registers the
/// same name once per database).
type Families = HashMap<String, (Vec<String>, Family)>;
static FAMILIES: LazyLock<Mutex<Families>> = LazyLock::new(Default::default);

/// `slatedb.object_store.request_count` → `slatedb_object_store_request_count`.
fn prom_name(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

/// Forwards SlateDB's metrics into the default Prometheus registry.
///
/// Counters and histograms add up over every database of the process (one per
/// shard); gauges carry a `db` label (they are set, not added).
#[derive(Debug, Clone)]
pub struct SlateRecorder {
    db: String,
}

impl SlateRecorder {
    /// `db` names the database whose gauges this recorder sets.
    pub fn new(db: impl Into<String>) -> Arc<Self> {
        Arc::new(Self { db: db.into() })
    }

    fn family<T>(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
        make: impl FnOnce(&str, &str, &[&str]) -> Option<Family>,
        pick: impl FnOnce(&Family, &[&str]) -> Option<T>,
    ) -> Option<T> {
        let name = prom_name(name);
        let keys: Vec<String> = labels.iter().map(|(k, _)| prom_name(k)).collect();
        let values: Vec<&str> = labels.iter().map(|(_, v)| *v).collect();
        let mut fams = FAMILIES.lock().unwrap();
        if !fams.contains_key(&name) {
            let key_refs: Vec<&str> = keys.iter().map(String::as_str).collect();
            let help = if description.is_empty() {
                &name
            } else {
                description
            };
            let fam = make(&name, help, &key_refs)?;
            let collector: Box<dyn Collector> = match &fam {
                Family::Counter(c) => Box::new(c.clone()),
                Family::Gauge(g) => Box::new(g.clone()),
                Family::Histogram(h) => Box::new(h.clone()),
            };
            if prometheus::register(collector).is_err() {
                return None;
            }
            fams.insert(name.clone(), (keys.clone(), fam));
        }
        let (known, fam) = fams.get(&name)?;
        if *known != keys {
            return None;
        }
        pick(fam, &values)
    }
}

struct Noop;
impl CounterFn for Noop {
    fn increment(&self, _: u64) {}
}
impl GaugeFn for Noop {
    fn set(&self, _: i64) {}
}
impl UpDownCounterFn for Noop {
    fn increment(&self, _: i64) {}
}
impl HistogramFn for Noop {
    fn record(&self, _: f64) {}
}

struct Counter(prometheus::IntCounter);
impl CounterFn for Counter {
    fn increment(&self, v: u64) {
        self.0.inc_by(v);
    }
}
struct Gauge(prometheus::IntGauge);
impl GaugeFn for Gauge {
    fn set(&self, v: i64) {
        self.0.set(v);
    }
}
impl UpDownCounterFn for Gauge {
    fn increment(&self, v: i64) {
        self.0.add(v);
    }
}
struct Histogram(prometheus::Histogram);
impl HistogramFn for Histogram {
    fn record(&self, v: f64) {
        self.0.observe(v);
    }
}

impl MetricsRecorder for SlateRecorder {
    fn register_counter(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
    ) -> Arc<dyn CounterFn> {
        self.family(
            name,
            description,
            labels,
            |n, h, l| {
                IntCounterVec::new(Opts::new(n, h), l)
                    .ok()
                    .map(Family::Counter)
            },
            |f, v| match f {
                Family::Counter(c) => c.get_metric_with_label_values(v).ok(),
                _ => None,
            },
        )
        .map_or_else(
            || Arc::new(Noop) as Arc<dyn CounterFn>,
            |c| Arc::new(Counter(c)),
        )
    }

    fn register_gauge(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
    ) -> Arc<dyn GaugeFn> {
        let mut l = labels.to_vec();
        l.push(("db", &self.db));
        self.family(
            name,
            description,
            &l,
            |n, h, l| IntGaugeVec::new(Opts::new(n, h), l).ok().map(Family::Gauge),
            |f, v| match f {
                Family::Gauge(g) => g.get_metric_with_label_values(v).ok(),
                _ => None,
            },
        )
        .map_or_else(
            || Arc::new(Noop) as Arc<dyn GaugeFn>,
            |g| Arc::new(Gauge(g)),
        )
    }

    fn register_up_down_counter(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
    ) -> Arc<dyn UpDownCounterFn> {
        self.family(
            name,
            description,
            labels,
            |n, h, l| IntGaugeVec::new(Opts::new(n, h), l).ok().map(Family::Gauge),
            |f, v| match f {
                Family::Gauge(g) => g.get_metric_with_label_values(v).ok(),
                _ => None,
            },
        )
        .map_or_else(
            || Arc::new(Noop) as Arc<dyn UpDownCounterFn>,
            |g| Arc::new(Gauge(g)),
        )
    }

    fn register_histogram(
        &self,
        name: &str,
        description: &str,
        labels: &[(&str, &str)],
        boundaries: &[f64],
    ) -> Arc<dyn HistogramFn> {
        self.family(
            name,
            description,
            labels,
            |n, h, l| {
                HistogramVec::new(HistogramOpts::new(n, h).buckets(boundaries.to_vec()), l)
                    .ok()
                    .map(Family::Histogram)
            },
            |f, v| match f {
                Family::Histogram(h) => h.get_metric_with_label_values(v).ok(),
                _ => None,
            },
        )
        .map_or_else(
            || Arc::new(Noop) as Arc<dyn HistogramFn>,
            |h| Arc::new(Histogram(h)),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slatedb_metrics_reach_the_registry() {
        let a = SlateRecorder::new("db-a");
        let b = SlateRecorder::new("db-b");
        let labels = [("op", "get"), ("result", "hit")];
        a.register_counter("slatedb.test.requests", "requests", &labels)
            .increment(2);
        b.register_counter("slatedb.test.requests", "requests", &labels)
            .increment(3);
        a.register_gauge("slatedb.test.size", "", &[]).set(7);
        b.register_gauge("slatedb.test.size", "", &[]).set(9);
        a.register_histogram("slatedb.test.latency", "", &[], &[0.1, 1.0])
            .record(0.5);
        // A label set that does not match the family is ignored, not a panic.
        a.register_counter("slatedb.test.requests", "", &[("x", "y")])
            .increment(1);
        let text = render();
        assert!(
            text.contains(r#"slatedb_test_requests{op="get",result="hit"} 5"#),
            "{text}"
        );
        assert!(text.contains(r#"slatedb_test_size{db="db-a"} 7"#));
        assert!(text.contains(r#"slatedb_test_size{db="db-b"} 9"#));
        assert!(text.contains("slatedb_test_latency_count 1"));
    }
}
