//! Compactor metrics, served at `GET /metrics`.

use std::sync::LazyLock;

use cheaptable_obs::metrics::prometheus::{IntCounter, IntGauge};
use cheaptable_obs::metrics::register;

pub static SHARDS_CLAIMED: LazyLock<IntGauge> = LazyLock::new(|| {
    register(IntGauge::new("ct_compactor_shards", "Shards this compactor maintains").unwrap())
});
pub static MAINTENANCE_ERRORS: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::new(
            "ct_compactor_errors_total",
            "Shard maintenance or table GC runs that stopped on an error",
        )
        .unwrap(),
    )
});
pub static GC_QUEUE: LazyLock<IntGauge> = LazyLock::new(|| {
    register(IntGauge::new("ct_gc_queue_tables", "Deleted tables waiting for S3 GC").unwrap())
});
pub static GC_TABLES_DELETED: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::new(
            "ct_gc_tables_deleted_total",
            "Table prefixes deleted from S3",
        )
        .unwrap(),
    )
});
pub static GC_OBJECTS_DELETED: LazyLock<IntCounter> = LazyLock::new(|| {
    register(
        IntCounter::new(
            "ct_gc_objects_deleted_total",
            "S3 objects deleted by table GC",
        )
        .unwrap(),
    )
});
