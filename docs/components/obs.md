# `cheaptable-obs`

Observability shared by every CheapTable process: Prometheus metrics, OpenTelemetry traces and the audit log. Each binary calls `init` once with its `ObsArgs`.

## Logs

To stderr, filtered by `RUST_LOG` (the images set `info`). `--log-json` / `CT_LOG_JSON` logs JSON lines instead of text.

## Metrics

Every process serves `GET /metrics` on its main port (node `7400`, control `7300`, compactor `7500`). SlateDB's own metrics (object-store requests by API, block-cache hits and misses, compaction, GC) reach the same registry through a bridge, as `slatedb_*`: counters and histograms add up over every shard's database, gauges carry a `db` label.

| Metric | Process | |
|---|---|---|
| `ct_requests_total{tenant,protocol,op,code}` | node | Data-plane requests |
| `ct_request_seconds{tenant,protocol}` | node | Latency after admission |
| `ct_admission_wait_seconds{tenant}` | node | Time queued for an admission slot |
| `ct_request_bytes_total{tenant}` | node | Request body bytes |
| `ct_memtable_cap_flushes_total{tenant}` | node | Early flushes at a tenant's MemTable cap |
| `ct_replication_quorum_lag_frames{table_id,shard}` | node (HA primary) | Frames no backup has synced yet |
| `ct_wal_fdatasync_seconds`, `ct_wal_frames_per_sync`, `ct_wal_written_bytes_total`, `ct_wal_poisoned_total` | node | WAL |
| `ct_compactor_shards`, `ct_compactor_errors_total`, `ct_gc_queue_tables`, `ct_gc_tables_deleted_total`, `ct_gc_objects_deleted_total` | compactor | |

## Traces

W3C `traceparent` / `tracestate` travel in HTTP and gRPC headers from the proxy (or any client) to the node, and inside each replicated WAL frame from the primary to its backups, so one trace covers proxy → node → replica. Spans are exported over OTLP/gRPC when an endpoint is set; without one, no context is created and the helpers do nothing.

## Audit log

Every change an operator or tenant makes through the control plane (tables, tenants, API keys, drains, failovers) emits one event with who asked (`tenant`, `key_id`, `role`, `actor`), what (`action`, `resource`) and how it ended (`outcome`, `error`). The process log carries them; with `--audit-log` they are also appended to that file as JSON lines.

## Flags

| Flag | Env | Default | |
|---|---|---|---|
| `--otlp-endpoint` | `OTEL_EXPORTER_OTLP_ENDPOINT` | off | e.g. `http://otel-collector:4317` |
| `--trace-sample-ratio` | `CT_TRACE_SAMPLE_RATIO` | `1.0` | Fraction of new traces; a sampled parent is always followed |
| `--audit-log` | `CT_AUDIT_LOG` | — | JSON-lines file |
| `--log-json` | `CT_LOG_JSON` | off | |
