# Functional & Implementation Specification (FRD / Design Spec)
**Project:** Project CheapTable — Multi-Tenant, S3-Backed Partitioned Key-Value Store  
**Architecture:** Stateless Proxy (`valkv-apg` + `etcd` Watch + `fjall`) + Control Plane (`etcd` / Raft + Controller) + Primary-Backup NVMe WAL (Rust / `io_uring`) + SlateDB S3 Storage Engine  
**Target Environment:** AWS Multi-AZ (Graviton NVMe Instances + Amazon S3 via VPC Gateway Endpoint)  
**Version:** 3.0 (Implementable Engineering Specification)  

---

## Table of Contents
1. [System Overview & Architecture](#1-system-overview--architecture)
2. [Functional Requirements (Core Engine)](#2-functional-requirements-core-engine)
3. [Durability Modes: HA vs. Non-HA](#3-durability-modes-ha-vs-non-ha)
4. [Node Assignment, Sharding & Routing](#4-node-assignment-sharding--routing)
5. [Control Plane API & `etcd` Schema](#5-control-plane-api--etcd-schema)
6. [Table Lifecycle & Data Plane API Semantics](#6-table-lifecycle--data-plane-api-semantics)
7. [Stateless Proxy Integration (`valkv-apg` `etcd` Mode + AWS NLB)](#7-stateless-proxy-integration-valkv-apg-etcd-mode--aws-nlb)
8. [Multi-Tenancy, Auth & Resource Isolation](#8-multi-tenancy-auth--resource-isolation)
9. [Backups, Snapshots & Point-in-Time Recovery (PITR)](#9-backups-snapshots--point-in-time-recovery-pitr) *(post-MVP, M6)*
10. [Storage Engine, WAL & Protocol Wire Formats](#10-storage-engine-wal--protocol-wire-formats)
11. [Non-Functional Targets & Operational Constraints](#11-non-functional-targets--operational-constraints)
12. [Implementation Workspace & Crate Layout](#12-implementation-workspace--crate-layout)
13. [Milestones & Build Plan](#13-milestones--build-plan)
14. [Deployment on AWS (Valkvork)](#14-deployment-on-aws-valkvork)

---

## 1. System Overview & Architecture

CheapTable is a multi-tenant, low-cost, high-throughput, schema-less NoSQL key-value store modeled after Azure Table Storage on AWS (or OCI) object storage. To deliver sub-10ms durable write latency alongside object-storage cost economics (~$0.023/GB-month and flat size-agnostic write costs up to 1 MB), the system separates **stateless edge routing/auth**, **hot-path multi-AZ durability**, **cold-path S3 persistence/compaction**, and **cluster coordination**:

```mermaid
flowchart TB
    Client["Client Apps / SDKs"] -->|"HTTPS REST / gRPC + API Key or JWT"| Proxy["Stateless Proxy (valkv-apg)\nAuthN/AuthZ + Rate Limit + Fjall Route Cache"]
    Proxy <-->|"Watch /cheaptable/v1/routing + tenants"| Etcd["Control Plane Store (etcd 3-Node Raft)"]
    Controller["cheaptable-control (Leader-Elected)"] <-->|"Leases, Topology Txns, Epoch Bumps"| Etcd

    Proxy -->|"mTLS gRPC (TenantCtx, ShardID, Epoch)"| Primary["Partition Node (Primary - AZ A)\nNVMe WAL (io_uring) + SlateDB + FoyerCache"]
    Proxy -->|"mTLS gRPC (Non-HA Single Node)"| NonHA["Partition Node (Non-HA Owner)\nLocal NVMe WAL + SlateDB"]

    Primary -->|"Sync WAL Frames (Epoch, LSN, CRC32C)"| BackupB["Backup Replica (AZ B)\nAppend-Only NVMe WAL Sink"]
    Primary -->|"Sync WAL Frames (Epoch, LSN, CRC32C)"| BackupC["Backup Replica (AZ C)\nAppend-Only NVMe WAL Sink"]

    Primary -->|"L0 SST Flush + MANIFEST (EpochClaim)"| S3[("Amazon S3\nPer-Tenant/Table/Shard Prefixes")]
    NonHA -->|"L0 SST Flush + MANIFEST (EpochClaim)"| S3
    Compactor["CompactionWorker (Spot Nodes)\nSlateDB Remote Compaction + TTL Purge"] <-->|"L0 -> L1/L2 Merge"| S3
```

### Component Responsibilities
* **Stateless Proxy (`valkv-apg`):** Edge Pingora API gateway deployed behind AWS NLB in its general-purpose `etcd` + primary/replica shard-aware proxy mode ([`VALKV-LABS/valkv-apg#17`](https://github.com/VALKV-LABS/valkv-apg/issues/17)). Handles fleet Let's Encrypt TLS (`acme::Coordination::Etcd`), tenant authentication/authorization, token-bucket rate limiting, usage metering, `fjall` + `ArcSwap` route caching, and HTTP/2 + gRPC forwarding to shard Primaries.
* **Control Plane (`etcd` + `cheaptable-control`):** A 3-node `etcd` Raft cluster stores authoritative cluster state, node health leases, table metadata, shard topology, and monotonic epochs. A leader-elected `cheaptable-control` service executes placement decisions, table creation sagas, failover promotions, and replica healing via atomic `etcd` transactions.
* **Data Plane Partition Nodes (`cheaptable-node`):** Stateful Rust processes built on `tokio` and `io_uring` hosting shard instances:
  * **Hot-Path Durability Layer (`cheaptable-wal`, adapted from `folio`'s `WalrusJournal` / `WalrusUringJournal`):** Group-commits write batches to local NVMe ring buffers (`io_uring` + `O_DIRECT` 4 KiB-aligned `fdatasync`) and—for HA tables—replicates frames synchronously across 3 Availability Zones over mTLS `tonic` before acknowledging the client.
  * **Cold-Path Storage Engine (`SlateDB`):** Embedded `slatedb::Db` instances per active shard handle MemTable sorting, immutable L0 SSTable uploads to Amazon S3, Bloom filters, hybrid RAM/NVMe read caching (`FoyerCache`), and conditional S3 `MANIFEST` epoch fencing (`EpochClaim`).
* **Background Compaction (`cheaptable-compactor`):** Dedicated Spot compute nodes running SlateDB's `CompactionWorker` to merge SSTables and purge tombstones/expired TTL items off the Primary's critical path.

---

## 2. Functional Requirements (Core Engine)

### FR-1: Multi-AZ Support & Data Placement
* **FR-1.1 AZ-Aware Ring Topology:** For HA tables, the control plane distributes every shard across **3 distinct Availability Zones** (e.g., `us-west-2a`, `us-west-2b`, `us-west-2c`), assigning 1 Primary owner and 2 Backup Replicas.
* **FR-1.2 Deterministic Routing:** Stateless proxies (`valkv-apg`) route incoming requests deterministically by computing `xxh3_64(PartitionKey)` against the table's shard range map directly to the current Primary node (or single owner for Non-HA).
* **FR-1.3 Cross-AZ Quorum Replication:** Upon receiving a write batch for an HA shard, the Primary assigns a monotonically increasing Log Sequence Number (`LSN`) and streams the frame concurrently over persistent mTLS connections to both Backup Replicas.
* **FR-1.4 Backup Replica Isolation:** Backup Replicas operate strictly as **append-only WAL sinks** during normal operation—writing raw WAL frames to local NVMe without opening `SlateDB` instances, building MemTables, or serving reads—minimizing replica CPU and RAM overhead.

### FR-2: Durability & Zero Data Loss Guarantees (HA Mode)
* **FR-2.1 Group-Committed NVMe Durability:** Partition Nodes batch concurrent writes arriving within a configurable window (default: `1–2 ms` or `64 KB`) and execute a single `fdatasync` (`io_uring` `IORING_OP_FSYNC`) to local NVMe before acknowledging the write.
* **FR-2.2 Quorum Acknowledgment:** In HA mode, the Primary returns `200 OK` to the client **only after** its local NVMe `fdatasync` completes AND at least 1 Backup Replica in a separate AZ confirms its own NVMe `fdatasync` (2-of-3 AZ disk quorum).
* **FR-2.3 Checksum Integrity:** Every WAL frame and SSTable block includes a `CRC32C` checksum. Any corrupted tail record detected during recovery is truncated cleanly up to the last valid checksummed `LSN`.
* **FR-2.4 Zero-RPO Failure Survival:** HA tables guarantee zero acknowledged data loss (`RPO = 0`) across any single-node crash, single-NVMe loss, or single-AZ outage/partition, because every acknowledged write is on disk in at least 2 AZs.
* **FR-2.5 Documented Exception (Correlated Multi-AZ Loss):** If the nodes holding *both* quorum copies of a write fail simultaneously **and** their instance-store NVMe does not survive (e.g., a multi-AZ power event where the affected hosts are retired/replaced rather than rebooted in place), acknowledged writes not yet flushed to S3 (at most the un-flushed tail, `<= 30s` or `32 MB` per shard) are lost. If the nodes reboot in place, the `fdatasync`ed WAL is intact and no data is lost. This exception **must** be stated in customer-facing documentation and SLAs (see §3.1); recovery from it increments `cheaptable_ha_quorum_lost_total` and emits a structured event naming the affected shards and LSN range.

### FR-3: SlateDB S3 Persistence & Background Compaction
* **FR-3.1 Hybrid WAL-to-SlateDB Pipeline:** Once a batch achieves quorum (or local durability in Non-HA mode), the Primary applies it to its embedded `slatedb::Db` instance (configured to bypass SlateDB's native S3 WAL flushes, avoiding 50–100ms S3 PUT latency on the hot path).
* **FR-3.2 MemTable Flushing to S3:** When SlateDB's active MemTable reaches a size threshold (default: `32 MB`) or age threshold (default: `30 seconds`), SlateDB sorts entries by `(PartitionKey, RowKey)` and uploads an immutable **L0 SSTable** (with embedded Bloom filter and sparse block index) to Amazon S3 Standard via a VPC S3 Gateway Endpoint.
* **FR-3.3 Atomic Manifest Updates & Fencing:** SlateDB commits new L0 SSTables by atomically updating the shard's `MANIFEST` file in S3 using conditional writes (`If-Match` ETag / `EpochClaim`), preventing stale writers from corrupting state.
* **FR-3.4 WAL Truncation:** Once SlateDB confirms durable L0 SSTable persistence on S3 up to `max_lsn`, the Primary asynchronously broadcasts a `TRUNCATE(max_lsn)` command to Backup Replicas to reclaim local NVMe ring-buffer space.
* **FR-3.5 Decoupled Remote Compaction & Concurrent-Writer Safety:** Background compaction runs via SlateDB's distributed `CompactionWorker` on dedicated Spot compute nodes—merging overlapping L0 SSTables into L1/L2 SSTables (`64 MB–256 MB`), purging tombstones and expired TTL items, and deleting obsolete S3 objects without impacting Primary p99 latency. Concurrent data corruption between an active Primary writer and remote compactors is prevented by four invariants:
  1. **Immutable S3 SSTables:** Primary writers only write new L0 SSTables, and `CompactionWorker`s only read immutable input SSTables and write new output SSTables under unique object IDs; no SSTable is ever mutated in place.
  2. **Coordinator-Only Manifest CAS:** `CompactionWorker`s never modify the `MANIFEST`; only the Compaction Coordinator commits compaction outputs via atomic S3 Compare-And-Swap (`If-None-Match` on sequential manifest IDs). If the Primary flushes a new `L0` SSTable concurrently, the Coordinator's CAS retries against the newer manifest, preserving all newly flushed `L0` files.
  3. **Dual Epoch Fencing:** SlateDB tracks separate `writer_epoch` and `compactor_epoch` values in the `MANIFEST` so stale/zombie writers and compactors are immediately fenced on failover.
  4. **Deferred Garbage Collection:** Obsolete SSTables are only deleted after a GC grace window and only when unreferenced by the latest `MANIFEST` and any active `Checkpoint` pins.
* **FR-3.6 Fine-Grained Read Caching:** Partition Nodes configure SlateDB with the **Foyer hybrid cache (`FoyerCache`)** backed by local NVMe and RAM rather than coarse 4 MiB object-store range caches, preventing read amplification and p99 latency spikes on random small-key lookups.
* **FR-3.7 Idle Polling Controls:** SlateDB background manifest/compaction poll intervals are configurable; idle shard `slatedb::Db` handles are automatically closed/parked after `idle_park_after_seconds` (default: `300s`) and lazily reopened on demand to eliminate unnecessary S3 `LIST`/`GET` API charges on low-traffic tables.

### FR-4: Failover, Fencing & Recovery
* **FR-4.1 Lease-Based Failure Detection:** Partition Nodes maintain a short-lived lease in `etcd` (default: `3-second TTL`, `1-second heartbeat`). Failure to renew triggers automated failover within `< 5 seconds`.
* **FR-4.2 Epoch Fencing (Split-Brain Prevention):** On Primary failure, the Control Plane increments the shard's `Epoch` (`E -> E + 1`) in `etcd` and promotes the Backup Replica with the highest `(last_fsynced_epoch, last_fsynced_lsn)`. All WAL replication frames and proxy RPCs carry the `Epoch`; stale Primaries with `Epoch < CurrentEpoch` are rejected immediately by Replicas, rejected by proxies/nodes, and fenced out of S3 by SlateDB's `EpochClaim`.
* **FR-4.3 Fast Tail Replay:** The newly promoted Primary opens `slatedb::Db` (which reads the latest S3 `MANIFEST` and fences the old Primary via `EpochClaim`), replays only the un-flushed WAL segments (`LSN > manifest.flushed_lsn`) from its local NVMe into SlateDB, and immediately resumes serving traffic without downloading historical SSTables from S3.
* **FR-4.4 Replica Healing:** If a Backup Replica node dies permanently (loss of ephemeral NVMe) or fails lease renewal beyond a configurable healing grace window (default: `30s`), the Control Plane assigns a replacement node in the same AZ. The new Replica streams the active un-flushed WAL tail from the Primary while relying on S3 for all historical data.

### FR-5: Data Model, Indexing & Supported Use Cases
* **FR-5.1 Table & Entity Schema:**
  * Tables are schemaless containers supporting up to **1 MB per entity**.
  * Every entity requires a composite primary key: `PartitionKey` (UTF-8 string, 1–1024 bytes) + `RowKey` (UTF-8 string, 1–1024 bytes), plus up to 252 typed properties (`String`, `Int64`, `Double`, `Boolean`, `Binary`, `DateTime`, `Guid`).
  * System-managed properties per entity: `ETag` (opaque version token for optimistic concurrency) and optional `ExpiresAt` (UTC epoch milliseconds for TTL).
* **FR-5.2 Clustered Primary Index Only (No Secondary Indexes):**
  * The engine maintains a single clustered index on `(PartitionKey, RowKey)`.
  * **Explicit Non-Goals:** Global Secondary Indexes (GSI), Local Secondary Indexes (LSI), cross-partition ACID transactions, and server-side SQL joins are excluded to preserve flat write costs and avoid distributed two-phase commits.
  * **Intra-Partition Secondary Lookup Pattern:** Secondary attribute lookups are supported at the application layer by storing duplicate index pointer entities within the same `PartitionKey` (e.g., `RK = "idx_email_<val>"`) updated atomically via Entity Group Transactions.
* **FR-5.3 Supported Data Operations:**
  * **Point Operations:** `Insert` (fails if exists), `Update` (full replace, optional `If-Match` ETag check), `Merge` (partial property update via SlateDB `MergeOperator`), `Upsert` (`InsertOrReplace` / `InsertOrMerge`), `Delete` (optional `If-Match`), and `GetEntity(PK, RK)` (with optional property projection).
  * **Range Scans:** Ordered prefix/range queries within a single `PartitionKey` (e.g., `PK == 'tenant_1' AND RK >= '2026-01-01' AND RK < '2026-02-01'`), paginated via opaque continuation token (`next_rk`) and bounded by `limit` (max 1,000 entities or 4 MB response page).
  * **Entity Group Transactions (EGT):** Atomic ACID batch operations (`Insert`/`Update`/`Merge`/`Upsert`/`Delete`) of up to **100 entities** (and max **4 MB** total batch payload) sharing the exact same `PartitionKey`, committed as a single atomic WAL frame and SlateDB `WriteBatch`.
  * **TTL (Time-to-Live):** Optional per-entity expiration timestamp enforced lazily during reads (expired entities return `404 NotFound`) and purged physically during SlateDB compaction.
* **FR-5.4 Target Use Cases:**
  1. **Telecom & Cloud Metering / Billing Records:** High-throughput ingestion of usage events keyed by `AccountID` (`PK`) + `Timestamp_EventID` (`RK`) with fast time-range billing rollups.
  2. **IoT & Telemetry State Logs:** Append-heavy device state streams requiring cheap long-term retention on S3 without DynamoDB WCU scaling penalties.
  3. **Distributed Control Plane & Metadata Stores:** Tenant configuration, session state, and routing tables requiring single-digit millisecond key lookups and atomic single-partition batch updates.

---

## 3. Durability Modes: HA vs. Non-HA

Tables declare their durability topology at creation time (`durability_mode` is **immutable** after creation). Both modes share the same S3 SSTable format, `SlateDB` engine, and `valkv-apg` routing pipeline, differing only in replication and failure semantics.

| Dimension | HA Mode (`HA_MULTI_AZ`) | Non-HA Mode (`NON_HA_SINGLE_NODE`) |
| :--- | :--- | :--- |
| **Nodes per Shard** | **3 nodes** across 3 distinct AZs (`1 Primary + 2 Backup Replicas`) | **1 node** in 1 AZ (`1 Owner`, `0 Replicas`) |
| **Write Quorum** | Primary local NVMe `fdatasync` + >= 1 Backup Replica NVMe `fdatasync` | Owner local NVMe `fdatasync` (`FSYNC`, default) **or** MemTable-only (`BUFFERED`) |
| **Data Loss on Node/NVMe Loss** | **Zero (`RPO = 0`)** for any single node/AZ failure; un-flushed tail at risk only if both quorum nodes lose NVMe simultaneously (FR-2.5) | **Possible (`RPO <= 30s` or `32 MB` un-flushed tail)** if node/NVMe dies before S3 L0 flush |
| **Failover RTO** | `< 5 seconds` (promote highest-LSN replica, replay local WAL tail) | `< 10 seconds` (assign replacement node, open `slatedb::Db` from last S3 `MANIFEST` only) |
| **Read Consistency** | Strong (routed strictly to epoch-fenced Primary) | Strong while owner is alive; reverts to last S3 checkpoint upon cold node replacement |
| **Compute & Network Cost** | 3x WAL NVMe + cross-AZ replication traffic | 1x NVMe, zero cross-AZ replication traffic |
| **Target Workloads** | Billing, financial metadata, session state, transactional entities | Dev/staging, ephemeral caches, reproducible telemetry, batch staging tables |

### 3.1 Customer-Facing Durability Guarantees
Public docs and SLAs must state guarantees in these exact terms. A request "succeeds" only when the client receives a success response; writes with no response (timeout, connection reset) may or may not have been applied and must be retried idempotently (ETag / `If-Match`).

| Mode | Acknowledged write survives | Acknowledged write may be lost |
| :--- | :--- | :--- |
| **HA (`HA_MULTI_AZ`)** | Any single node crash, disk loss, or full single-AZ outage. Simultaneous power loss across AZs when nodes reboot in place. | Only if the hosts holding both copies in two AZs fail at the same time **and** lose their local disks before the data reaches S3. Exposure is bounded to the last `<= 30s` / `32 MB` per shard. |
| **Non-HA `FSYNC`** | Process crash, node reboot, power loss with reboot in place. | Node or local-disk loss (host failure, instance stop/replacement) before S3 flush: last `<= 30s` / `32 MB` per shard. |
| **Non-HA `BUFFERED`** | Graceful restart. | Any process crash, reboot, or node loss before the background WAL sync / S3 flush. |

All modes: once data is flushed to S3 (normally within `30s`), it carries S3's durability (11 nines) regardless of node failures. Note that `PREMIUM_PITR` WAL archiving and exports are asynchronous and do **not** close the FR-2.5 window.

### Non-HA Recovery & Restart Behavior
1. **Graceful Restart / Process Crash with Intact NVMe:** When the same Partition Node restarts and re-acquires ownership (with `Epoch = E + 1`), it replays its intact local NVMe WAL (`LSN > manifest.flushed_lsn`) into `slatedb::Db`—losing **zero** locally `fdatasync`ed writes.
2. **Permanent Node / Ephemeral NVMe Loss (`lease` expiry):** The Control Plane detects lease expiry after `3s`, increments `Epoch = E + 1`, and assigns a new single Partition Node (in any healthy AZ). The new node opens `slatedb::Db` from S3 `MANIFEST` using `EpochClaim(E + 1)`, immediately fencing any zombie process. Writes that had not yet been flushed to S3 L0 SSTables are permanently lost; the node increments `cheaptable_nonha_unflushed_tail_reset_total` metric and emits a structured warning event.

---

## 4. Node Assignment, Sharding & Routing

### 4.1 Partitioning & Shard Range Model
* Each table is partitioned into `shard_count` (configurable `1..1024`, default `3` for HA, `1` for Non-HA) contiguous `u64` hash ranges over `[0, u64::MAX]`:
  * Compute partition hash: `h = xxh3_64(PartitionKey.as_bytes())`.
  * Shard `i` owns `[start_i, end_i]` where `start_0 = 0`, `end_{S-1} = u64::MAX`, and ranges are contiguous and non-overlapping.
  * *Why contiguous `u64` intervals instead of `h % S`?* Contiguous intervals allow future online shard splitting (`[start, mid]`, `[mid+1, end]`) without re-hashing unrelated partitions.
* Every entity sharing the same `PartitionKey` always hashes to the exact same `ShardID`, guaranteeing single-shard execution for range scans and Entity Group Transactions (EGT).

### 4.2 AZ-Aware Node Placement Algorithm (HA & Non-HA)
`cheaptable-control` runs placement when provisioning a new table, draining a node, or healing a failed replica:

1. **Candidate Filtering:** Filter nodes in `/cheaptable/v1/nodes/*` where:
   * `etcd` lease is active and `node.state == READY`.
   * `nvme_free_bytes >= min_free_watermark` (default `15%` of total NVMe).
   * `active_shards < node.max_shards`.
   * Tenant isolation constraint matches: `DEDICATED` tenants only match nodes tagged `dedicated_tenant_id == tenant_id`; `SHARED` tenants only match `pool == SHARED`.
2. **Load Scoring:** Score each eligible node using a weighted normalized cost:
   $$\text{Score}(n) = 0.40 \cdot \frac{n.\text{primaries}}{n.\text{max\_primaries}} + 0.25 \cdot \frac{n.\text{total\_shards}}{n.\text{max\_shards}} + 0.20 \cdot \frac{n.\text{nvme\_used}}{n.\text{nvme\_total}} + 0.15 \cdot n.\text{iops\_ewma\_norm}$$
3. **HA Triplet Selection (per Shard `k` of `S`):**
   * Select the lowest-score eligible node in **each of 3 distinct AZs** (`AZ_0`, `AZ_1`, `AZ_2`).
   * Assign Primary AZ by rotating `primary_az_idx = (table_seed + k) % 3` so Primary workload (and read/MemTable CPU) distributes evenly across all 3 AZs rather than concentrating in a single AZ.
   * Apply soft anti-affinity: penalize candidate triplets that already share another shard of the same `table_id` so a single-node crash does not impact all shards of one tenant simultaneously.
4. **Non-HA Single-Node Selection (per Shard `k` of `S`):**
   * Rotate target AZ `(table_seed + k) % num_azs`, then pick the lowest-score node in that AZ.

### 4.3 End-to-End Request Routing Flow
1. Client sends `PutEntity(TableName, PK, RK, Props)` with API key / JWT to `valkv-apg`.
2. `valkv-apg` authenticates tenant (`TenantID`), checks RBAC + rate limit, resolves `TableMetadata` from local `fjall` / `ArcSwap` cache.
3. `valkv-apg` computes `h = xxh3_64(PK)` and looks up `ShardAssignment` -> `(shard_id, epoch, primary_endpoint)`.
4. `valkv-apg` forwards internal mTLS gRPC request carrying `(tenant_id, table_id, shard_id, expected_epoch, payload)` to `primary_endpoint`.
5. Target `cheaptable-node` checks:
   * Does shard exist locally?
   * Is `role == PRIMARY` (or `NON_HA_OWNER`)?
   * Does `expected_epoch == local_epoch`?
6. **Stale Route Handling (During Failover):** If `local_epoch != expected_epoch` or the node is no longer Primary, the node rejects immediately with gRPC `FAILED_PRECONDITION` + metadata `{ code: STALE_EPOCH, current_epoch, known_primary_endpoint }`. `valkv-apg` triggers an immediate cache refresh (awaiting the `etcd` watch or querying `etcd` `/routing/<tid>/<table>/<shard_id>` once) and performs up to **2 bounded retries** (`50ms`, `150ms` jittered backoff) within the request deadline before surfacing `503 Service Unavailable` to the client.

---

## 5. Control Plane API & `etcd` Schema

### 5.1 `etcd` Keyspace Layout (`/cheaptable/v1/`)
All persistent cluster state resides in the 3-node `etcd` Raft cluster under `/cheaptable/v1/`:

| Key Pattern | Value Payload | Lease / Watch | Purpose |
| :--- | :--- | :--- | :--- |
| `/cheaptable/v1/control/leader` | `{ controller_id, endpoint, started_at }` | `etcd` Election Lease (`5s`) | Single active `cheaptable-control` leader |
| `/cheaptable/v1/nodes/<node_id>` | `NodeRecord` (`az`, `grpc_addr`, `wal_addr`, `pool`, `dedicated_tenant_id`, `state`, `capacity`) | Node Lease (`3s` TTL, `1s` renew) | Node liveness & placement eligibility |
| `/cheaptable/v1/tenants/<tenant_id>` | `TenantRecord` (`status`, `tier`, `quotas`, `kms_key_arn`, `api_key_hashes[]`) | Watched by `valkv-apg` | AuthN, quotas, isolation policy |
| `/cheaptable/v1/tables/<tenant_id>/<table_name>` | `TableMetadata` (`table_id`, `durability_mode`, `non_ha_wal_sync`, `backup_tier`, `pitr_retention_days`, `shard_count`, `status`, `s3_prefix`, `default_ttl_sec`) | Watched by `valkv-apg` | Table catalog & schema config |
| `/cheaptable/v1/backups/<tenant_id>/<table_id>/<backup_id>` | `BackupRecord` (`backup_type`, `status`, `target_timestamp_ms`, `expires_at`, `shard_checkpoints[]`, `export_s3_prefix`) | Managed by `control` | Snapshot, PITR & export metadata |
| `/cheaptable/v1/shards/<table_id>/<shard_id>` | `ShardAssignment` (`epoch`, `hash_start`, `hash_end`, `ha_mode`, `primary_node_id`, `replicas[]`, `state`, `flushed_lsn`) | Watched by `cheaptable-node` & `control` | Authoritative shard state & epoch |
| `/cheaptable/v1/routing/<tenant_id>/<table_name>/<shard_id>` | Compact `RoutingEntry` (`shard_id`, `hash_start`, `hash_end`, `epoch`, `primary_grpc_addr`, `state`) | Watched by `valkv-apg` | Lean proxy routing payload |

> **Atomicity Invariant:** Every epoch promotion, shard creation, or table state transition updates `/shards/...` and `/routing/...` in a **single `etcd` `Txn`** guarded by `Compare(ModRevision("/shards/..."))` so `valkv-apg` and `cheaptable-control` never observe split updates.

**As built (M4).**
* `TenantRecord` holds `tier`, `status` (`ACTIVE` / `SUSPENDED`), `quotas`, `kms_key_arn` and an optional `jwt` identity provider (`issuer`, `jwks_url`, `audiences`, `role_claim`). API keys have their own keys, `/cheaptable/v1/apikeys/<tenant_id>/<key_id>` → `ApiKeyRecord` (`role`, `description`, `key_sha256`, `created_at_ms`, `expires_at_ms`), so revoking one key is one delete.
* `valkv-apg` does not watch `/cheaptable/v1/`. The controller leader projects tenants, keys, tables and `routing/` into resources in apg's own etcd format under a separate prefix (default `/cheaptable/apg/v1/`, see §7 *As built*). Keeping it apart keeps the controller's snapshots small, and apg needs no CheapTable-specific code.

### 5.2 Control Plane gRPC & Admin HTTP APIs (`cheaptable-control`)

#### A. Table Management API (External Admin / via `valkv-apg` `/v1/tables`)
* `CreateTable(CreateTableReq) -> CreateTableResp`
* `GetTable(GetTableReq) -> TableMetadata`
* `ListTables(ListTablesReq { prefix, cursor, limit }) -> ListTablesResp`
* `UpdateTable(UpdateTableReq { default_ttl_sec, idle_park_after_seconds, backup_tier, pitr_retention_days, tags }) -> TableMetadata` *(note: `durability_mode` and `shard_count` are immutable; `backup_tier` can be upgraded/downgraded online)*
* `DeleteTable(DeleteTableReq { table_name, if_exists }) -> DeleteTableResp`
* `CreateBackup(CreateBackupReq { table_name, backup_name, retention_days, export_vault }) -> BackupRecord`
* `ListBackups(ListBackupsReq { table_name, cursor, limit }) -> ListBackupsResp`
* `DeleteBackup(DeleteBackupReq { backup_id }) -> DeleteBackupResp`
* `RestoreTableFromBackup(RestoreBackupReq { backup_id, target_table_name, target_durability_mode }) -> TableMetadata`
* `RestoreTableToPointInTime(RestorePitrReq { source_table_name, target_table_name, target_timestamp_ms }) -> TableMetadata` *(requires `PREMIUM_PITR`)*

#### B. Tenant & Auth Admin API (Operator / Control Plane Only)
* `CreateTenant(CreateTenantReq { tenant_id, tier, quotas, kms_key_arn }) -> TenantRecord`
* `UpdateTenantQuotas(UpdateTenantQuotasReq) -> TenantRecord`
* `CreateApiKey(CreateApiKeyReq { tenant_id, role, description, expires_at }) -> { key_id, plaintext_secret }` *(plaintext returned once; SHA-256/Argon2 hash stored in `etcd`)*
* `RevokeApiKey(RevokeApiKeyReq { tenant_id, key_id })`
* `GetTenantUsage(GetTenantUsageReq { tenant_id }) -> TenantUsageStats`

*As built (M4):* gRPC service `cheaptable.v1.TenantAdmin` (`CreateTenant`, `GetTenant`, `ListTenants`, `UpdateTenant` (tier, status, quotas, JWT), `DeleteTenant` (refused while the tenant has tables), `CreateApiKey`, `RevokeApiKey`, `ListApiKeys`), and the matching `cheaptable-ctl` commands. Keys are `ct_live_<16 hex key_id>_<64 hex secret>`; only the SHA-256 of the whole key is stored. `GetTenantUsage` returns, per table, the SST bytes, L0 SSTs and sorted runs read from each shard's SlateDB manifest (the controller needs `--s3-bucket` or `--object-store-dir`), with the tenant's effective quotas (`cheaptable-ctl tenant-usage`).

#### C. Internal Node-to-Control-Plane RPCs (`ControlPlaneInternal`)
* `RegisterNode(NodeSpec) -> { accepted, lease_ttl_sec, assigned_shards[] }`
* `ReportShardTelemetry(stream NodeTelemetry) -> stream ControlDirective`
  * Nodes report `{ shard_id, epoch, role, durable_lsn, flushed_lsn, state, disk_bytes, memtable_bytes }`.
  * Controller sends directives `{ AssignShard, FenceShard, PromoteToPrimary, AddReplica, RemoveReplica, UnassignShard }`.

#### D. Cluster Operations API (SRE / Operator CLI)
* `ListNodes(az_filter, state_filter) -> NodeStatus[]`
* `DrainNode(node_id, timeout_sec)` — gracefully triggers controlled Primary handoff (`Epoch + 1` promotion to in-sync replica after WAL sync) and marks node `DRAINING`.
* `DecommissionNode(node_id)` — drains all shards and removes node from active ring.
* `GetShardMap(tenant_id, table_name) -> ShardAssignment[]`
* `ForceFailover(table_id, shard_id, target_node_id)` — manual operator failover / chaos testing hook.

### 5.3 Failover & Epoch Fencing State Machine (`cheaptable-control`)
When a Primary node's `etcd` lease (`/cheaptable/v1/nodes/<primary_id>`) expires:
1. **Detect & Claim:** `cheaptable-control` leader receives `DELETE` watch event on the node key and identifies all shards where `primary_node_id == dead_node_id`.
2. **State Transition (`FENCING`):** For each affected HA shard, controller runs an atomic `etcd` `Txn` incrementing `epoch: E -> E + 1` and setting `state = FENCING` (immediately invalidating the old Primary's epoch at proxies and replicas).
3. **Select Highest-LSN Survivor:** Controller sends `FenceAndQueryTail(shard_id, new_epoch = E + 1)` over gRPC to both surviving Backup Replicas (`B1`, `B2`). Each replica:
   * Immediately updates its local `min_accepted_epoch = E + 1` (rejecting any late replication frames from the old Primary).
   * Flushes any pending in-memory WAL batch to NVMe (`fdatasync`) and replies with `(last_fsynced_epoch, last_fsynced_lsn)`.
4. **Promote Winner (`PROMOTING -> ACTIVE`):**
   * Controller picks the replica with the highest `(last_fsynced_epoch, last_fsynced_lsn)` (breaking ties by least Primary load) and reconciles any tail delta if the other replica has `LSN` ahead of it (or streams missing tail frames between the two replicas before opening).
   * Controller sends `PromoteShard(shard_id, epoch = E + 1, peer_replica)` to the chosen replica.
   * The new Primary opens `slatedb::Db` with `EpochClaim(E + 1)` (fencing the old Primary from writing to S3 `MANIFEST`), replays local NVMe WAL segments with `LSN > manifest.flushed_lsn`, and returns `READY`.
   * Controller commits `etcd` `Txn` updating `/shards/...` and `/routing/...` with `primary_node_id = winner`, `epoch = E + 1`, `state = ACTIVE`.
5. **Schedule Replica Healing:** After a `30s` grace timer (in case the dead node only rebooted transiently), if the dead node has not re-registered, controller selects a healthy node in the missing AZ, sets `state = CATCHING_UP`, and instructs the new Primary to stream active WAL tail `[manifest.flushed_lsn .. current_lsn]` to bring replication back to 3-of-3.

**As built (M3).** The steps above hold, with these refinements:
* **Triggers:** an `ACTIVE` HA shard fails over when its primary's lease expired, when its primary reopened and reports `NEEDS_EPOCH` (a node may open an HA primary at an epoch at most once: it claims `claims/<epoch>` in S3 with put-if-absent before writing a frame), or when its primary is force-drained.
* **Fence a majority, not just the backups:** while `FENCING` every member (old primary included) serves as a backup at `E + 1`, and the controller fences each one it can reach. It promotes once a majority (2 of 3) answered and `failover_lease_wait` (600 ms, longer than the primary's 500 ms read lease) passed since the last answer. A write is acked only once it is on the primary and one backup (a majority), so any fenced majority holds every acked write in its longest log, and no majority is left to ack at `E`. The winner is a live member whose `(last_epoch, last_lsn)` is the highest of some majority of answers, preferring the old primary on ties and never a force-drained node.
* **No `PromoteShard` RPC or controller-driven tail reconciliation:** promotion is the etcd commit (`primary_node_id`, `ACTIVE`, route). The new primary replays its local WAL, appends an empty marker frame at `E + 1` and applies nothing until that marker reached a backup. It replicates its log to the others (resuming a backup whose last frame it shares, else resetting it to its S3 point), so a lagging member catches up from the new primary.
* **Quorum before apply:** a frame reaches SlateDB (and so S3) only after the primary's and one backup's `fdatasync`; S3 never gets ahead of the log a failover would keep. A stale writer that SlateDB fences while no higher claim exists (an older primary of the same epoch range) reopens and replays instead of dropping its WAL.
* **Reads** are served only while a backup confirmed the primary's epoch within the read lease (heartbeats every 100 ms).
* **Healing and drains add first, then remove.** A backup whose node has been down for `heal_grace` (30 s), or that is drained, is replaced by a node in its AZ when there is one. The new backup joins as a learner (`ShardRecord.joining`): the primary streams to it (reset to the primary's S3 point, then the tail), but it counts for neither the read lease nor failovers. Until the swap a frame is acknowledged only once the other backup has it, or both the leaving and the joining backup do (`max(B, min(X, L))`), so each acknowledged write is on a majority of both member sets. The primary reports the learner in `ShardReport.caught_up` once it holds everything acknowledged; the controller then swaps it in. A failover or primary move drops a joining backup, and healing adds one again.
* **`ForceFailover`** (`ClusterAdmin`, `cheaptable-ctl force-failover`) moves an `ACTIVE` HA shard's primary to a chosen backup through the same fencing path (`failover_to` breaks the tie in its favour).
* **Non-HA failover** is opt-in (`--non-ha-failover-sec`, off by default): once a Non-HA owner's node has been down that long, the controller moves its shards like a forced drain (`MOVING` at `E + 1`), and the new owner reopens them from S3. Otherwise a Non-HA shard leaves a dead node only by a forced drain.

---

## 6. Table Lifecycle & Data Plane API Semantics

### 6.1 `CreateTable` API Contract & Provisioning Saga
**HTTP:** `POST /v1/tables` | **gRPC:** `cheaptable.v1.Admin.CreateTable`

```json
{
  "table_name": "iot_telemetry_v1",
  "durability_mode": "HA_MULTI_AZ",
  "non_ha_wal_sync": "FSYNC",
  "backup_tier": "STANDARD_SNAPSHOTS",
  "pitr_retention_days": 7,
  "pitr_crr_region": null,
  "shard_count": 6,
  "default_ttl_seconds": 2592000,
  "idle_park_after_seconds": 300,
  "if_not_exists": true,
  "tags": { "env": "prod", "team": "edge" }
}
```

**Validation & Semantics:**
1. **Naming & Limits:** `table_name` matches `^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`. `shard_count` in `1..=1024`. `non_ha_wal_sync` (`FSYNC` | `BUFFERED`) is rejected with `400 Bad Request` if `durability_mode == HA_MULTI_AZ`. `backup_tier` defaults to `STANDARD_SNAPSHOTS` (`pitr_retention_days` defaults to `7`; `PREMIUM_PITR` allows `1..=35` days and optional `pitr_crr_region`).
2. **Quota Check:** Verifies `tenant.active_tables + 1 <= quotas.max_tables` and `tenant.active_shards + shard_count <= quotas.max_shards` (`403 Forbidden` / `QuotaExceeded` on breach).
3. **Idempotency (`if_not_exists`):**
   * If table already exists and `status == ACTIVE`:
     * If `if_not_exists == false`: return `409 Conflict (TableAlreadyExists)`.
     * If `if_not_exists == true`: compare `durability_mode` and `shard_count`; if identical, return `200 OK` with existing `TableMetadata`; if different, return `409 Conflict (TableConfigMismatch)`.
   * If table exists with `status == DELETING`: return `409 Conflict (TableDeletingInProgress)`.
4. **Provisioning Saga:**
   * Generate `table_id` (UUIDv7) and S3 prefix `tenants/<tenant_id>/tables/<table_id>/`.
   * Run placement algorithm for all `shard_count` shards (`epoch = 1`).
   * Atomically write `TableMetadata (status = CREATING)` + all `ShardAssignment` records to `etcd`.
   * Fan out `AssignShard` RPCs in parallel to Primary/Owner and Backup nodes (nodes initialize NVMe WAL ring buffers and verify S3 prefix / open `slatedb::Db` with `EpochClaim(1)`).
   * Once all shards report `READY` (within `10s` timeout), atomically commit `TableMetadata (status = ACTIVE)` and publish `/routing/...` entries to `etcd`.
   * On failure or timeout, mark `CREATING -> FAILED`, send `UnassignShard` cleanup RPCs, delete `etcd` records, and return `500 / 503`.

### 6.2 `DeleteTable` Semantics
* `DELETE /v1/tables/{table_name}` atomically deletes `/routing/<tenant_id>/<table_name>/*` and flips `TableMetadata.status = DELETING` in `etcd` (proxies immediately return `404 TableNotFound` for data requests).
* Control Plane sends `UnassignShard` to all owning nodes (closing `slatedb::Db` and unlinking local NVMe WAL ring segments) and enqueues an asynchronous background S3 prefix deletion job (`s3://<bucket>/tenants/<tenant_id>/tables/<table_id>/`) before removing `TableMetadata` from `etcd`.

### 6.3 Data Plane Operations (HTTP/REST + gRPC)
Exposed through `valkv-apg` under `/v1/tables/{table_name}/...` (plus an optional Azure Table Storage compatibility adapter header mode):

| Operation | HTTP Endpoint | Semantics & Preconditions |
| :--- | :--- | :--- |
| **Insert** | `POST /v1/tables/{t}/entities` | Fails with `409 EntityAlreadyExists` if `(PK, RK)` exists and is unexpired. |
| **GetEntity** | `GET /v1/tables/{t}/entities(pk={pk},rk={rk})?select=a,b` | Point lookup; returns `200 OK` + `ETag` header or `404 NotFound` (including expired TTL). |
| **Update (Replace)** | `PUT /v1/tables/{t}/entities(pk={pk},rk={rk})` | Full entity replacement. Honors `If-Match: <etag>` (returns `412 PreconditionFailed` on mismatch; `*` allows unconditional replace of existing entity; missing entity returns `404`). |
| **Merge (Partial)** | `PATCH /v1/tables/{t}/entities(pk={pk},rk={rk})` | Partial property update via SlateDB `MergeOperator` (adds/overwrites specified properties, preserves others). Honors `If-Match` when provided (note: conditional `If-Match` performs a point read on Primary under per-PK lock before queuing WAL write). |
| **Upsert** | `PUT /v1/tables/{t}/entities(pk={pk},rk={rk})?mode=upsert_replace\|upsert_merge` | Inserts if absent or replaces/merges if present (no `If-Match`). |
| **Delete** | `DELETE /v1/tables/{t}/entities(pk={pk},rk={rk})` | Writes tombstone. Honors `If-Match: <etag>` or `*`; returns `404` if absent. |
| **Query / Scan** | `GET /v1/tables/{t}/entities?pk={pk}&rk_start=..&rk_end=..&limit=..&cursor=..` | Single-`PK` ordered lexicographical range scan on `RK`. Enforces max `1000` items or `4 MB` per page; returns `x-ct-next-cursor` if truncated. Cross-partition scans are rejected (`400 PartitionKeyRequired`). |
| **Entity Group Txn** | `POST /v1/tables/{t}/batch` | Atomic ACID batch of `1..=100` operations (`Insert`, `Update`, `Merge`, `Upsert`, `Delete`) all sharing the **same `PartitionKey`**. Rejects mixed `PK`s with `400 CrossPartitionBatchNotSupported`. Any single failure (`409`/`412`/`404`) aborts the entire batch atomically. |

**As built (M4).** The PartitionKey is a path segment, so the proxy can hash it without reading the body:

| Operation | As built |
| :--- | :--- |
| Insert | `POST /v1/tables/{t}/partitions/{pk}/entities` `{"RowKey", "properties", "expires_at_ms"?}` |
| GetEntity | `GET /v1/tables/{t}/partitions/{pk}/entities/{rk}?select=a,b` |
| Replace / Merge | `PUT` / `PATCH .../entities/{rk}` (`If-Match` honoured) |
| Upsert | `PUT` / `PATCH .../entities/{rk}?mode=upsert` (replace / merge) |
| Delete | `DELETE .../entities/{rk}` |
| Query | `GET /v1/tables/{t}/partitions/{pk}/entities?rk_start=&rk_end=&limit=&cursor=` (`next_cursor` in the body and `x-ct-next-cursor`) |
| Batch (EGT) | `POST /v1/tables/{t}/partitions/{pk}/batch` `{"operations": [{"op", "RowKey", "properties", "if_match"}]}` |

Path segments are percent-encoded; the node and the proxy hash the decoded bytes. Properties are JSON values, plus `{"$binary": base64}`, `{"$datetime": ms}` and `{"$guid": "..."}`. Errors are `{"code", "message"}` with `x-ct-code`. A refusal at a stale epoch is `503 STALE_EPOCH` with `x-ct-stale-epoch: <epoch to wait for>`. Table management is `POST/GET /v1/tables` and `GET/PATCH/DELETE /v1/tables/{t}` on the controller. gRPC clients send `x-ct-table` and `x-ct-partition-key` metadata so the proxy can route them.

---

## 7. Stateless Proxy Integration (`valkv-apg` `etcd` Mode + AWS NLB)

[`valkv-apg`](https://github.com/VALKV-LABS/valkv-apg) is a Cloudflare Pingora-based multi-tenant API gateway that already provides ACME/Let's Encrypt TLS, `key_auth`/`jwt_auth`/`mtls_auth`, token-bucket rate limits, usage metering, and `fjall` local config persistence. Rather than maintaining a CheapTable-only proxy fork, CheapTable consumes `valkv-apg`'s general-purpose **`APG_CONFIG_SOURCE=etcd` + Primary/Replica shard-aware proxy mode** (tracked in [`VALKV-LABS/valkv-apg#17`](https://github.com/VALKV-LABS/valkv-apg/issues/17)) behind an AWS Network Load Balancer (NLB):

```mermaid
flowchart LR
    NLB["AWS NLB (TCP :80 / :443 Passthrough)"] -->|"PROXY / XFF + Health Checks"| Proxy

    subgraph Proxy["valkv-apg (Pingora Edge Node, APG_CONFIG_SOURCE=etcd)"]
        direction TB
        TLS["SniAcceptor + acme::Coordination::Etcd\n(Fleet Let's Encrypt HTTP-01 / DNS-01)"]
        Auth["AuthN / AuthZ & Token-Bucket Limiter"]
        ShardRouter["Shard-Aware ProxyHttp\n(PK Extractor + xxh3_64 + StaleEpoch Retry)"]
        HotCache["In-Memory Route & Tenant Snapshot (ArcSwap)"]
        Fjall["Embedded fjall Store\n(ct_routing, ct_tables, ct_tenants, ct_meta)"]
        Sync["EtcdSyncWorker (tokio background task)"]

        TLS --> Auth --> ShardRouter
        HotCache --> ShardRouter
        Sync -->|"Atomic fjall::Batch + Swap"| Fjall
        Sync -->|"Refresh ArcSwap Snapshot"| HotCache
        Fjall -->|"Cold Boot Snapshot"| HotCache
    end

    Etcd["etcd Cluster"] <-->|"Watch /cheaptable/v1/{routing,tables,tenants,acme}"| Sync
    ShardRouter -->|"Pingora HttpPeer (mTLS HTTP/2 + gRPC)"| Nodes["cheaptable-node Cluster (Primary Only)"]
```

### 7.1 `etcd` Watch + `fjall` Persistence Protocol
1. **Local `fjall` Keyspaces:**
   * `ct_meta`: Stores `last_synced_revision` (`i64`) and `etcd_cluster_id`.
   * `ct_tables`: Key = `tenant_id/table_name` -> serialized `TableMetadata` (`table_id`, `shard_count`, `status`).
   * `ct_routing`: Key = `tenant_id/table_name/shard_id` -> serialized `RoutingEntry` (`range_start`, `range_end`, `epoch`, `primary_endpoint`, `replicas[]`, `state`).
   * `ct_tenants`: Key = `tenant_id` (plus secondary index `key_id -> tenant_id`) -> `TenantRecord`, hashed credentials, & quotas.
2. **Startup Sequence (Fast Warm Boot):**
   * On process start, `valkv-apg` opens its local `fjall` store (`APG_DATA_DIR`) and immediately populates the lock-free in-memory `ArcSwap` lookup tables from `fjall`, allowing the proxy to serve even during brief `etcd` unavailability.
   * The `etcd` sync task reads `last_synced_revision`:
     * If present, opens an `etcd` `Watch` stream on `/cheaptable/v1/{routing,tables,tenants}/` starting at `last_synced_revision + 1`.
     * If absent or if `etcd` returns `Err(Compacted)`, it performs a paginated `Range` snapshot at current `header.revision`, replaces `fjall` state atomically via `fjall::Batch`, updates `last_synced_revision`, swaps the `ArcSwap` snapshot, and resumes watching from `revision + 1`.
3. **Incremental Update & Failover Convergence:**
   * Every `WatchResponse` batch commits `PUT`/`DELETE` mutations to `fjall` and atomically swaps the `ArcSwap` route map, targeting **`< 50 ms`** end-to-end propagation from `etcd` failover `Txn` commit to proxy memory.
4. **Primary-Only Forwarding, Multiplexed HTTP/2 & Stale-Route Recovery:**
   * `valkv-apg`'s shard-aware `ProxyHttp` extracts `(table_name, PartitionKey)` (from URI/query/headers/gRPC `x-ct-partition-key` metadata, or JSON body for `POST /entities` & `POST /batch`), hashes `xxh3_64(PK)`, and resolves the `HttpPeer` strictly for the shard's `primary_endpoint` (`replicas` are excluded from writes/strong reads).
   * `cheaptable-node` multiplexes HTTP/2 REST (`axum`) and gRPC (`tonic`) on a single internal mTLS listener (`content-type: application/grpc` dispatch), enabling Pingora to proxy both protocols over pooled HTTP/2 `HttpPeer` connections without JSON-to-Protobuf body transcoding.
   * On a `412`/`503` `StaleEpoch` rejection from a Partition Node, `valkv-apg` refreshes the affected `/cheaptable/v1/routing/...` entry from `etcd` (or awaits watch convergence) and performs up to **2 bounded retries** within the request deadline.
5. **Fleet Let's Encrypt Behind AWS NLB (`acme::Coordination::Etcd`):**
   * Multiple `valkv-apg` instances run behind an AWS NLB (TCP `:80` / `:443` passthrough with `APG_TRUSTED_PROXIES` and `APG_TRAFFIC_HEALTH_PATH`).
   * `acme::Coordination::Etcd` stores ACME leader locks, shared `HTTP-01` challenge tokens, and encrypted TLS certificates under `/cheaptable/v1/acme/`, allowing any proxy instance behind the NLB to answer Let's Encrypt callbacks and serve issued certs with zero Postgres dependency.

**As built (M4).** Upstream `valkv-apg` (etcd mode, `#17`) is used unchanged; it needs `path_segment` key selectors percent-decoded (`VALKV-LABS/valkv-apg#19`, released in 0.1.6). There is no CheapTable code in the proxy. The controller leader publishes, and apg applies, plain apg resources (`<prefix>resources/<kind>/<id>`, JSON `{workspace_id, data}`):
* **One workspace per tenant**, `ct.<tenant>`, reached at `<tenant>.<base_domain>` through the `workspace_base_domains` setting. A tenant's routes, keys and shard maps are visible only on its own host, so another tenant's key is unknown there (`401`). A suspended tenant's workspace is suspended (`403`).
* **One `shard_map` per `ACTIVE` table** (`name` = table name, `hash: xxh3_64`, shards `<table_id>:<shard_id>` with range, epoch and primary). A table's map is one key, written in the first transaction of a sync, so a failover reaches the proxies at once.
* **Services `rest` and `grpc`** with `strategy: partition`. The map is named by path segment 3 (REST) or `x-ct-table`, and the key is path segment 5 or `x-ct-partition-key`. apg strips client copies of `x-ct-shard` and `x-ct-epoch` and sets its own. On a `503` (or gRPC `FAILED_PRECONDITION` / `UNAVAILABLE`) carrying `x-ct-stale-epoch: E`, it waits up to `failover_wait_ms` (1 s) for its map to reach `E` and replays the request on the new primary (2 attempts). Passive health checks ignore `503`, so a stale answer does not mark a node down. Service `admin` forwards `/v1/tables` and `cheaptable.v1.Admin` to the leader.
* **Nodes** check `x-ct-shard` / `x-ct-epoch` against what they host. If the proxy's map is newer, a node waits up to `route_wait` (1 s) for the shard to open, and for a new HA primary to finish replicating its tail. If it knows a newer epoch, it refuses at once with the hint.
* **Measured** (integration tests, debug build, one machine): the proxy applies a moved shard map 3–5 ms after it is written to etcd. A restart with etcd unreachable serves from fjall in 85–120 ms. 140–170 writes through a primary drain all succeeded.
* **Certificates:** `base_domain_tls = acme` gives one wildcard by DNS-01 (needs `APG_ACME_DNS_PROVIDER`, cloudflare or webhook; route53 is not built into apg). `http01` gives one `domain` per tenant by HTTP-01, ordered by one proxy at a time through etcd and shared sealed, which needs no DNS access behind the NLB. `none` means TLS ends in front of the proxy.

---

## 8. Multi-Tenancy, Auth & Resource Isolation

### 8.1 Authentication (AuthN) & Authorization (AuthZ)
* **Credential Types (Terminated at `valkv-apg`):**
  1. **API Keys:** Format `ct_live_<key_id>_<secret>` (or `ct_test_...`). `valkv-apg` looks up `key_id` in `ct_apikeys` (`fjall` / `ArcSwap`), verifies `SHA-256(secret)` in constant time (or Argon2id cache), and binds the request to `(tenant_id, role)`.
  2. **OIDC / JWT Bearer Tokens:** Verified locally at `valkv-apg` via cached JWKS (`RS256`/`EdDSA`), extracting `tenant_id` and `roles` claims.
* **Strict Tenant Identity Binding:** `valkv-apg` **always ignores/strips** untrusted client-supplied `x-tenant-id` headers. The authoritative `TenantContext { tenant_id, key_id, role, request_id }` is injected by `valkv-apg` into signed/mTLS internal gRPC metadata to `cheaptable-node` and `cheaptable-control`.
* **RBAC Roles:**
  * `ReadOnly`: `GetEntity`, `Query`, `GetTable`, `ListTables`.
  * `ReadWrite`: `ReadOnly` + `Insert`, `Update`, `Merge`, `Upsert`, `Delete`, `Batch (EGT)`.
  * `TenantAdmin`: `ReadWrite` + `CreateTable`, `UpdateTable`, `DeleteTable`, `CreateApiKey`, `RevokeApiKey`, `GetTenantUsage`.

### 8.2 Storage, Network & Encryption Isolation
* **Shard & S3 Keyspace Isolation:** Each shard's `slatedb::Db` instance is strictly scoped to a single tenant and table at S3 prefix `s3://<bucket>/tenants/<tenant_id>/tables/<table_id>/shards/<shard_id>/`. Cross-tenant key collisions or scans are structurally impossible.
* **Encryption at Rest & In Transit:**
  * **In Transit:** TLS 1.3 externally; mutual TLS (mTLS) with SPIFFE/workload certs between `valkv-apg`, `cheaptable-node`, `cheaptable-control`, and `etcd`.
  * **At Rest (S3):** S3 SSE-KMS; Enterprise tenants can configure a dedicated `kms_key_arn` on `TenantRecord` so their S3 objects are encrypted under their own revocable KMS CMK.
  * **At Rest (NVMe):** AWS NVMe instance store encrypted via per-boot ephemeral LUKS/dm-crypt key (or AES-256-GCM WAL frame encryption with tenant/node key).

### 8.3 Compute & Noisy-Neighbor Isolation
1. **Ingress Rate Limiting (`valkv-apg`):** Per-tenant token buckets enforced at the proxy edge using `TenantRecord.quotas` (`max_wcu`, `max_rcu`, `max_bytes_per_sec`, `max_concurrent_inflight`), split fairly across active proxy replicas (`quota / active_proxy_count` or Redis/gossip optional in v2). Breaches return `429 Too Many Requests` (`Retry-After: <ms>`) before consuming Partition Node resources.
2. **Partition Node Fair Scheduling:**
   * `cheaptable-node` enforces **Weighted Fair Queuing (WFQ)** by `tenant_id` ahead of the WAL group-commit queue and the read thread/task pool so one tenant's heavy batch burst cannot starve another tenant's `< 5ms` p50 latency.
   * **Per-Shard / Per-Tenant Memory Caps:** `FoyerCache` admission and SlateDB active MemTable budgets are capped per tenant (`max_memtable_bytes_per_tenant`), triggering early L0 flush for heavy writers rather than exhausting shared node RAM.
3. **Dedicated Pool Tier (`SHARED` vs `DEDICATED`):** Enterprise tenants with `tier = DEDICATED` are scheduled exclusively onto `cheaptable-node` instances labeled `dedicated_tenant_id = <tenant_id>`, eliminating all hardware sharing.

**As built (M4).**
* **AuthN at the proxy:** `key_auth` (`x-api-key`, SHA-256 lookup) and, for tenants with a JWT provider, `jwt_auth` (JWKS). The token's `role_claim` (default `ct_role`) names one of the consumers `readonly`, `readwrite` or `admin`. Each route has an `acl` plugin: reads (`GET`, `GetEntity`, `Query`, `GetTable`, `ListTables`) allow all three roles, data writes allow `readwrite` and `admin`, and table management allows only `admin`.
* **TenantContext:** a `request_transformer` sets `x-ct-tenant: <tenant>` and overwrites any client value. The node refuses (`403`) a shard of another tenant, and the controller takes the tenant for table management from that header, ignoring the request body. `key_id` and `role` are not forwarded yet.
* **Rate limits:** `rate_limit` per route (`max_rcu` on reads, `max_wcu` on writes, burst 2×), `concurrency_limit` (`max_concurrent_inflight`) and `bandwidth_limit` (`max_bytes_per_sec`), each divided by `proxy_count`. Over the limit the answer is `429`.
* **WFQ on the node:** at most `max_inflight` (512) data-plane requests run at once. Beyond that they queue per tenant (`x-ct-tenant`) and are let in by start-time fair queueing (cost = 1 + body size / 64 KiB). In the unit test, a tenant flooding the node with 64 concurrent requests left another tenant's p99 under 4× the service time; with FIFO it was 97 ms (about 24×). Node-to-node and controller traffic bypasses it.
* **Memory caps:** a node keeps each tenant under `max_memtable_bytes` by flushing that tenant's largest shard early (only its writers wait). With `max_cache_bytes`, the tenant's shards on a node share a block cache of that size instead of the node's.
* **Internal mTLS:** with `--tls-ca/--tls-cert/--tls-key`, the node and controller listeners require client certificates from the cluster CA, and controller→node and node→node calls present them. Certificates carry the service name `cheaptable.internal` (`--tls-server-name`), not host names. With `--apg-client-cert-file` / `--apg-client-key-file` and `APG_SECRET_KEY`, the controller publishes the cluster CA (`ca_certificate/ct.upstream-ca`) and the proxy's client certificate (`certificate/ct.upstream-client`, its key sealed AES-256-GCM in apg's `v1` format) into apg's prefix, and the services use `https` with the internal server name as SNI. Issuing those certificates on AWS is not automated yet.

---

## 9. Backups, Snapshots & Point-in-Time Recovery (PITR)

> **Scope: post-MVP (M6).** The MVP (M0–M5) ships no backup, snapshot, restore or PITR API. Until M6, `backup_tier` and `pitr_retention_days` are accepted only at their defaults and stored for forward compatibility (any other value returns `400 Bad Request` / `UNIMPLEMENTED`), the `/backups/` etcd keyspace stays empty, and the `CreateBackup` / `ListBackups` / `DeleteBackup` / `Restore*` RPCs return `UNIMPLEMENTED`. Data durability in the MVP is S3's (§3.1). The design below is the M6 target and constrains MVP work only where noted (e.g. FR-3.4 WAL truncation must leave room for a pre-truncate PITR archive hook, and S3 GC must already respect SlateDB checkpoint pins).

CheapTable leverages SlateDB's immutable S3 SSTables, **Checkpoints** (metadata-only manifest pins that block garbage collection), and **Zero-Copy Clones** (`Admin::create_clone`) to provide backups by default and continuous PITR as an opt-in premium capability.

### 9.1 Backup Tiers Comparison

| Capability | Default Tier (`STANDARD_SNAPSHOTS`) | Premium Option (`PREMIUM_PITR`) |
| :--- | :--- | :--- |
| **Provisioning Default** | Enabled by default on all tables (configurable off for ephemeral Non-HA tables) | Opt-in per table at `CreateTable` or enabled online via `UpdateTable` |
| **Automated Cadence** | Scheduled daily SlateDB Checkpoints (default `7-day` retention) | Frequent SlateDB Checkpoints (every `5–15 min`) + continuous S3 WAL archiving |
| **Recovery Granularity** | Latest daily or manual snapshot (`RPO <= 24h`) | **Any 1-second timestamp** within `pitr_retention_days` (`1..=35 days`) |
| **On-Demand Backups** | Instant metadata-only Checkpoints + optional decoupled `export_vault` copy | Instant Checkpoints + decoupled S3 Object Lock vault export |
| **Restore Mechanism** | Zero-copy `Admin::create_clone` into a new target table | Clone from nearest checkpoint `<= target_timestamp_ms` + archived S3 WAL replay |
| **Cross-Region DR (CRR)** | Not included | Optional async S3 CRR of pinned SSTables + `pitr-wal/` to secondary region |
| **Billing / Overhead** | Delta SSTable S3 storage only (`~$0.023/GB-month`); zero hot-path overhead | Delta SSTable storage + compressed S3 `pitr-wal/` storage + batched S3 PUTs |

### 9.2 Default Tier: Scheduled & On-Demand Snapshots (`STANDARD_SNAPSHOTS`)
1. **Checkpoint Execution:** `cheaptable-control` triggers periodic `CreateCheckpoint(lifetime = retention_days)` across all shards of the table. Each shard's Primary pins its current S3 `MANIFEST` version in SlateDB without copying SSTables or pausing writes.
2. **GC Protection:** SlateDB's Garbage Collector preserves all SSTables referenced by active checkpoints until `lifetime` expires or `DeleteBackup` releases the pin.
3. **Zero-Copy Restore (`RestoreTableFromBackup`):** Control Plane provisions a new target table (`target_table_name`) and initializes each shard via SlateDB `Admin::create_clone(source_s3_prefix, checkpoint_id, target_s3_prefix)`, making restored terabyte-scale tables available in seconds.
4. **Decoupled Vault Export (`export_vault = true`):** Because `create_clone` retains a GC dependency on the source table's S3 prefix, `export_vault` triggers an asynchronous background `DbReader` copy job (running on `cheaptable-compactor` workers) to materialize a self-contained SSTable bundle into an isolated backup bucket (with optional S3 Object Lock WORM protection) that survives source `DeleteTable`.

### 9.3 Premium Option: Continuous PITR & WAL Archiving (`PREMIUM_PITR`)
1. **Async S3 WAL Archiving (Off Hot Path):**
   * Hot-path write latency remains unchanged (2-of-3 NVMe `fdatasync` quorum).
   * Before local NVMe WAL truncation (`TRUNCATE(max_lsn)`), the Primary asynchronously batches sealed/flushed WAL frames (compressed with LZ4, flushed every `10–15s` or `16 MB` to amortize S3 PUT costs) to `s3://<bucket>/tenants/<tenant_id>/tables/<table_id>/pitr-wal/shards/<shard_id>/wal_<start_lsn>_<end_lsn>.ctwal`.
   * Backup Replicas do **not** upload PITR WAL segments (avoiding duplicate S3 PUTs); only the active `Epoch`-fenced Primary archives segments. On failover, the newly promoted Primary resumes archiving from `last_archived_lsn + 1`.
2. **Continuous Checkpointing:** Every `5–15 minutes`, each shard records a detached SlateDB Checkpoint stamped with `(checkpoint_id, flushed_lsn, hlc_timestamp_ms)` so PITR restores never need to replay more than `15 minutes` of archived WAL.
3. **Point-in-Time Restore (`RestoreTableToPointInTime`):**
   * Always restores into a **new** table (`target_table_name`) to prevent destructive overwrites.
   * For each shard:
     1. Locate the latest Checkpoint where `checkpoint.hlc_timestamp_ms <= target_timestamp_ms`.
     2. Provision the target shard via `Admin::create_clone` from that checkpoint (`flushed_lsn`).
     3. Stream archived WAL segments from `pitr-wal/` covering `LSN > checkpoint.flushed_lsn` and apply all frames with `frame.timestamp_ms <= target_timestamp_ms` into the cloned `slatedb::Db`.
   * **Multi-Shard Consistency Guarantee:** Because CheapTable restricts transactions to single `PartitionKey`s (within a single shard), cutting WAL replay at `frame.timestamp_ms <= target_timestamp_ms` guarantees **atomic per-entity and per-EGT consistency** across the entire restored table without cross-shard 2PC overhead.

---

## 10. Storage Engine, WAL & Protocol Wire Formats

### 10.1 Binary NVMe WAL Frame & Ring Buffer Format (`cheaptable-wal`)
`cheaptable-wal` is built by extracting and adapting the hot-path journal engine (`WalrusJournal` / `WalrusUringJournal`) from `folio` (internal, archived):
* **Reused from `folio`:** Pipelined group-commit batching, Linux `io_uring` (`IORING_OP_WRITE` + `IORING_OP_FSYNC`) with 4 KiB-aligned `O_DIRECT` buffers (and a portable `pwrite` + `fdatasync` fallback for macOS dev and kernels/sandboxes that block `io_uring`), `CRC32C` frame integrity, and startup torn-tail crash truncation.
* **Simplified vs. `folio`:** BookKeeper ledger primitives (`/folio/id-gen`, ledger rotation/history, `Auditor`/`Worker` recovery, and local `FjallIndex` entry indexing) are **removed**. Each shard instead uses pre-zeroed `64 MB` NVMe ring-buffer segment files (`wal_<start_lsn:020>.seg`) keyed strictly by `(Epoch, LSN)` and reclaimed via `TRUNCATE(max_lsn)` once SlateDB confirms S3 L0 persistence.

```text
+---------------------------------------------------------------------------------+
| WAL Frame Header (40 bytes, little-endian)                                      |
+--------+---------+-------+-------+----------+--------------+-------+------------+
| Magic  | Version | Flags | Epoch | LSN      | TimestampMs  | Len   | HeaderCRC  |
| 4B     | 2B      | 2B    | 8B    | 8B       | 8B           | 4B    | 4B         |
+--------+---------+-------+-------+----------+--------------+-------+------------+
| WAL Batch Payload (Len bytes, padded/unpadded)                                  |
|   - TxnCount (u16), Entries: [OpType, PK, RK, ETag, TTL, Props]                 |
+---------------------------------------------------------------------------------+
| PayloadCRC32C (4 bytes)                                                         |
+---------------------------------------------------------------------------------+
```
* **Magic:** `0x4354574C` (`"CTWL"`).
* **TimestampMs:** Monotonic HLC/UTC millisecond timestamp assigned by Primary on group commit (used for `PREMIUM_PITR` point-in-time cutoffs).
* **Flags:** `bit 0 = EGT_ATOMIC_BATCH`, `bit 1 = COMPRESSED_LZ4`, `bit 2 = CHECKPOINT_MARKER`.
* **Recovery Rule:** On startup/failover, scan forward from `manifest.flushed_lsn`; validate `HeaderCRC` and `PayloadCRC32C`. Upon the first invalid/torn tail frame, truncate the segment at the offset of the last valid frame's end.
* **Gapless LSNs:** Recovery also stops at the first frame whose LSN is not exactly the previous LSN + 1, or whose epoch is lower than the previous frame's. Segments after the stopping point are deleted (they were never acknowledged: a batch is acked only after every segment it touched is `fdatasync`ed), and the rest of the active segment is zeroed so a torn batch can never be spliced onto frames written after restart.
* **Ring-buffer reuse:** `TRUNCATE` renames reclaimed segments to `spare_<n>.seg` and reuses them for rotation without re-zeroing; their stale frames carry LSNs below the new segment's start and are ignored by the gapless rule. A background thread keeps a pre-zeroed spare ready so rotation never zeroes 64 MB on the hot path.
* **Writes:** each group commit is one 4 KiB-aligned write, zero-padded to the block boundary, plus one `fdatasync`; the next flush starts on the following block, so a write never touches a block holding acknowledged frames (as in folio's `LsmcJournal`). Recovery skips the padding. A failed write or `fdatasync` poisons the journal until the shard is reopened and recovered.

### 10.2 SlateDB Key & Value Encoding (`cheaptable-storage`)
Because every shard has its own dedicated `slatedb::Db` instance at its own S3 prefix, keys inside SlateDB only need `(PartitionKey, RowKey)`:
* **SlateDB Key:** `[escape(pk_bytes)][0x00 0x01][rk_bytes]`, where `escape` replaces each `0x00` byte with `0x00 0xFF`.
  * Byte order equals `(PartitionKey, RowKey)` tuple order *across* partitions (a `u16` length prefix was rejected: it orders partitions by length first, so `"b"` < `"aa"`). Every row of a PK shares the prefix `escape(pk) 0x00 0x01`; a PK scan is the half-open range `[escape(pk) 0x00 0x01, escape(pk) 0x00 0x02)`.
* **Record kinds** (leading byte; integers little-endian):
  * `0x01` **Value:** `[0x01][flags: u8][etag: u64][created_at_ms: i64][updated_at_ms: i64][expires_at_ms: i64 (0 = none)][prop_count: u16][properties...]`. Property: `[name_len: u16][name][type: u8][payload]`, names strictly ascending (canonical encoding).
  * `0x02` **Absent:** resolved, no entity (a base expired under merges and nothing recreated it).
  * `0x81` **Ops:** `[0x81][op_count: u32][operand...]`; operand `[flags: u8 (upsert, has_expires)][new_etag: u64][updated_at_ms: i64][expires_at_ms?: i64][set: props][remove_count: u16][names...]`.
* **`MergeOperator` Semantics:**
  * `Merge` / `InsertOrMerge` write an Ops record with one operand.
  * SlateDB calls the merge function both on reads and during compaction, where a missing base may still exist in a lower level. So Ops + Ops **concatenates** (never resolves without a base); Value/Absent + Ops **applies** left-to-right and yields Value or Absent. This is exactly associative.
  * Applying an operand: a base whose TTL expired at or before the operand's `updated_at_ms` counts as absent; on an absent base a `Merge` is a no-op and an `InsertOrMerge` creates the entity; otherwise remove listed props, then set props, replace ETag/`updated_at`, and replace TTL if given.
  * Readers resolve the final record: Value → entity, Absent → not found, Ops → operands applied to no base.

### 10.3 Internal WAL Replication Protocol (`ReplicationService` gRPC / Custom Framing)
* `ReplicateBatch(Epoch, LSN, FrameBytes) -> Ack(Epoch, FsyncedLSN)` — pipelined bidirectional stream over mTLS TCP between Primary and each Backup Replica.
* `TruncateWal(Epoch, FlushedLSN) -> Ack(TruncatedLSN)` — asynchronous ring-buffer reclamation notice once S3 L0 upload confirms.
* `FenceAndQueryTail(NewEpoch) -> (LastEpoch, LastFsyncedLSN)` — issued by `cheaptable-control` during failover.
* `StreamWalTail(Epoch, FromLSN) -> stream WalFrame` — issued during replica healing or tail reconciliation between surviving replicas.

---

## 11. Non-Functional Targets & Operational Constraints

| Metric / Requirement | Target / Specification |
| :--- | :--- |
| **Write Latency (HA 3-AZ)** | `< 5 ms` (p50), `< 12 ms` (p99) for 4 KB payloads across 3 AZs |
| **Write Latency (Non-HA)** | `< 2 ms` (p50), `< 5 ms` (p99) for 4 KB payloads (`FSYNC` local NVMe) |
| **Hot Read Latency** | `< 3 ms` (p99) for entities in MemTable or local NVMe `FoyerCache` |
| **Cold S3 Read Latency** | `< 35 ms` (p99) via cached Bloom filters + S3 byte-range `GET` requests |
| **Proxy Failover Convergence** | `< 50 ms` from `etcd` commit to `valkv-apg` `fjall` + `ArcSwap` update |
| **Failover RTO / RPO (HA)** | `RTO < 5 seconds`, `RPO = 0` for single-node/single-AZ failures; correlated multi-AZ NVMe loss exception per FR-2.5 |
| **Failover RTO / RPO (Non-HA)** | `RTO < 10 seconds`, `RPO <= 30s` or `32 MB` un-flushed MemTable tail on permanent NVMe loss |
| **Storage Economics** | ~$0.023/GB-month (S3 Standard) + flat, payload-size-agnostic write batching |
| **Crate Versioning Policy** | Pin `slatedb` (`v0.18.x`) in `Cargo.lock`; perform rolling single-minor-step upgrades to preserve S3 SSTable/Manifest forward/backward compatibility |

---

## 12. Implementation Workspace & Crate Layout

```text
cheaptable/
├── Cargo.toml                  # Workspace manifest (pinned slatedb = "0.18.x", tokio, tonic, foyer, fjall)
├── proto/                      # Protobuf definitions (dataplane.proto, control.proto, replication.proto)
├── crates/
│   ├── cheaptable-proto/       # Generated tonic/prost bindings
│   ├── cheaptable-core/        # Entity model, typed properties, binary codecs, MergeOperator, xxh3_64 sharding
│   ├── cheaptable-wal/         # Adapted from folio WalrusJournal/WalrusUringJournal (io_uring, O_DIRECT, ring-buffer truncation)
│   ├── cheaptable-storage/     # SlateDB wrapper, FoyerCache setup, EpochClaim adapter, TTL & idle parking
│   ├── cheaptable-node/        # Partition Node daemon (primary, backup sink, non-ha owner, multiplexed HTTP/2+gRPC, WFQ, folio mTLS ChannelPool)
│   ├── cheaptable-control/     # Leader-elected controller, etcd schema/txns, AZ placement, failover state machine
│   └── cheaptable-compactor/   # Dedicated Spot CompactionWorker binary (SlateDB remote compaction + S3 GC)
├── tests/
│   ├── integration/            # Local LocalStack S3 + 3-node etcd + multi-node cluster tests
│   └── chaos/                  # Fault injection (kill -9, AZ network partition, stale epoch, proxy failover)
├── Dockerfile                  # One image per binary (--build-arg BIN=cheaptable-node|control|compactor)
└── deploy/
    ├── local/                  # docker compose: 3-node etcd + LocalStack (S3)
    └── aws/                    # Terraform (stock Ubuntu + Valkvork release) + Valkvork manifests (§14)
```

*(Note: Edge routing, Let's Encrypt ACME, auth, and rate limiting are provided by deploying upstream [`VALKV-LABS/valkv-apg`](https://github.com/VALKV-LABS/valkv-apg) in its `APG_CONFIG_SOURCE=etcd` + primary/replica shard-aware mode per [`VALKV-LABS/valkv-apg#17`](https://github.com/VALKV-LABS/valkv-apg/issues/17).)*

---

## 13. Milestones & Build Plan

### Milestone Overview

| Milestone | Focus | Target Duration | Primary Deliverables |
| :--- | :--- | :--- | :--- |
| **M0** | Foundation & Wire Contracts | Weeks 1–2 | Workspace, Protobuf contracts, entity/key codecs, `xxh3_64` shard mapper |
| **M1** | Single-Node Engine (`Non-HA` E2E) | Weeks 3–5 | `io_uring` NVMe WAL, SlateDB + `FoyerCache`, all entity/EGT ops, Non-HA S3 recovery |
| **M2** | Control Plane & Table Lifecycle | Weeks 6–7 | `etcd` schema, `cheaptable-control` leader, AZ-aware placement, `Create/DeleteTable` |
| **M3** | Cross-AZ HA Replication & Failover | Weeks 8–11 | 2-of-3 WAL replication, `EpochClaim` fencing, `<5s` failover, chaos test suite |
| **M4** | `valkv-apg` Proxy & Multi-Tenancy | Weeks 12–14 | Upstream `valkv-apg` `etcd` mode (#17), NLB/ACME, REST+gRPC node mux, AuthN/RBAC, WFQ |
| **M5** | Remote Compaction, Observability & Hardening (**MVP**) | Weeks 15–18 | Spot `CompactionWorker`, S3 GC, metrics/tracing, AWS deployment via Valkvork (§14), NFR benchmarks |
| **M6** | Backups, Snapshots & PITR (**post-MVP**) | Weeks 19–22 | `STANDARD_SNAPSHOTS` (checkpoints, zero-copy clone restore, `export_vault`), `PREMIUM_PITR` (WAL archiving, timestamp-bounded restore), optional CRR |

---

### Detailed Build Plan & Exit Criteria

#### M0: Foundation, Protobufs & Core Codecs (Weeks 1–2)
* **Tasks:**
  1. Initialize Cargo workspace and pin `slatedb` (`0.18.x`), `foyer`, `fjall`, `etcd-client`, `tonic`, `axum`, `xxhash-rust`, `crc32c`.
  2. Author `dataplane.proto`, `control.proto`, and `replication.proto` (`cheaptable-proto`).
  3. Implement `cheaptable-core`: entity validation (1 MB max, <= 252 properties, key limits), big-endian `(PK, RK)` SlateDB key codec, MessagePack entity value codec, `MergeOperator` operand codec, and `xxh3_64` contiguous shard interval router.
* **Exit Criteria:** 100% unit test coverage on key sort-order preservation, merge associativity, property round-trips, and deterministic shard hashing across platforms.

#### M1: NVMe WAL & Single-Node Storage Engine — Non-HA E2E (Weeks 3–5)
* **Tasks:**
  1. Build `cheaptable-wal` by extracting/adapting `WalrusJournal` and `WalrusUringJournal` from `folio`: replace BookKeeper `(ledger_id, entry_id)` metadata with `(Epoch, LSN, TimestampMs)` framing, preallocated `64 MB` NVMe ring-buffer segments, group-commit batcher (`1–2 ms` / `64 KB` window), `io_uring` `O_DIRECT` 4 KiB-aligned writes + `IORING_OP_FSYNC` (with a portable `pwrite` + `fdatasync` fallback for macOS dev environments), `CRC32C` frame validation, and torn-tail truncation on recovery.
  2. Build `cheaptable-storage`: per-shard `slatedb::Db` lifecycle, S3 `ObjectStore` integration (tested locally against LocalStack S3), `FoyerCache` hybrid RAM/NVMe configuration, lazy TTL enforcement, idle shard parking/unparking, and `MergeOperator` wiring.
  3. Build single-node `cheaptable-node` supporting `Insert`, `Get`, `Update` (`If-Match`), `Merge`, `Upsert`, `Delete`, `Query` (range scan + pagination), and `EGT` (atomic <= 100-entity `PK` batch), plus `NON_HA_SINGLE_NODE` mode (`FSYNC` and `BUFFERED`).
* **Exit Criteria:** Integration suite passes all CRUD, EGT atomicity, TTL expiry, and crash recovery tests (both intact-NVMe tail replay and lost-NVMe cold S3 recovery for Non-HA).

#### M2: Control Plane (`etcd` + `cheaptable-control`) & Table Lifecycle (Weeks 6–7)
* **Tasks:**
  1. Implement `etcd` state layer (`/cheaptable/v1/` schema, atomic `Txn` helpers, `ModRevision` guards).
  2. Implement `cheaptable-control` leader election, `RegisterNode` + 3s lease health monitoring, and the AZ-aware weighted placement algorithm (both 3-AZ HA triplets and 1-AZ Non-HA placement).
  3. Implement `CreateTable` (idempotency, quota checks, `CREATING -> ACTIVE` shard provisioning saga), `GetTable`, `ListTables`, `UpdateTable`, `DeleteTable`, `ListNodes`, `DrainNode`, and `GetShardMap`.
* **Exit Criteria:** Multi-node local cluster spins up with 3-node `etcd`; `CreateTable` provisions 6-shard HA and 1-shard Non-HA tables balanced across 3 simulated AZs; `DrainNode` cleanly reassigns shards.

#### M3: Cross-AZ HA Replication, Epoch Fencing & Failover (Weeks 8–11)
* **Tasks:**
  1. Implement `ReplicationService` persistent mTLS streaming (reusing `folio`'s `tonic` mTLS `ChannelPool` patterns) from Primary to 2 Backup Replicas, 2-of-3 `fdatasync` quorum barrier, and async `TRUNCATE(max_lsn)` propagation.
  2. Wire Backup Replica append-only sink mode (SlateDB closed) and Primary `EpochClaim(E)` S3 `MANIFEST` fencing in `cheaptable-storage`.
  3. Implement the full failover state machine in `cheaptable-control` (`FENCING -> FenceAndQueryTail -> PromoteShard -> ACTIVE`) and background replica healing (`StreamWalTail`).
  4. Build `tests/chaos/`: automated fault injection (`SIGKILL` Primary mid-write, network partition between AZs, slow NVMe disk, simulated split-brain zombie Primary attempting S3 flush).
* **Exit Criteria:**
  * Zero acknowledged writes lost (`RPO = 0`) across 100+ randomized kill/partition chaos runs.
  * Automated failover `RTO < 5 seconds` verified under load.
  * Fenced zombie Primary is rejected by replicas (`Epoch < CurrentEpoch`) and fails S3 `MANIFEST` conditional write (`EpochClaim`).

#### M4: `valkv-apg` Proxy Integration & Multi-Tenancy Isolation (Weeks 12–14)
* **Tasks:**
  1. Integrate upstream [`VALKV-LABS/valkv-apg`](https://github.com/VALKV-LABS/valkv-apg) (`APG_CONFIG_SOURCE=etcd` + Primary/Replica shard-aware mode from `#17`) configured against `/cheaptable/v1/`, verifying `fjall` warm-boot persistence, `ArcSwap` route updates, and `StaleEpoch` retries.
  2. Implement multiplexed HTTP/2 JSON REST (`axum`) and gRPC (`tonic`) DataPlane listeners on `cheaptable-node` over internal mTLS so `valkv-apg` Pingora `HttpPeer` forwards both protocols directly.
  3. Deploy multi-node `valkv-apg` behind AWS NLB with `acme::Coordination::Etcd` for fleet-wide Let's Encrypt TLS (`HTTP-01` / `DNS-01`) and NLB target health checks.
  4. Implement Multi-Tenancy & Auth: `CreateTenant`, `CreateApiKey`/`RevokeApiKey`, JWT verification, `TenantContext` binding, per-tenant token-bucket rate limiting in `valkv-apg`, WFQ scheduling + MemTable/FoyerCache caps in `cheaptable-node`, and `DEDICATED` node pool affinity.
* **Exit Criteria:**
  * `valkv-apg` cold-starts from `fjall` in `< 200 ms` and converges on `etcd` failover events in `< 50 ms` without dropping in-flight client retries.
  * Fleet Let's Encrypt certificate issuance/renewal succeeds behind AWS NLB across multiple `valkv-apg` instances without Postgres.
  * Cross-tenant isolation verified (auth bypass rejected, noisy-neighbor tenant throttled at `429` in proxy and WFQ-isolated on shared Partition Nodes without degrading tenant B p99 latency).
* **Status (as built):** cold start, convergence, retries through a primary move, auth bypass, roles, `429` and WFQ are covered by `tests/integration/tests/proxy.rs`, `mtls.rs`, `admin.rs` and `cheaptable-node` `admission` tests, against a real `valkv-apg` (`CT_TEST_APG_BIN`). Fleet ACME behind the NLB is configured (`deploy/aws`, `BASE_DOMAIN_TLS=http01`) but not yet run on AWS staging.

#### M5: Remote Compaction, Observability & Production Benchmarking — MVP (Weeks 15–18)
* **Tasks:**
  1. Build `cheaptable-compactor` wrapping SlateDB `CompactionWorker` for Spot compute deployment, validating physical tombstone/TTL purge, L0->L1/L2 compaction, and concurrent-writer `MANIFEST` CAS + `writer_epoch`/`compactor_epoch` fencing under active write load.
  2. Implement asynchronous S3 prefix garbage collector for `DELETING` tables (already honouring SlateDB checkpoint pins, so M6 clones and exports need no GC change).
  3. Add Prometheus metrics (WAL `fdatasync` latency, replication quorum lag, `FoyerCache` hit rate, S3 API call counts by op, per-tenant throughput/throttles), OpenTelemetry trace propagation (`proxy -> node -> replica`), and audit logs.
  4. Deploy the full stack to AWS with Valkvork (§14): container images, a 3-AZ cell (etcd, storage, edge node classes) and the workload manifests, from `deploy/aws/`.
  5. Run AWS Multi-AZ load tests on that cell (3 AZs, Graviton NVMe instances, VPC S3 Gateway Endpoint) validating all Section 11 NFRs.
* **Exit Criteria:**
  * Benchmark report confirms `< 5 ms` p50 / `< 12 ms` p99 HA writes, `< 3 ms` p99 hot reads, `< 35 ms` p99 cold S3 reads, `< 5 s` RTO, `0` RPO, and zero data corruption during concurrent active-writer + Spot compaction stress tests.
  * A fresh AWS account reaches a working cell with `make -C deploy/aws apply images deploy`, and a cell is torn down with `make -C deploy/aws destroy`.
* **Status (as built):** `cheaptable-compactor` claims shards under an etcd lease and runs SlateDB compaction and GC for them (nodes with `--remote-compaction` leave both to it), with a TTL purge filter, and deletes the S3 prefixes of tables queued under `gc/` unless a checkpoint pins a shard. Node, controller and compactor serve Prometheus `/metrics` (WAL `fdatasync` latency, per-tenant requests, admission wait and bytes, HA quorum lag, SlateDB object-store calls and block-cache hits). `--otlp-endpoint` exports spans, and `traceparent` flows from the proxy through the node to the backups with each WAL frame. Controller mutations emit audit events (`--audit-log`). The AWS deployment and the benchmark report have not been run.

#### M6: Backups, Snapshots & PITR — post-MVP (Weeks 19–22)
* **Tasks:**
  1. Implement `STANDARD_SNAPSHOTS`: scheduled daily SlateDB Checkpoints per shard, `CreateBackup` / `ListBackups` / `DeleteBackup`, `RestoreTableFromBackup` via `Admin::create_clone`, and the `export_vault` async `DbReader` copy job on `cheaptable-compactor` workers (optional S3 Object Lock).
  2. Implement `PREMIUM_PITR`: pre-truncate async LZ4 `pitr-wal/` S3 archiving by the epoch-fenced Primary (resume from `last_archived_lsn + 1` on failover), 5–15 min continuous checkpoints, and `RestoreTableToPointInTime` timestamp-bounded WAL replay.
  3. Enable `backup_tier` / `pitr_retention_days` / `pitr_crr_region` in `CreateTable` / `UpdateTable` (online tier upgrade/downgrade) and the `/backups/` etcd keyspace.
  4. Optional cross-region DR: async S3 CRR of pinned SSTables and `pitr-wal/`.
  5. Metrics: PITR WAL archive lag, checkpoint age, export job progress.
* **Exit Criteria:**
  * Backup & PITR suite verifies zero-copy snapshot clone restore and 1-second-precision `RestoreTableToPointInTime` recovery across multi-shard tables.
  * `export_vault` bundles restore after the source table is deleted; S3 GC never removes SSTables pinned by a live checkpoint.

---

## 14. Deployment on AWS (Valkvork)

CheapTable runs on AWS under [Valkvork](https://github.com/VALKV-LABS/valkvork), the Valkv Labs workload orchestrator: one controller per cell (SQLite, no Raft) and an agent on every VM, driving Docker. OpenTofu/Terraform provisions **infrastructure only** (VPC, instances, NLB, IAM, S3, ECR, secrets in SSM); every CheapTable process is a Valkvork manifest applied with `valkvork apply`. No Terraform resource starts a CheapTable service.

### 14.1 Cell Layout (one cell per environment and region)

| Node class | Count | Instance (default) | Runs | Ports (VPC-internal) |
| :--- | :--- | :--- | :--- | :--- |
| `controller` | 1 | `t4g.small` | Valkvork controller + agent; `cheaptable-control` | `50051` (agents), `7300` (control gRPC) |
| `etcd` | 3, one per AZ | `t4g.small` | `etcd` (`/cheaptable/v1/`) | `2379`, `2380` |
| `storage` | 3+, round-robin over 3 AZs | `i4g.large` (instance-store NVMe → `/nvme`) | `cheaptable-node` (WAL on `/nvme`, `FoyerCache`) | `7400` (data plane), `7401` (WAL replication) |
| `edge` | 2+, behind the NLB | `t4g.small` | `valkv-apg` (`APG_CONFIG_SOURCE=etcd`) | `443`, `80` from the NLB |

* **S3:** one data bucket per cell (SlateDB prefixes `tenants/<tenant_id>/tables/<table_id>/…`), reached through a VPC S3 Gateway Endpoint; read-write only for the `storage` (and later compactor) role.
* **Images:** `cheaptable-node`, `cheaptable-control`, `cheaptable-compactor` are built from the workspace `Dockerfile` and pushed to the cell's ECR repositories; manifests pin `vX.Y.Z` or `dev-<git sha>`, never `latest`.
* **Secrets:** Valkvork's CA, controller certificate and tokens are generated by Terraform into SSM under `/cheaptable/<cell>/valkvork/`; each node role is denied every other SSM path.
* **Operator access:** Session Manager only. The Valkvork admin API/UI listens on the controller's localhost and is reached by port-forward; no admin port is open to the internet.

### 14.2 `deploy/aws/`

Nodes boot stock Ubuntu 24.04; user data installs Docker and a pinned, SHA256-verified Valkvork release, and formats instance-store NVMe for the `storage` class. Anyone can stand up a cell with `make apply`, `make images` and `make deploy`. The workload manifests (`deploy/aws/workloads/templates/`) and `scripts/deploy.sh` take their per-cell values from the Terraform output `deploy` and a values file, so other Terraform roots that produce the same output can reuse them.

