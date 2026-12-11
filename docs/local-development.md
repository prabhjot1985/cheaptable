# Running CheapTable Locally

Three ways, from fullest to lightest: the whole cluster in Docker with the proxy and portals, the dependencies in Docker with CheapTable binaries run natively, and one node with no dependencies at all.

## Prerequisites

- Rust stable (edition 2024; `rust-toolchain.toml` pins the channel) and `protoc` (`brew install protobuf`, or `apt install protobuf-compiler libprotobuf-dev`)
- Docker with Compose v2: Docker Desktop, OrbStack, Colima or Docker Engine
- `curl`, and Node 22 for the portal frontend (only when working on it)

```sh
cargo build --workspace
cargo test --workspace          # unit tests; cluster tests skip themselves without etcd
```

On macOS the WAL uses the portable backend (`pwrite` + `F_FULLFSYNC`); Linux uses `io_uring` + `O_DIRECT` when it can.

## The whole stack: `make up`

```sh
make up        # build the images, start everything, wait for a leader, seed a demo tenant
```

| Service | Where | |
|---|---|---|
| etcd × 3 | `127.0.0.1:2379`, `:22379`, `:32379` | |
| LocalStack S3 | `http://127.0.0.1:4566` | bucket `cheaptable`, credentials `test` / `test`, region `us-east-1` |
| `cheaptable-control` | `127.0.0.1:7300` | |
| `cheaptable-node` × 6 | `127.0.0.1:7401`…`7406` | 3 simulated AZs (`sim-az-a/b/c`), 2 nodes each, WAL on tmpfs, `--remote-compaction` |
| `cheaptable-compactor` | `127.0.0.1:7500` | |
| `valkv-apg` (etcd mode) | `http://<tenant>.ct.localhost:8080` | mgmt on `127.0.0.1:9100` |
| `cheaptable-portal` | `http://localhost:8090` | |

`make up` seeds tenant `demo` with a `TENANT_ADMIN` key, an HA table `orders` (4 shards) and a few entities through the ops API (`deploy/local/seed.sh`), and writes the key to `data/demo-tenant.env`.

```sh
open http://localhost:8090/cheaptable/    # tenant: demo, key: from `make up` or data/demo-tenant.env
open http://localhost:8090/ops/           # token: dev-ops-token
```

`*.localhost` resolves to `127.0.0.1` in browsers and curl, so tenant hosts need no DNS setup.

### Things to try

```sh
source data/demo-tenant.env     # TENANT=demo, CT_API_KEY=<the key>
alias ctl='cargo run -q -p cheaptable-control --bin cheaptable-ctl --'

# data through the edge, as the tenant
curl -s -X PUT "http://demo.ct.localhost:8080/v1/tables/orders/partitions/p1/entities/r1?mode=upsert" \
  -H "x-api-key: $CT_API_KEY" -d '{"properties": {"qty": 3}}'
curl -s "http://demo.ct.localhost:8080/v1/tables/orders/partitions/p1/entities/r1" -H "x-api-key: $CT_API_KEY"

# the cluster, as an operator
ctl list-nodes
ctl shard-map --tenant demo --table orders
ctl create-table --tenant demo --table cache --mode non-ha
ctl drain-node node-1             # shards move off it; `ctl undrain-node node-1` brings it back

# kill a primary and watch the shard fail over
docker compose -f deploy/local/docker-compose.yml --profile cluster stop node-3
ctl shard-map --tenant demo --table orders
```

### Make targets

| Target | Does |
|---|---|
| `make up` | Build and start everything, wait, seed |
| `make down` / `make clean` | Stop (keep / drop volumes) |
| `make restart` | `down` then `up` (etcd state is not persisted) |
| `make ps`, `make logs [S=service]` | Containers; follow logs |
| `make seed` | Re-run the seed (mints a fresh key) |
| `make web-dev` | Vite dev server with hot reload on `:5173`, API from the stack |
| `make portal-dev` | The portal binary natively on `:8091` against the stack |
| `make test` | Portal unit tests, clippy and the frontend typecheck |
| `make fmt` | `cargo fmt --all` |

The images are built from the workspace [Dockerfile](../Dockerfile) with `BIN=<binary>` (the portal from `crates/cheaptable-portal/Dockerfile`), tagged `cheaptable-*:dev`. To run the published images instead, see [deployment.md](deployment.md#running-the-images).

## Dependencies only

```sh
docker compose -f deploy/local/docker-compose.yml up -d     # etcd × 3 + LocalStack, no CheapTable services
```

Run any CheapTable binary natively against them, e.g. a cluster node:

```sh
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
cargo run -p cheaptable-node -- --node-id n1 --az local-a --listen 127.0.0.1:7410 \
  --etcd-endpoints http://127.0.0.1:2379 --wal-dir ./data/wal-n1 \
  --s3-bucket cheaptable --s3-region us-east-1 --s3-endpoint http://127.0.0.1:4566
```

## One node, no control plane

A static shard file instead of etcd, and a local directory instead of S3 (no Docker at all):

```sh
cargo run -p cheaptable-node -- --node-id n1 --az local-a --listen 127.0.0.1:7400 \
  --shards-config deploy/local/shards.json --wal-dir ./data/wal --object-store-dir ./data/s3
```

Swap `--object-store-dir` for `--s3-bucket cheaptable --s3-region us-east-1 --s3-endpoint http://127.0.0.1:4566` to use LocalStack. Without the proxy, clients talk to the node's `DataPlane` gRPC or REST directly.

## Tests

| Command | Needs |
|---|---|
| `cargo test --workspace` | Nothing; tests that need etcd skip themselves |
| `CT_TEST_ETCD_ENDPOINTS=http://127.0.0.1:2379 cargo test -p cheaptable-integration-tests` | `docker compose -f deploy/local/docker-compose.yml up -d etcd-1 etcd-2 etcd-3` |
| `… CT_TEST_APG_BIN=/path/to/valkv-apg cargo test -p cheaptable-integration-tests --test proxy` | A `valkv-apg` binary (v0.1.6+, built from [VALKV-LABS/valkv-apg](https://github.com/VALKV-LABS/valkv-apg)) |
| `CT_TEST_ETCD_ENDPOINTS=… CT_CHAOS_SEEDS=100 cargo test -p cheaptable-chaos` | etcd, as above (default 2 seeds; the M3 exit criterion is 100+) |

CI runs the same: fmt and clippy, the workspace tests on Linux (with an etcd service) and macOS, and the proxy test against a real `valkv-apg` ([deployment.md](deployment.md#workflows)).

## Troubleshooting

- **`protoc` not found** during the build: install it (above); `etcd-client` also needs the well-known types (`libprotobuf-dev` on Debian/Ubuntu).
- **The portal shows no leader:** `make logs S=control`; the controller needs all three etcd members up.
- **`curl` to `*.ct.localhost` fails:** some resolvers do not map `*.localhost`; add `-H 'host: demo.ct.localhost'` and use `http://127.0.0.1:8080`.
- **Ports already in use:** `make down`, or stop whatever holds `2379`, `4566`, `7300`, `7401-7406`, `8080`, `8090`.
