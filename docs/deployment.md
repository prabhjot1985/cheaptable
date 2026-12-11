# Deploying CheapTable

The artefacts CheapTable ships as, how they are built and released, and what a deployment needs. For a cluster on your machine see [local-development.md](local-development.md); for AWS see [aws-deployment.md](aws-deployment.md).

## Artefacts

| Artefact | Where | Contents |
|---|---|---|
| `prabhjot1985/cheaptable-node` | [Docker Hub](https://hub.docker.com/r/prabhjot1985/cheaptable-node) | `cheaptable-node` |
| `prabhjot1985/cheaptable-control` | [Docker Hub](https://hub.docker.com/r/prabhjot1985/cheaptable-control) | `cheaptable-control`, plus `cheaptable-ctl` (`--entrypoint cheaptable-ctl`) |
| `prabhjot1985/cheaptable-compactor` | [Docker Hub](https://hub.docker.com/r/prabhjot1985/cheaptable-compactor) | `cheaptable-compactor` |
| `prabhjot1985/cheaptable-portal` | [Docker Hub](https://hub.docker.com/r/prabhjot1985/cheaptable-portal) | `cheaptable-portal` and the built frontend in `/web` |
| `cheaptable-X.Y.Z-linux-x86_64.tar.gz`, `…-linux-aarch64.tar.gz`, `SHA256SUMS` | [GitHub releases](https://github.com/prabhjot1985/cheaptable/releases) | All five binaries |

Every image is multi-arch (`linux/amd64`, `linux/arm64`), `FROM gcr.io/distroless/cc-debian12:nonroot`: glibc, libgcc and CA certificates, no shell, uid 65532. The entrypoint is the binary, so arguments go straight to it, and every flag also reads an environment variable (`CT_*`). `RUST_LOG=info` is set.

| Tag | Moves | Use |
|---|---|---|
| `X.Y.Z` | Never | Production: pin this |
| `X.Y` | To each patch release | |
| `latest` | To each release | Trying things out |
| `edge` | To every push to `main` | Testing unreleased changes |

The binaries in the tarballs are dynamically linked against glibc 2.36+ (Debian 12, Ubuntu 22.04 and later). The portal binary needs its frontend (`--web-dir`); use the image, or build `crates/cheaptable-portal/web` with `npm ci && npm run build`.

## Building

```sh
# one image per target, all from one workspace build
docker build --target node      -t cheaptable-node .
docker build --target control   -t cheaptable-control .
docker build --target compactor -t cheaptable-compactor .
docker build --target portal    -t cheaptable-portal .
docker build --target export    -o dist .                # the binaries only

# or one binary by name (what docker compose and deploy/aws use)
docker build --build-arg BIN=cheaptable-node -t cheaptable-node .
```

Building needs no local toolchain: the build stage is `rust:1-bookworm` with `protoc`, `cmake` and `clang` (for `aws-lc-sys`). Natively: `cargo build --release --locked`.

## Workflows

| Workflow | When | Does |
|---|---|---|
| [`ci.yml`](../.github/workflows/ci.yml) | Every pull request and every push to `main` | `cargo fmt --check`, `clippy -D warnings`; tests on Linux (with an etcd service, so the cluster tests run) and macOS (shard-routing vectors on aarch64); the proxy integration test against a real `valkv-apg` |
| [`tag.yml`](../.github/workflows/tag.yml) | CI passed on a push to `main` | Tags that commit with the next version. Nothing is published |
| [`release.yml`](../.github/workflows/release.yml) | Every push to `main` | Publishes every image as `edge` |
| [`release.yml`](../.github/workflows/release.yml) | You run it for a tag, or push a tag yourself | Releases that tag: versioned images and a GitHub release |

### Version numbers

Every merge to `main` that passes CI is tagged by `tag.yml`. [`scripts/next-version.sh`](../scripts/next-version.sh) picks the number: the next patch by default (`v0.1.3` → `v0.1.4`). Put `#minor` or `#major` in a commit message since the last tag (or in the pull request title that becomes the merge commit's message) to bump that part instead; `#skip-tag` in a commit's own message leaves it untagged. The first tag is the workspace version from `Cargo.toml`, `v0.1.0`. A commit that finishes CI out of order never gets a lower number than an existing tag.

### Releasing

Tagging is automatic; releasing is your choice. Pick any tag on `main` whose commit passed CI:

```sh
git fetch --tags && git tag --sort=-v:refname | head     # what is available
gh workflow run release.yml -f tag=v0.1.4                # or Actions → Release → Run workflow
```

The release:

1. checks the tag is `vX.Y.Z`, is on `main`, and that CI passed on its commit;
2. stamps the version into the workspace ([`scripts/set-version.sh`](../scripts/set-version.sh)), so every binary reports it in `--version` (the committed `Cargo.toml` is not changed);
3. builds every image on a native amd64 and a native arm64 runner (the workspace compiles once per platform: all images share the Dockerfile's `build-all` stage), checks each binary reports the version, and pushes by digest;
4. joins both platforms under `X.Y.Z`, `X.Y` and `latest`, and runs `--version` in each published image;
5. creates the GitHub release with the tarballs, `SHA256SUMS`, the `docker pull` lines and generated notes.

Pushing a tag `vX.Y.Z` yourself releases it the same way. Tags created by `tag.yml` do not start a release on their own, because GitHub never starts workflows from events made with the workflow token.

Add the release's notes to [releases.md](releases.md).

### Secrets

`release.yml` pushes to Docker Hub with two repository secrets (Settings → Secrets and variables → Actions):

| Secret | Value |
|---|---|
| `DOCKERHUB_USERNAME` | `prabhjot1985` |
| `DOCKERHUB_TOKEN` | A Docker Hub personal access token with Read & Write (hub.docker.com → Account settings → Personal access tokens) |

The repositories are created on first push.

## Running the images

What a cluster needs, whatever runs it:

| Service | Count | Needs |
|---|---|---|
| etcd | 3 (one per AZ) | Persistent disk |
| `cheaptable-control` | 1+ (one leads) | etcd; the S3 bucket for `GetTenantUsage` |
| `cheaptable-node` | 3+ over 3 AZs for HA tables | etcd, S3, local NVMe for `--wal-dir` (and the cache), `CT_AZ` per node, a reachable `--advertise-addr` |
| `cheaptable-compactor` | 0+ (needed when nodes run `--remote-compaction`) | etcd, S3 |
| `valkv-apg` | 2+ behind a load balancer | etcd (the prefix `cheaptable-control` publishes under) |
| `cheaptable-portal` | 0+ | etcd, a controller, the edge |

A minimal node:

```sh
docker run -d --name node-1 -p 7400:7400 -v /nvme/wal:/wal \
  -e CT_NODE_ID=node-1 -e CT_AZ=us-east-2a \
  -e CT_ETCD_ENDPOINTS=http://etcd-1:2379,http://etcd-2:2379,http://etcd-3:2379 \
  -e CT_ADVERTISE_ADDR=10.0.1.15:7400 -e CT_WAL_DIR=/wal \
  -e CT_S3_BUCKET=my-cheaptable-data -e CT_S3_REGION=us-east-2 \
  prabhjot1985/cheaptable-node:0.1.0
```

The WAL directory must be owned by uid 65532 (the image's user). S3 credentials come from the usual AWS chain (instance role, `AWS_*` variables). Flags for each binary: [node](components/node.md#configuration), [control](components/control.md#configuration), [compactor](components/compactor.md#configuration), [portal](components/portal.md#configuration); TLS: [net](components/net.md); logs, metrics and traces: [obs](components/obs.md).

[`deploy/local/docker-compose.yml`](../deploy/local/docker-compose.yml) is a complete working example of every service's settings, and [`deploy/aws/workloads/templates/`](../deploy/aws/workloads/templates) the production one.

## Upgrades

- Nodes: drain one (`cheaptable-ctl drain-node`), replace it, undrain it, one at a time. A graceful drain flushes every primary to S3 before moving it, so nothing is replayed from the WAL.
- Controllers are stateless: replace them in any order; a new leader is elected within the election TTL.
- Compactors and portals are stateless: replace at will.
- etcd records are JSON whose readers ignore unknown fields, so a newer controller can add fields while older nodes run.
- SlateDB is pinned to an exact version in `Cargo.toml`. Per spec §11, releases move it one minor version at a time, so in a rolling upgrade old and new nodes read each other's SSTables and manifests.
