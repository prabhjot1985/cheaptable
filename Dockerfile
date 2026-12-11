# syntax=docker/dockerfile:1
#
# CheapTable images. Two ways to build:
#
# One binary, picked with BIN (the default target; docker compose and
# deploy/aws `make images` build this way):
#   docker build --build-arg BIN=cheaptable-node       -t cheaptable-node .
#   docker build --build-arg BIN=cheaptable-control    -t cheaptable-control .
#   docker build --build-arg BIN=cheaptable-compactor  -t cheaptable-compactor .
#
# One target per image, all from a single workspace build (the release workflow;
# building the targets one after another compiles the workspace once):
#   docker build --target node      -t cheaptable-node .
#   docker build --target control   -t cheaptable-control .     (+ cheaptable-ctl)
#   docker build --target compactor -t cheaptable-compactor .
#   docker build --target portal    -t cheaptable-portal .      (+ the web frontend)
#   docker build --target export    -o dist .                   (the binaries, no image)

FROM rust:1-bookworm AS toolchain
# protoc (+ the well-known types etcd-client imports) for build scripts; cmake + clang for aws-lc-sys (rustls).
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev cmake clang \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src

# ── One binary (BIN) ──────────────────────────────────────────────────────────
FROM toolchain AS build
COPY . .
ARG BIN
RUN test -n "$BIN" || { echo "--build-arg BIN=<binary> is required" >&2; exit 1; }
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked --bin "$BIN" \
 && install -D -m 0755 "target/release/$BIN" /out/app

# ── Every binary ──────────────────────────────────────────────────────────────
FROM toolchain AS build-all
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked \
      --bin cheaptable-node --bin cheaptable-control --bin cheaptable-ctl \
      --bin cheaptable-compactor --bin cheaptable-portal \
 && mkdir -p /out \
 && for bin in cheaptable-node cheaptable-control cheaptable-ctl cheaptable-compactor cheaptable-portal; do \
      install -m 0755 "target/release/$bin" /out/; \
    done

# The portal's React frontend.
FROM node:22-bookworm-slim AS web
WORKDIR /web
COPY crates/cheaptable-portal/web/package.json crates/cheaptable-portal/web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY crates/cheaptable-portal/web/ ./
RUN npm run build

# The binaries alone: `docker build --target export -o dist .`
FROM scratch AS export
COPY --from=build-all /out/ /

# glibc + libgcc + CA certificates, no shell, uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
ENV RUST_LOG=info
ENTRYPOINT ["/usr/local/bin/app"]

FROM runtime AS node
COPY --from=build-all /out/cheaptable-node /usr/local/bin/app
EXPOSE 7400

# `docker run --entrypoint cheaptable-ctl <image> ...` for the operator CLI.
FROM runtime AS control
COPY --from=build-all /out/cheaptable-control /usr/local/bin/app
COPY --from=build-all /out/cheaptable-ctl /usr/local/bin/cheaptable-ctl
EXPOSE 7300

FROM runtime AS compactor
COPY --from=build-all /out/cheaptable-compactor /usr/local/bin/app
EXPOSE 7500

FROM runtime AS portal
COPY --from=build-all /out/cheaptable-portal /usr/local/bin/app
COPY --from=web /web/dist /web
ENV CT_PORTAL_WEB_DIR=/web
EXPOSE 8090

# ── Default target: the binary BIN names (keep this stage last) ────────────────
FROM runtime AS app
COPY --from=build /out/app /usr/local/bin/app
