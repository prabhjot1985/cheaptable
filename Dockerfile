# One image per CheapTable binary:
#   docker build --build-arg BIN=cheaptable-node       -t cheaptable-node .
#   docker build --build-arg BIN=cheaptable-control    -t cheaptable-control .
#   docker build --build-arg BIN=cheaptable-compactor  -t cheaptable-compactor .
# deploy/aws/Makefile (`make images`) builds all three for linux/arm64 (Graviton)
# and pushes them to the cell's ECR repositories.

FROM rust:1-bookworm AS build
# protoc (+ the well-known types etcd-client imports) for build scripts; cmake + clang for aws-lc-sys (rustls).
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev cmake clang \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ARG BIN
RUN test -n "$BIN" || { echo "--build-arg BIN=<binary> is required" >&2; exit 1; }
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked --bin "$BIN" \
 && install -D -m 0755 "target/release/$BIN" /out/app

# glibc + libgcc + CA certificates, no shell, uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /out/app /usr/local/bin/app
ENV RUST_LOG=info
ENTRYPOINT ["/usr/local/bin/app"]
