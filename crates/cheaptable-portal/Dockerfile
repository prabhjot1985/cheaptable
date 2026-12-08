# cheaptable-portal: the /cheaptable and /ops web portals. Build from the repo root:
#   docker build -f crates/cheaptable-portal/Dockerfile -t cheaptable-portal .

FROM node:22-bookworm-slim AS web
WORKDIR /web
COPY crates/cheaptable-portal/web/package.json crates/cheaptable-portal/web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY crates/cheaptable-portal/web/ ./
RUN npm run build

FROM rust:1-bookworm AS build
# protoc (+ the well-known types etcd-client imports) for build scripts; cmake + clang for aws-lc-sys (rustls).
RUN apt-get update \
 && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev cmake clang \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --release --locked --bin cheaptable-portal \
 && install -D -m 0755 target/release/cheaptable-portal /out/app

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /out/app /usr/local/bin/app
COPY --from=web /web/dist /web
ENV RUST_LOG=info CT_PORTAL_WEB_DIR=/web
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/app"]
