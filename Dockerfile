# syntax=docker/dockerfile:1.7
#
# Notation Server image: the Rust server, the AOT Dart host worker (with its libsodium) and, when
# you mount one, the web app (WEB_DIR). Build it from the repository root:
#   docker build -t notation-server .
#
# All three stages build for the platform they run on, and the runtime is Debian stable: the
# server and the worker are dynamic glibc binaries (a static musl build would need a C toolchain
# for ring/libsodium and gains nothing here). Override the bases with --build-arg when Debian
# stable moves ahead of the Rust or Dart images.

ARG RUST_IMAGE=rust:1-slim
ARG DART_IMAGE=dart:stable
ARG RUNTIME_IMAGE=debian:stable-slim

# ---- (a) the Rust server -----------------------------------------------------------------------
FROM ${RUST_IMAGE} AS server
WORKDIR /build
# Dependencies first, against empty sources, so a source change does not rebuild them.
COPY Cargo.toml Cargo.lock ./
COPY rust/notation_server/Cargo.toml rust/notation_server/Cargo.toml
RUN mkdir -p rust/notation_server/src \
 && echo 'fn main() {}' > rust/notation_server/src/main.rs \
 && : > rust/notation_server/src/lib.rs \
 && cargo build --release --locked -p notation_server \
 && rm -rf rust/notation_server/src
COPY rust/notation_server rust/notation_server
# The sources are older than the dummy build's files: touch them so cargo rebuilds the crate.
RUN touch rust/notation_server/src/main.rs rust/notation_server/src/lib.rs \
 && cargo build --release --locked -p notation_server \
 && strip target/release/notation-server

# ---- (b) the Dart host worker ------------------------------------------------------------------
FROM ${DART_IMAGE} AS worker
# (the sodium build hook compiles libsodium: it needs a C compiler and make)
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY host_worker/pubspec.yaml host_worker/pubspec.lock ./
RUN dart pub get
COPY host_worker/ ./
# `dart build cli` (not `dart compile exe`, which refuses packages with build hooks) puts the
# executable in bundle/bin and libsodium next to it in bundle/lib.
RUN dart pub get --offline \
 && dart build cli -t bin/host_worker.dart -o build/out \
 && ./build/out/bundle/bin/host_worker --version

# ---- (c) the runtime ---------------------------------------------------------------------------
FROM ${RUNTIME_IMAGE}
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 10001 --user-group --create-home --shell /usr/sbin/nologin notation \
 && mkdir -p /data /srv/web \
 && chown notation:notation /data
COPY --from=server /build/target/release/notation-server /usr/local/bin/notation-server
COPY --from=worker /src/build/out/bundle /opt/host-worker

ENV HOST_WORKER_BIN=/opt/host-worker/bin/host_worker \
    DATA_DIR=/data \
    BIND=0.0.0.0:8080
# Set WEB_DIR=/srv/web (and mount or copy a Flutter web build there) to serve the web app.
USER notation
WORKDIR /data
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
  CMD ["notation-server", "healthcheck"]
ENTRYPOINT ["notation-server"]
CMD ["serve"]
