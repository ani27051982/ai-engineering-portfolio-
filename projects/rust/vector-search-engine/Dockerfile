# syntax=docker/dockerfile:1.7
# Build stage. Dependencies are compiled first against stub sources, so that a change
# to src/ only rebuilds the crate itself and the dependency layer stays cached.
FROM rust:1.97-slim-bookworm AS build

# librdkafka is built from source (cmake) with a vendored OpenSSL (perl) and zlib.
RUN apt-get update \
 && apt-get install -y --no-install-recommends cmake make g++ perl pkg-config \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src benches \
 && echo 'fn main() {}' > src/main.rs \
 && touch src/lib.rs \
 && echo 'fn main() {}' > benches/hnsw.rs \
 && cargo build --release --locked --bin vse \
 && rm -rf src benches

# The corpus, the evaluation questions, the migrations and the JSON schemas are
# compiled into the binary with include_str!, so they are copied before the build.
COPY src ./src
COPY benches ./benches
COPY migrations ./migrations
COPY schemas ./schemas
COPY data ./data
RUN touch src/main.rs src/lib.rs \
 && cargo build --release --locked --bin vse \
 && strip target/release/vse

# Runtime stage: the binary and the CA bundle (librdkafka probes it for TLS).
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 10001 app \
 && useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

COPY --from=build /src/target/release/vse /usr/local/bin/vse

ENV HTTP_ADDR=0.0.0.0:8080 \
    LOG_FORMAT=json \
    RUST_LOG=info

USER 10001:10001
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD ["curl", "-fsS", "http://127.0.0.1:8080/healthz"]

# The same image runs the migrations (vse migrate), the CLI (vse ingest, vse ask,
# vse eval, vse bench) and the service; see docker-compose.yml and k8s/.
ENTRYPOINT ["vse"]
CMD ["serve"]
