# syntax=docker/dockerfile:1.7
# Build stage. Dependencies are compiled first against stub sources, so a change to
# src/ only rebuilds the crate itself and the dependency layer stays cached.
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
 && echo 'fn main() {}' > benches/scanner.rs \
 && cargo build --release --locked --bin guard \
 && rm -rf src benches

# The example policies, the injection model, the migrations and the JSON schema are
# compiled into the binary with include_str!, so they are copied before the build.
COPY src ./src
COPY benches ./benches
COPY migrations ./migrations
COPY schemas ./schemas
COPY model ./model
COPY examples/policies.yaml ./examples/policies.yaml
RUN touch src/main.rs src/lib.rs \
 && cargo build --release --locked --bin guard \
 && strip target/release/guard

# Runtime stage: the binary, the CA bundle (librdkafka and reqwest use it for TLS) and
# the example policy file (POLICY_FILE points at it; mount your own over it).
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --gid 10001 app \
 && useradd --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

COPY --from=build /src/target/release/guard /usr/local/bin/guard
COPY examples/policies.yaml /etc/guard/policies.yaml

ENV HTTP_ADDR=0.0.0.0:8080 \
    POLICY_FILE=/etc/guard/policies.yaml \
    LOG_FORMAT=json \
    RUST_LOG=info

USER 10001:10001
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=3s --start-period=20s --retries=3 \
  CMD ["curl", "-fsS", "http://127.0.0.1:8080/healthz"]

# The same image runs the proxy (serve), the analytics consumer (consume), the
# migrations (migrate) and the tools (eval, bench, dry-run, standin).
ENTRYPOINT ["guard"]
CMD ["serve"]
