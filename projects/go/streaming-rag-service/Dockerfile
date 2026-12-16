# syntax=docker/dockerfile:1.7
# Build stage: a static binary (no cgo). Migrations and event schemas are
# embedded in it with go:embed, so the runtime image needs only the binary and
# the sample data.
FROM golang:1.27-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations
COPY schemas ./schemas
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/ragsvc ./cmd/ragsvc

# Runtime stage: distroless static (no shell, no package manager), non-root.
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/ragsvc /app/ragsvc
# The synthetic corpus (for --seed and `ragsvc eval`), the eval set and the glossary.
COPY data ./data
ENV RAG_HTTP_ADDR=:8080 \
    LOG_FORMAT=json
USER 10001:10001
EXPOSE 8080 9090
# The API's liveness endpoint. The worker serves /healthz on 9090; compose and
# Kubernetes override this check for it (ragsvc healthcheck --url ...).
HEALTHCHECK --interval=15s --timeout=4s --start-period=20s --retries=3 \
  CMD ["/app/ragsvc", "healthcheck"]
# The same image runs every role: serve, worker, migrate, topics, ingest, ask, eval.
ENTRYPOINT ["/app/ragsvc"]
CMD ["serve"]
