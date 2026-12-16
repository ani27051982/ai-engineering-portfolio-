# syntax=docker/dockerfile:1.7
# embedpipe: one static binary for the query API, the Kafka pipeline and the tools.
# Build: docker build -t realtime-embedding-pipeline:local .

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
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/embedpipe ./cmd/embedpipe

# distroless static: no shell, no package manager, CA certificates for the
# managed services' TLS, runs as an unprivileged user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/embedpipe /app/embedpipe
USER 10001:10001
# 8080: query API (serve). 9090: health and metrics of the pipeline command.
EXPOSE 8080 9090
HEALTHCHECK --interval=15s --timeout=4s --start-period=20s --retries=3 \
  CMD ["/app/embedpipe", "healthcheck"]
ENTRYPOINT ["/app/embedpipe"]
CMD ["serve"]
