# syntax=docker/dockerfile:1
# Multi-stage build of the regulated-docs RAG assistant (Java 21, Spring Boot). One image runs the HTTP API,
# the outbox relay and the doc-stats consumer (REGRAG_RELAY_ENABLED / REGRAG_CONSUMER_ENABLED split them), and
# the eval command line:
#
#   docker build -t regulated-docs-rag-assistant:local .
#   docker run --rm -p 8080:8080 regulated-docs-rag-assistant:local                      # offline API
#   docker run --rm regulated-docs-rag-assistant:local eval run --k 5                     # eval table
#
# Author: Animesh Kumar Dubey

FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /workspace
# Dependencies first, so source edits reuse this layer.
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY schemas ./schemas
COPY src ./src
# The tests run in CI (mvn -B verify); the image build only packages.
RUN mvn -B -q -DskipTests package \
 && java -Djarmode=tools -jar target/regulated-docs-rag-assistant-*.jar extract --layers --launcher --destination /workspace/extracted

FROM eclipse-temurin:21.0.8_9-jre-noble AS runtime
RUN groupadd --system --gid 10001 regrag \
 && useradd --system --uid 10001 --gid regrag --no-create-home --shell /usr/sbin/nologin regrag
WORKDIR /app
# Spring Boot layers, least to most often changed, so a code change rebuilds only the last layer.
COPY --from=build /workspace/extracted/dependencies/ ./
COPY --from=build /workspace/extracted/spring-boot-loader/ ./
COPY --from=build /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build /workspace/extracted/application/ ./
# The synthetic corpus, the golden eval set and the gate baseline (read only at runtime).
COPY data ./data
COPY baselines ./baselines
USER 10001:10001
ENV PORT=8080 \
    REGRAG_CORPUS_DIR=/app/data/corpus \
    REGRAG_GOLDEN_PATH=/app/data/eval/golden.jsonl \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError -Djava.io.tmpdir=/tmp"
EXPOSE 8080
# The JRE image has no curl, so the check speaks HTTP over bash's /dev/tcp. Liveness only: a Postgres, Redis
# or Kafka outage must not get the container restarted.
HEALTHCHECK --interval=10s --timeout=3s --start-period=40s --retries=3 \
  CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/${PORT} && printf 'GET /healthz HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3 && grep -q '\"status\":\"ok\"' <&3"]
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
