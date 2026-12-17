# syntax=docker/dockerfile:1
# Multi-stage build of the Java toolkit. One image, three roles chosen by environment variables:
#   API           collector + query API, outbox relay, alert schedule (LLMOBS_CONSUMER_ENABLED=false)
#   online-evals  consumer group llmobs-java.online-evals (LLMOBS_RELAY_ENABLED=false, LLMOBS_ALERTS_ENABLED=false)
#   CLI           any arguments starting with "evals" or "demo" run the command line and exit:
#                 docker run --rm llm-eval-observability-toolkit-java:local evals run --variant pro
#
#   docker build -t llm-eval-observability-toolkit-java:local .
#
# Author: Animesh Kumar Dubey

FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /workspace
# Dependencies first, so source edits reuse this layer.
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
# schemas/, config/ and data/ are shared with the Python implementation and packaged into the jar.
COPY schemas ./schemas
COPY config ./config
COPY data ./data
COPY src ./src
# The tests run in CI (mvn -B verify); the image build only packages.
RUN mvn -B -q -DskipTests package \
 && java -Djarmode=tools -jar target/llm-eval-observability-toolkit-*.jar extract --layers --launcher --destination /workspace/extracted

FROM eclipse-temurin:21.0.8_9-jre-noble AS runtime
RUN groupadd --system --gid 10001 llmobs \
 && useradd --system --uid 10001 --gid llmobs --no-create-home --shell /usr/sbin/nologin llmobs
WORKDIR /app
# Spring Boot layers, least to most often changed, so a code change rebuilds only the last layer.
COPY --from=build /workspace/extracted/dependencies/ ./
COPY --from=build /workspace/extracted/spring-boot-loader/ ./
COPY --from=build /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build /workspace/extracted/application/ ./
USER 10001:10001
ENV PORT=8080 \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError -Djava.io.tmpdir=/tmp"
EXPOSE 8080
# The JRE image has no curl, so the check speaks HTTP over bash's /dev/tcp. Liveness only: a Postgres, Redis
# or Kafka outage must not get the container restarted.
HEALTHCHECK --interval=10s --timeout=3s --start-period=40s --retries=3 \
  CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/${PORT} && printf 'GET /actuator/health/liveness HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3 && grep -q '\"status\":\"UP\"' <&3"]
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
