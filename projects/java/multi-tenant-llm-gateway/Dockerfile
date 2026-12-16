# syntax=docker/dockerfile:1
# Multi-stage build of the gateway. One image runs both processes:
#   API      chat, RAG, admin; publishes usage events to Kafka (GATEWAY_BILLING_CONSUMER_ENABLED=false)
#   billing  consumer group gateway-billing; writes the ledger and daily totals (GATEWAY_PUBLISHER_ENABLED=false)
#
#   docker build -t multi-tenant-llm-gateway:local .

FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /workspace
# Dependencies first, so source edits reuse this layer.
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY schemas ./schemas
COPY src ./src
# The tests run in CI (mvn -B verify); the image build only packages.
RUN mvn -B -q -DskipTests package \
 && java -Djarmode=tools -jar target/multi-tenant-llm-gateway-*.jar extract --layers --launcher --destination /workspace/extracted

FROM eclipse-temurin:21.0.8_9-jre-noble AS runtime
RUN groupadd --system --gid 10001 gateway \
 && useradd --system --uid 10001 --gid gateway --no-create-home --shell /usr/sbin/nologin gateway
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
