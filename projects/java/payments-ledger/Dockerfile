# syntax=docker/dockerfile:1
# Multi-stage build of the payments ledger service. The build context is this project directory, because the
# jar packages the Kafka message schemas (schemas/) and the sample settlement files (data/) next to the
# service code.
#
#   docker build -t payments-ledger-java:local .
#
# One image runs both roles: the API (payments, ledger, reconciliation, outbox relay) and the worker (the
# merchant statements consumer); docker-compose.yml and k8s/ pick the role with LEDGER_RELAY_ENABLED and
# LEDGER_KAFKA_STATEMENTSENABLED.
#
# Author: Animesh Kumar Dubey

FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
# Dependencies first, so source edits reuse this layer.
COPY service/pom.xml service/pom.xml
RUN mvn -B -q -f service/pom.xml dependency:go-offline
COPY permissions.json permissions.json
COPY schemas/ schemas/
COPY data/ data/
COPY service/src service/src
# The tests run in CI (mvn -B verify); the image build only packages.
RUN mvn -B -q -f service/pom.xml -DskipTests package \
 && cp service/target/payments-ledger-service-*.jar /src/app.jar

FROM eclipse-temurin:21.0.8_9-jre-noble AS runtime
RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=build --chown=root:root /src/app.jar /app/app.jar
USER 10001:10001
ENV PORT=8080 \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError -Djava.io.tmpdir=/tmp"
EXPOSE 8080
# The JRE image has no curl, so the check speaks HTTP over bash's /dev/tcp. Liveness only: a Postgres or Redis
# outage must not get the container restarted.
HEALTHCHECK --interval=10s --timeout=3s --start-period=40s --retries=3 \
  CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/${PORT} && printf 'GET /healthz HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3 && grep -q '\"status\":\"UP\"' <&3"]
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
