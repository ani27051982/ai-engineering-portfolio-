# Author: Animesh Kumar Dubey
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /workspace
COPY pom.xml ./pom.xml
COPY src ./src
RUN mvn --batch-mode --no-transfer-progress -DskipTests package

FROM eclipse-temurin:21-jre
# The base image is rebuilt less often than Ubuntu fixes its packages. pebble is an unused tool in it.
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/* /usr/bin/pebble
WORKDIR /app
RUN useradd --system --uid 10001 appuser
COPY --from=build /workspace/target/sign-in-gateway-0.1.0.jar /app/app.jar
USER 10001
EXPOSE 8080 9080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
