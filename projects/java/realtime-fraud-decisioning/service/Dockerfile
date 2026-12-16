# Multi-stage build. Build context is the repository root so the exported model can be packaged:
#   docker build -f service/Dockerfile -t fraud-decisioning-service .

FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY service/pom.xml service/pom.xml
RUN mvn -B -q -f service/pom.xml dependency:go-offline
COPY model/fraud_model.json model/fraud_model.json
COPY service/src service/src
RUN mvn -B -q -f service/pom.xml -DskipTests package

FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 app
WORKDIR /app
COPY --from=build /src/service/target/fraud-decisioning-service-*.jar /app/app.jar
USER 10001
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
