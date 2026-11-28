# Multi-stage Dockerfile reutilizado por todos os microsserviços Spring Boot
FROM maven:3.9.9-eclipse-temurin-21-alpine AS build
WORKDIR /workspace

COPY pom.xml .
COPY common-events/pom.xml common-events/pom.xml
COPY local-amqp-broker/pom.xml local-amqp-broker/pom.xml
COPY agendamento-service/pom.xml agendamento-service/pom.xml
COPY notificacao-service/pom.xml notificacao-service/pom.xml
COPY analytics-service/pom.xml analytics-service/pom.xml
COPY api-gateway/pom.xml api-gateway/pom.xml

COPY common-events/src common-events/src
COPY local-amqp-broker/src local-amqp-broker/src
COPY agendamento-service/src agendamento-service/src
COPY notificacao-service/src notificacao-service/src
COPY analytics-service/src analytics-service/src
COPY api-gateway/src api-gateway/src

ARG MODULE
RUN mvn -pl "${MODULE}" -am clean package -DskipTests

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
ARG MODULE
COPY --from=build /workspace/${MODULE}/target/*.jar app.jar
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
