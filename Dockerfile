# Dockerfile unico para todos os servicos. Uso: docker build --build-arg SERVICE=order-service .
# Build em duas etapas: Maven compila (inclusive os modulos events e outbox), a imagem final so tem o JRE.

FROM maven:3.9-eclipse-temurin-25 AS build
ARG SERVICE
WORKDIR /build
COPY . .
RUN --mount=type=cache,target=/root/.m2 \
    mvn -q -B -pl ${SERVICE} -am -DskipTests package

FROM eclipse-temurin:25-jre
ARG SERVICE
RUN useradd --system --no-create-home app \
 && mkdir -p /var/lib/kafka-streams && chown app:app /var/lib/kafka-streams
WORKDIR /app
COPY --from=build /build/${SERVICE}/target/${SERVICE}-*.jar /app/app.jar
USER app
# Porta e configuracao vem do application.yml e de variaveis de ambiente (preparado para Kubernetes)
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
