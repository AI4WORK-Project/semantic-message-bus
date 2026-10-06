# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
# Multi-stage build: compile with Maven, run on a minimal JRE.
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pipeline/pom.xml pipeline/pom.xml
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q -f pipeline/pom.xml dependency:go-offline
COPY pipeline/src pipeline/src
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q -f pipeline/pom.xml package -DskipTests

FROM eclipse-temurin:21-jre-jammy
ARG PIPELINE_VERSION=dev
LABEL org.opencontainers.image.title="ai4work-semantic-bus" \
      org.opencontainers.image.description="SEM-01 Kafka Streams semantic enrichment pipeline" \
      org.opencontainers.image.version="${PIPELINE_VERSION}"
RUN useradd --system --create-home --uid 10001 sembus
WORKDIR /app
COPY --from=build /build/pipeline/target/semantic-bus-pipeline.jar app.jar
# Artefacts are pinned per release (S10): baked into the image here, or this
# path is mounted from a versioned ConfigMap instead (spec §7).
COPY artefacts /artefacts
RUN chown -R sembus:sembus /app /artefacts
USER sembus
# Reported on /artefacts and in the ai4work.pipeline.version header (§4.3);
# a Kubernetes env entry of the same name (as the Helm chart sets, from
# image.tag) overrides this at deploy time — this is the value plain
# `docker run` / docker-compose see.
ENV SEMBUS_PIPELINE_VERSION=${PIPELINE_VERSION} \
    SEMBUS_ARTEFACTS_DIR=/artefacts \
    SEMBUS_ADMIN_PORT=8080 \
    SEMBUS_STATE_DIR=/tmp/kafka-streams
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
