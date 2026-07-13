# syntax=docker/dockerfile:1.7

ARG FLINK_BASE_IMAGE=apache/flink:2.2.1-scala_2.12-java17
FROM ${FLINK_BASE_IMAGE}

LABEL org.opencontainers.image.title="Flink Risk Platform runtime"
LABEL org.opencontainers.image.description="Flink 2.2.1 with the matching Prometheus metrics reporter"

USER root

ADD --checksum=sha256:8d15ef6c3291b86afaac9ee89c7c15f76af41ee20edae69970f4750b9be6038c \
    --chown=flink:flink \
    https://repo.maven.apache.org/maven2/org/apache/flink/flink-metrics-prometheus/2.2.1/flink-metrics-prometheus-2.2.1.jar \
    /opt/flink/opt/flink-metrics-prometheus-2.2.1.jar

RUN test -r /opt/flink/opt/flink-metrics-prometheus-2.2.1.jar

USER flink
