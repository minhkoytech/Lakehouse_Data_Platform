# Flink 1.20 (LTS) with the jars the e-wallet CDC job needs:
#   Kafka source, Debezium Avro decoding through a Confluent-compatible registry,
#   Iceberg sink (REST catalog, S3FileIO) and the Hadoop client classes Iceberg's Flink
#   integration loads its configuration with.
FROM flink:1.20.5-scala_2.12-java17

ARG FLINK_VERSION=1.20.5
ARG KAFKA_CONNECTOR_VERSION=3.4.0-1.20
ARG ICEBERG_VERSION=1.10.1
ARG HADOOP_VERSION=3.4.1

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends curl; \
    rm -rf /var/lib/apt/lists/*; \
    maven=https://repo1.maven.org/maven2; \
    cd /opt/flink/lib; \
    curl -fsSLO "${maven}/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"; \
    curl -fsSLO "${maven}/org/apache/flink/flink-sql-avro-confluent-registry/${FLINK_VERSION}/flink-sql-avro-confluent-registry-${FLINK_VERSION}.jar"; \
    curl -fsSLO "${maven}/org/apache/iceberg/iceberg-flink-runtime-1.20/${ICEBERG_VERSION}/iceberg-flink-runtime-1.20-${ICEBERG_VERSION}.jar"; \
    curl -fsSLO "${maven}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fsSLO "${maven}/org/apache/hadoop/hadoop-client-api/${HADOOP_VERSION}/hadoop-client-api-${HADOOP_VERSION}.jar"; \
    curl -fsSLO "${maven}/org/apache/hadoop/hadoop-client-runtime/${HADOOP_VERSION}/hadoop-client-runtime-${HADOOP_VERSION}.jar"; \
    chown flink:flink ./*.jar; \
    # Checkpoints live on a named volume mounted here; the directory must exist and belong
    # to flink so the empty volume inherits that ownership.
    mkdir -p /opt/flink/checkpoints; \
    chown flink:flink /opt/flink/checkpoints

COPY --chown=flink:flink sql/ /opt/flink/sql/
COPY --chown=flink:flink submit.sh /opt/flink/submit.sh
