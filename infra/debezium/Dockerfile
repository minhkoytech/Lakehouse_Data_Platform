# Debezium Kafka Connect plus the Confluent Avro converter, which Debezium images no longer
# ship (since Debezium 2.0). The converter talks to Redpanda's Confluent-compatible schema
# registry, so Flink can later read the topics with the debezium-avro-confluent format.
ARG AVRO_CONVERTER_VERSION=8.0.0
# Prometheus JMX exporter, loaded as a Java agent through KAFKA_OPTS in docker-compose.yml
# (metrics on port 9404, MBeans chosen in jmx-exporter.yml).
ARG JMX_EXPORTER_VERSION=1.7.0

FROM alpine:3.22 AS fetch
ARG AVRO_CONVERTER_VERSION
ARG JMX_EXPORTER_VERSION
RUN wget -q -O "/tmp/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
      "https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"
RUN wget -q -O /tmp/avro.zip \
      "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${AVRO_CONVERTER_VERSION}/confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}.zip" \
    && unzip -q /tmp/avro.zip -d /tmp \
    && mv /tmp/confluentinc-kafka-connect-avro-converter-*/lib /tmp/avro-converter

FROM quay.io/debezium/connect:3.7.1.Final
# Each directory under the plugin path is one isolated plugin.
COPY --from=fetch /tmp/avro-converter /kafka/connect/confluent-avro-converter
# Outside /kafka/libs (not on Connect's classpath) and outside /kafka/config, a volume that
# keeps its old contents when the container is recreated. The image's own ENABLE_JMX_EXPORTER
# reads its rules from that volume, so an updated file would never reach it.
COPY --from=fetch /tmp/jmx_prometheus_javaagent-*.jar /kafka/jmx/jmx_prometheus_javaagent.jar
COPY jmx-exporter.yml /kafka/jmx/jmx-exporter.yml
# Healthcheck and liveness probe, see the script.
COPY --chmod=755 liveness.sh /kafka/liveness.sh
