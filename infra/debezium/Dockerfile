# Debezium Kafka Connect plus the Confluent Avro converter, which Debezium images no longer
# ship (since Debezium 2.0). The converter talks to Redpanda's Confluent-compatible schema
# registry, so Flink can later read the topics with the debezium-avro-confluent format.
ARG AVRO_CONVERTER_VERSION=8.0.0

FROM alpine:3.22 AS fetch
ARG AVRO_CONVERTER_VERSION
RUN wget -q -O /tmp/avro.zip \
      "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${AVRO_CONVERTER_VERSION}/confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}.zip" \
    && unzip -q /tmp/avro.zip -d /tmp \
    && mv /tmp/confluentinc-kafka-connect-avro-converter-*/lib /tmp/avro-converter

FROM quay.io/debezium/connect:3.7.1.Final
# Each directory under the plugin path is one isolated plugin.
COPY --from=fetch /tmp/avro-converter /kafka/connect/confluent-avro-converter
# Healthcheck and liveness probe, see the script.
COPY --chmod=755 liveness.sh /kafka/liveness.sh
