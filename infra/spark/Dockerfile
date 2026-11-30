# Spark 4.0 + Iceberg + S3A, serving Spark Connect on port 15002.
FROM apache/spark:4.0.1-scala2.13-java17-python3-ubuntu

ARG ICEBERG_VERSION=1.10.1
# Spark 4.0.1 ships Hadoop 3.4.1 client jars; hadoop-aws must match that version exactly.
ARG HADOOP_VERSION=3.4.1
# AWS SDK v2 that Hadoop 3.4.1 is built against (hadoop-project pom: aws-java-sdk-v2.version).
ARG AWS_SDK_VERSION=2.24.6

USER root
RUN set -eux; \
    if [ ! -f "/opt/spark/jars/hadoop-client-api-${HADOOP_VERSION}.jar" ]; then \
      echo "HADOOP_VERSION=${HADOOP_VERSION} does not match the Hadoop jars in this Spark image:" >&2; \
      ls /opt/spark/jars | grep '^hadoop-client' >&2; \
      exit 1; \
    fi; \
    maven=https://repo1.maven.org/maven2; \
    cd /opt/spark/jars; \
    wget -q "${maven}/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar"; \
    wget -q "${maven}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    wget -q "${maven}/software/amazon/awssdk/bundle/${AWS_SDK_VERSION}/bundle-${AWS_SDK_VERSION}.jar"; \
    chown spark:spark ./*.jar
USER spark
