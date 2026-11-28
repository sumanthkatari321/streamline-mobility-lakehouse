FROM flink:1.20.2-scala_2.12-java17

ARG KAFKA_CONNECTOR_VERSION=3.3.0-1.20
ARG ICEBERG_VERSION=1.9.2

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar" -o /opt/flink/lib/flink-sql-connector-kafka.jar \
    && curl -fsSL "https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/${ICEBERG_VERSION}/iceberg-flink-runtime-1.20-${ICEBERG_VERSION}.jar" -o /opt/flink/lib/iceberg-flink-runtime.jar \
    && curl -fsSL "https://repo.maven.apache.org/maven2/org/apache/flink/flink-s3-fs-hadoop/${FLINK_VERSION:-1.20.2}/flink-s3-fs-hadoop-${FLINK_VERSION:-1.20.2}.jar" -o /opt/flink/plugins/s3-fs-hadoop/flink-s3-fs-hadoop.jar
