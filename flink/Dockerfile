FROM flink:1.18.1-scala_2.12-java11

# Connectors: Kafka source/sink, Iceberg sink, and the Hadoop classes Iceberg's catalog needs.
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/flink/lib; \
    curl -fsSLO $MAVEN/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar; \
    curl -fsSLO $MAVEN/org/apache/iceberg/iceberg-flink-runtime-1.18/1.5.2/iceberg-flink-runtime-1.18-1.5.2.jar; \
    curl -fsSLO $MAVEN/org/apache/flink/flink-shaded-hadoop-2-uber/2.8.3-10.0/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar; \
    mkdir -p /data && chown -R flink:flink /data
