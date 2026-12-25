# Kafka Connect from the Kafka image, with the Debezium connector for PostgreSQL.
FROM apache/kafka:4.4.0
USER root
ADD --checksum=sha256:2c06bbc7e25dda9c7abcd260fff326896a8b6f54b7e7a77beb1867cd27649346 --chown=appuser:appuser \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/3.8.0.Final/debezium-connector-postgres-3.8.0.Final-plugin.tar.gz \
    /tmp/debezium.tar.gz
RUN mkdir -p /opt/plugins && tar -xzf /tmp/debezium.tar.gz -C /opt/plugins && rm /tmp/debezium.tar.gz
USER appuser
