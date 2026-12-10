FROM confluentinc/cp-schema-registry:8.0.4 AS schema-converters
FROM apache/kafka:4.0.0
USER root
ADD --checksum=sha256:88d0ad9bf6df315e42ae043d1cdd217b7bea024b83de5c3743c7c439e4a7f18f https://repo.maven.apache.org/maven2/io/debezium/debezium-connector-mysql/3.2.5.Final/debezium-connector-mysql-3.2.5.Final-plugin.tar.gz /tmp/mysql-plugin.tar.gz
RUN mkdir -p /opt/connect/plugins && tar -xzf /tmp/mysql-plugin.tar.gz -C /opt/connect/plugins && rm /tmp/mysql-plugin.tar.gz
COPY --from=schema-converters /usr/share/java/kafka-serde-tools/ /opt/connect/plugins/schema-converters/
COPY connect-distributed.properties /opt/connect/worker.properties
USER appuser
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect/worker.properties"]
