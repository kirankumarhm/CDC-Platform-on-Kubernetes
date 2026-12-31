# Custom Kafka Connect runtime image bundling Debezium 3.8.0.Final sink connectors:
#   - debezium-connector-mongodb       (io.debezium.connector.mongodb.MongoDbSinkConnector)
#   - debezium-connector-elasticsearch (io.debezium.connector.elasticsearch.ElasticsearchSinkConnector, incubating in 3.8)
# Build:
#   docker build -t local/cdc-kafka-connect:3.8.0 base/kafka-connect
#   kind load docker-image local/cdc-kafka-connect:3.8.0 --name <cluster-name>
FROM quay.io/strimzi/kafka:1.4.0-kafka-4.4.0

ARG DEBEZIUM_VERSION=3.8.0.Final
ARG MAVEN_BASE=https://repo1.maven.org/maven2/io/debezium

USER root:root

RUN mkdir -p /opt/kafka/plugins/debezium-mongodb \
             /opt/kafka/plugins/debezium-elasticsearch \
    && curl -fsSL "${MAVEN_BASE}/debezium-connector-mongodb/${DEBEZIUM_VERSION}/debezium-connector-mongodb-${DEBEZIUM_VERSION}-plugin.tar.gz" \
       -o /tmp/mongo-plugin.tar.gz \
    && curl -fsSL "${MAVEN_BASE}/debezium-connector-mongodb/${DEBEZIUM_VERSION}/debezium-connector-mongodb-${DEBEZIUM_VERSION}-plugin.tar.gz.sha1" \
       -o /tmp/mongo-plugin.tar.gz.sha1 \
    && echo "$(cat /tmp/mongo-plugin.tar.gz.sha1)  /tmp/mongo-plugin.tar.gz" | sha1sum -c - \
    && tar -xzf /tmp/mongo-plugin.tar.gz -C /opt/kafka/plugins/debezium-mongodb \
    && curl -fsSL "${MAVEN_BASE}/debezium-connector-elasticsearch/${DEBEZIUM_VERSION}/debezium-connector-elasticsearch-${DEBEZIUM_VERSION}-plugin.tar.gz" \
       -o /tmp/es-plugin.tar.gz \
    && curl -fsSL "${MAVEN_BASE}/debezium-connector-elasticsearch/${DEBEZIUM_VERSION}/debezium-connector-elasticsearch-${DEBEZIUM_VERSION}-plugin.tar.gz.sha1" \
       -o /tmp/es-plugin.tar.gz.sha1 \
    && echo "$(cat /tmp/es-plugin.tar.gz.sha1)  /tmp/es-plugin.tar.gz" | sha1sum -c - \
    && tar -xzf /tmp/es-plugin.tar.gz -C /opt/kafka/plugins/debezium-elasticsearch \
    && rm -f /tmp/mongo-plugin.tar.gz* /tmp/es-plugin.tar.gz* \
    && chown -R 1001:0 /opt/kafka/plugins

USER 1001
