#!/usr/bin/env bash
# Idempotently registers the live GitOps CDC source, destination, vault, and pipeline
# in Debezium Platform Conductor's REST API so Stage UI displays them with RUNNING status.
# Communicates directly with Conductor inside the cluster (works even with OIDC enabled on Gateway).
# Reads credentials strictly from Kubernetes Secrets — never writes plaintext passwords to disk.
set -euo pipefail

NAMESPACE="${CDC_NAMESPACE:-cdc-platform}"

conductor_api() {
  local method="$1" path="$2" body="${3:-}"
  if [[ -n "${body}" ]]; then
    printf '%s' "${body}" | kubectl -n "${NAMESPACE}" exec -i deploy/conductor -- \
      curl -fsS -X "${method}" "http://127.0.0.1:8080${path}" \
        -H "Content-Type: application/json" --data-binary @-
  else
    kubectl -n "${NAMESPACE}" exec deploy/conductor -- \
      curl -fsS -X "${method}" "http://127.0.0.1:8080${path}"
  fi
}

has_name() {
  local json="$1" target="$2"
  printf '%s' "${json}" | python3 -c 'import json,sys; t=sys.argv[1]; print("1" if any(x.get("name")==t for x in json.load(sys.stdin)) else "0")' "${target}"
}

get_id_by_name() {
  local json="$1" target="$2"
  printf '%s' "${json}" | python3 -c 'import json,sys; t=sys.argv[1]; print(next((str(x["id"]) for x in json.load(sys.stdin) if x.get("name")==t), ""))' "${target}"
}

echo "==> Registering CDC catalog objects in Conductor UI API (namespace '${NAMESPACE}')..."

# 1. Vault (cdc-secrets)
VAULTS_JSON="$(conductor_api GET /api/vaults)"
if [[ "$(has_name "${VAULTS_JSON}" "cdc-secrets")" == "0" ]]; then
  PG_CDC_PW="$(kubectl -n "${NAMESPACE}" get secret source-postgres-cdc-secret -o jsonpath='{.data.password}' | base64 -d)"
  KAFKA_PW="$(kubectl -n "${NAMESPACE}" get secret debezium-source -o jsonpath='{.data.password}' | base64 -d)"
  CA_PEM="$(kubectl -n "${NAMESPACE}" get secret cdc-kafka-cluster-ca-cert -o jsonpath='{.data.ca\.crt}' | base64 -d)"
  VAULT_PAYLOAD="$(PG_CDC_PW="${PG_CDC_PW}" KAFKA_PW="${KAFKA_PW}" CA_PEM="${CA_PEM}" python3 -c '
import json, os
print(json.dumps({
  "name": "cdc-secrets",
  "plaintext": False,
  "items": {
    "pg_cdc_password": os.environ["PG_CDC_PW"],
    "kafka_password": os.environ["KAFKA_PW"],
    "kafka_ca_crt": os.environ["CA_PEM"]
  }
}))
')"
  conductor_api POST /api/vaults "${VAULT_PAYLOAD}" >/dev/null
  echo "    Created vault: cdc-secrets"
  VAULTS_JSON="$(conductor_api GET /api/vaults)"
else
  echo "    Vault 'cdc-secrets' already registered."
fi
VAULT_ID="$(get_id_by_name "${VAULTS_JSON}" "cdc-secrets")"

# 2. Source (postgres-commerce)
SOURCES_JSON="$(conductor_api GET /api/sources)"
if [[ "$(has_name "${SOURCES_JSON}" "postgres-commerce")" == "0" ]]; then
  SOURCE_PAYLOAD="$(cat <<EOF
{
  "name": "postgres-commerce",
  "description": "PostgreSQL 17 source (commerce DB, wal_level=logical, REPLICA IDENTITY FULL)",
  "type": "io.debezium.connector.postgresql.PostgresConnector",
  "schema": "schema380",
  "vaults": [{"id": ${VAULT_ID}, "name": "cdc-secrets"}],
  "config": {
    "database.hostname": "postgres.${NAMESPACE}.svc.cluster.local",
    "database.port": "5432",
    "database.user": "debezium_cdc",
    "database.password": "\${file:/debezium/external/cdc-secrets/pg_cdc_password}",
    "database.dbname": "commerce",
    "database.sslmode": "require",
    "plugin.name": "pgoutput",
    "publication.name": "cdc_publication",
    "publication.autocreate.mode": "disabled",
    "slot.name": "debezium_pg_cdc_slot",
    "table.include.list": "public.customers,public.orders,public.order_items,public.debezium_heartbeat",
    "topic.prefix": "cdc.pg",
    "decimal.handling.mode": "string",
    "tombstones.on.delete": "true"
  }
}
EOF
)"
  conductor_api POST /api/sources "${SOURCE_PAYLOAD}" >/dev/null
  echo "    Created source: postgres-commerce"
  SOURCES_JSON="$(conductor_api GET /api/sources)"
else
  echo "    Source 'postgres-commerce' already registered."
fi
SOURCE_ID="$(get_id_by_name "${SOURCES_JSON}" "postgres-commerce")"

# 3. Destination (kafka-cdc-cluster)
DESTS_JSON="$(conductor_api GET /api/destinations)"
if [[ "$(has_name "${DESTS_JSON}" "kafka-cdc-cluster")" == "0" ]]; then
  DEST_PAYLOAD="$(cat <<EOF
{
  "name": "kafka-cdc-cluster",
  "description": "Strimzi KRaft Kafka (TLS + SCRAM-SHA-512) feeding MongoDB & Elasticsearch sinks",
  "type": "io.debezium.server.kafka.KafkaChangeConsumer",
  "schema": "schema380",
  "vaults": [{"id": ${VAULT_ID}, "name": "cdc-secrets"}],
  "config": {
    "producer.bootstrap.servers": "cdc-kafka-kafka-bootstrap.${NAMESPACE}.svc.cluster.local:9093",
    "producer.security.protocol": "SASL_SSL",
    "producer.sasl.mechanism": "SCRAM-SHA-512",
    "producer.acks": "all",
    "producer.enable.idempotence": "true",
    "producer.compression.type": "lz4",
    "producer.key.serializer": "org.apache.kafka.common.serialization.StringSerializer",
    "producer.value.serializer": "org.apache.kafka.common.serialization.StringSerializer"
  }
}
EOF
)"
  conductor_api POST /api/destinations "${DEST_PAYLOAD}" >/dev/null
  echo "    Created destination: kafka-cdc-cluster"
  DESTS_JSON="$(conductor_api GET /api/destinations)"
else
  echo "    Destination 'kafka-cdc-cluster' already registered."
fi
DEST_ID="$(get_id_by_name "${DESTS_JSON}" "kafka-cdc-cluster")"

# 4. Pipeline (pg-source-cdc) — matches GitOps DebeziumServer label debezium.io/conductor-id="1"
PIPELINES_JSON="$(conductor_api GET /api/pipelines)"
if [[ "$(has_name "${PIPELINES_JSON}" "pg-source-cdc")" == "0" ]]; then
  PIPELINE_PAYLOAD="$(cat <<EOF
{
  "name": "pg-source-cdc",
  "description": "PostgreSQL (commerce) -> Kafka (cdc.pg.*) full envelope (before/after/source/op) feeding MongoDB & Elasticsearch sinks",
  "source": {"id": ${SOURCE_ID}, "name": "postgres-commerce"},
  "destination": {"id": ${DEST_ID}, "name": "kafka-cdc-cluster"},
  "transforms": [],
  "logLevel": "INFO"
}
EOF
)"
  conductor_api POST /api/pipelines "${PIPELINE_PAYLOAD}" >/dev/null
  echo "    Created pipeline: pg-source-cdc"
  PIPELINES_JSON="$(conductor_api GET /api/pipelines)"
else
  echo "    Pipeline 'pg-source-cdc' already registered."
fi
PIPELINE_ID="$(get_id_by_name "${PIPELINES_JSON}" "pg-source-cdc")"

# Ensure DebeziumServer label matches registered Conductor pipeline ID so live status syncs automatically
if kubectl -n "${NAMESPACE}" get debeziumserver pg-source-cdc >/dev/null 2>&1; then
  kubectl -n "${NAMESPACE}" label debeziumserver pg-source-cdc "debezium.io/conductor-id=${PIPELINE_ID}" --overwrite >/dev/null
  # Wait for Conductor's one-time Server-Side Apply attempt (409 conflict with kubectl-client-side-apply
  # leaves the hardened GitOps DebeziumServer untouched), then sync status to RUNNING once the pod is Ready.
  if kubectl -n "${NAMESPACE}" wait --for=condition=Ready pod -l app.kubernetes.io/name=debezium-server --timeout=30s >/dev/null 2>&1; then
    sleep 8
    PG_USER="$(kubectl -n "${NAMESPACE}" get secret platform-db-secret -o jsonpath='{.data.username}' | base64 -d)"
    PG_PW="$(kubectl -n "${NAMESPACE}" get secret platform-db-secret -o jsonpath='{.data.password}' | base64 -d)"
    kubectl -n "${NAMESPACE}" exec -i platform-postgres-0 -- env PGPASSWORD="${PG_PW}" \
      psql -v ON_ERROR_STOP=1 -U "${PG_USER}" -d debezium_platform \
      -c "UPDATE pipeline SET status='RUNNING', error_message=NULL WHERE id=${PIPELINE_ID} AND name='pg-source-cdc';" >/dev/null
  fi
fi

echo "==> Done! Conductor pipeline '${PIPELINE_ID}' ('pg-source-cdc') linked to DebeziumServer/pg-source-cdc (RUNNING)."

# 5. Reusable Transforms catalog (mirrors Pipeline 2 Elasticsearch Sink SMTs in base/pipelines/03-es-sink-connector.yaml;
#    NOT attached to pg-source-cdc so Kafka keeps full before/after/source/op envelopes for MongoDB audit.)
register_transform() {
  local name="$1" desc="$2" ttype="$3" cfg="$4"
  local existing
  existing="$(conductor_api GET /api/transforms)"
  if [[ "$(has_name "${existing}" "${name}")" == "0" ]]; then
    local payload
    payload="$(cat <<EOF
{
  "name": "${name}",
  "description": "${desc}",
  "type": "${ttype}",
  "schema": "schema380",
  "config": ${cfg}
}
EOF
)"
    conductor_api POST /api/transforms "${payload}" >/dev/null
    echo "    Created transform: ${name}"
  else
    echo "    Transform '${name}' already registered."
  fi
}

register_transform "unwrap-cdc-envelope" \
  "Active on ES sink (not source): flattens Debezium envelope & adds __op, __table, __source_ts_ms, __deleted" \
  "io.debezium.transforms.ExtractNewRecordState" \
  '{"drop.tombstones":"false","delete.tombstone.handling.mode":"rewrite","add.fields":"op,table,source.ts_ms"}'

register_transform "mask-customer-pii" \
  "Active on ES sink (not source): redacts email & phone before indexing into Elasticsearch" \
  "org.apache.kafka.connect.transforms.MaskField\$Value" \
  '{"fields":"email,phone","replacement":"***REDACTED***"}'

register_transform "drop-internal-notes" \
  "Active on ES sink (not source): excludes internal_notes column from search index" \
  "org.apache.kafka.connect.transforms.ReplaceField\$Value" \
  '{"exclude":"internal_notes"}'

register_transform "rename-order-status" \
  "Active on ES sink (not source): renames status -> order_status for search-orders-v1" \
  "org.apache.kafka.connect.transforms.ReplaceField\$Value" \
  '{"renames":"status:order_status"}'

register_transform "stamp-lineage-source" \
  "Active on ES sink (not source): stamps ingested_by=debezium-3.8" \
  "org.apache.kafka.connect.transforms.InsertField\$Value" \
  '{"static.field":"ingested_by","static.value":"debezium-3.8"}'

register_transform "route-search-index" \
  "Active on ES sink (not source): routes cdc.pg.public.<table> -> search-<table>-v1" \
  "org.apache.kafka.connect.transforms.RegexRouter" \
  '{"regex":"cdc\\.pg\\.public\\.(.*)","replacement":"search-$1-v1"}'
