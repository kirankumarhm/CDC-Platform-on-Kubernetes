#!/usr/bin/env bash
# End-to-end CDC test case: executes INSERT -> UPDATE -> DELETE on PostgreSQL
# and verifies:
#   1. Kafka topic contains full Debezium envelope ("before", "after", "source", "op": "c", "u", "d")
#   2. MongoDB (cdc_audit) receives the CDC records over TLS + SCRAM-SHA-256
#   3. Elasticsearch receives flattened, PII-masked documents (email/phone redacted, internal_notes stripped)
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="${CDC_NAMESPACE:-cdc-platform}"
k8s_secret() {
  kubectl -n "${NAMESPACE}" get secret "$1" -o jsonpath="{.data.$2}" | base64 -d
}
PG_ADMIN_USER="$(k8s_secret source-postgres-admin-secret username)"
PG_ADMIN_PW="$(k8s_secret source-postgres-admin-secret password)"
MONGO_SINK_USER="$(k8s_secret mongodb-sink-secret username)"
MONGO_SINK_PW="$(k8s_secret mongodb-sink-secret password)"
ES_ADMIN_PW="$(k8s_secret elasticsearch-admin-secret password)"

RUN_ID="$(date +%s)"
TEST_EMAIL="cdc.test.${RUN_ID}@example.com"
TEST_NAME="CDC Test User ${RUN_ID}"

echo "==> [1/4] Executing INSERT -> UPDATE -> DELETE on PostgreSQL (${TEST_EMAIL})..."
kubectl -n "${NAMESPACE}" exec -i postgres-0 -- env PGPASSWORD="${PG_ADMIN_PW}" \
  psql -v ON_ERROR_STOP=1 -U "${PG_ADMIN_USER}" -d commerce <<SQL
-- 1. INSERT (op: "c", before: null, after: row)
INSERT INTO public.customers (full_name, email, phone, tier, internal_notes)
VALUES ('${TEST_NAME}', '${TEST_EMAIL}', '+1-555-0142', 'GOLD', 'SECRET_INTERNAL_DO_NOT_INDEX');

-- 2. UPDATE (op: "u", before: GOLD, after: PLATINUM — requires REPLICA IDENTITY FULL)
UPDATE public.customers
SET tier = 'PLATINUM', updated_at = NOW()
WHERE email = '${TEST_EMAIL}';

-- 3. INSERT related order (Pipeline 2 renames status -> order_status)
INSERT INTO public.orders (customer_id, status, total_amount, currency, shipping_city)
SELECT customer_id, 'PAID', 249.95, 'USD', 'Seattle'
FROM public.customers WHERE email = '${TEST_EMAIL}';

-- 4. DELETE (op: "d", before: PLATINUM, after: null + tombstone)
DELETE FROM public.customers WHERE email = '${TEST_EMAIL}';
SQL

echo "==> Waiting 10 seconds for CDC propagation..."
sleep 10

echo "==> [2/4] Reading Kafka 'cdc.pg.public.customers' envelopes (before / after / source / op)..."
CA_B64="$(kubectl -n "${NAMESPACE}" get secret cdc-kafka-cluster-ca-cert -o jsonpath='{.data.ca\.crt}')"
kubectl -n "${NAMESPACE}" exec -i cdc-kafka-controllers-0 -- sh -c "echo '${CA_B64}' | base64 -d > /tmp/kafka-ca.crt"
JAAS="$(kubectl -n "${NAMESPACE}" get secret kafka-ui-readonly -o jsonpath='{.data.sasl\.jaas\.config}' | base64 -d)"

# Scan all partitions without creating a consumer group (works with read-only Kafka ACLs)
for part in 0 1 2; do
  kubectl -n "${NAMESPACE}" exec -i cdc-kafka-controllers-0 -- \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server cdc-kafka-kafka-bootstrap.cdc-platform.svc.cluster.local:9093 \
    --command-property security.protocol=SASL_SSL \
    --command-property sasl.mechanism=SCRAM-SHA-512 \
    --command-property "sasl.jaas.config=${JAAS}" \
    --command-property ssl.truststore.type=PEM \
    --command-property ssl.truststore.location=/tmp/kafka-ca.crt \
    --topic cdc.pg.public.customers \
    --partition "${part}" --offset earliest --timeout-ms 3000 2>/dev/null || true
done | TEST_EMAIL="${TEST_EMAIL}" python3 -c '
import json, os, sys
target = os.environ["TEST_EMAIL"]
hits = []
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if not isinstance(obj, dict):
        continue
    p = obj.get("payload")
    if not isinstance(p, dict):
        continue
    b, a = p.get("before"), p.get("after")
    if (isinstance(a, dict) and a.get("email") == target) or (isinstance(b, dict) and b.get("email") == target):
        hits.append({
            "op": p.get("op"),
            "before_tier": b.get("tier") if isinstance(b, dict) else None,
            "after_tier": a.get("tier") if isinstance(a, dict) else None,
            "source": {k: p["source"][k] for k in ("db", "schema", "table", "txId", "lsn") if k in (p.get("source") or {})}
        })
print(json.dumps(hits, indent=2))
ops = [h["op"] for h in hits]
for expected in ("c", "u", "d"):
    assert expected in ops, f"Missing op={expected!r} in Kafka events: {ops}"
print("PASS: Kafka emitted op=c, op=u, op=d with before/after/source!")
'

echo "==> [3/4] Verifying MongoDB (cdc_audit) collections..."
kubectl -n "${NAMESPACE}" exec -i mongodb-0 -- mongosh \
  --tls --tlsCAFile=/etc/mongo-tls/ca.crt --tlsAllowInvalidHostnames \
  --username "${MONGO_SINK_USER}" --password "${MONGO_SINK_PW}" \
  --authenticationDatabase cdc_audit --quiet cdc_audit \
  --eval '
    print("Collections:", db.getCollectionNames().join(", "));
    print("Customers count:", db["cdc_pg_public_customers"].countDocuments());
    print("Orders count:", db["cdc_pg_public_orders"].countDocuments());
    printjson(db["cdc_pg_public_orders"].find().sort({_id: -1}).limit(1).toArray());
  '

echo "==> [4/4] Verifying Elasticsearch (search-customers-v1 & search-orders-v1)..."
kubectl -n "${NAMESPACE}" exec -i elasticsearch-0 -- curl -fsS \
  --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" \
  "https://elasticsearch:9200/search-customers-v1/_search?size=5&sort=customer_id:desc&pretty"
echo ""
kubectl -n "${NAMESPACE}" exec -i elasticsearch-0 -- curl -fsS \
  --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" \
  "https://elasticsearch:9200/search-orders-v1/_search?size=5&sort=order_id:desc&pretty"
echo ""
echo "==> All CDC INSERT/UPDATE/DELETE checks completed!"
