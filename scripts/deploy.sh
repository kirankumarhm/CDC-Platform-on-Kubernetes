#!/usr/bin/env bash
# Ordered, idempotent deployment for Debezium Platform 3.8 + Strimzi Kafka + MongoDB + Elasticsearch
# Usage: ./scripts/deploy.sh [kind-local|production] [kind-cluster-name]
#   arg 1 (OVERLAY): Kustomize overlay directory under overlays/ (default: kind-local)
#   arg 2 (KIND_CLUSTER): Kind cluster name for 'kind load docker-image' (default: local-k8s)
#   env KIND_CLUSTER_NAME: Alternative way to override the Kind cluster name
set -euo pipefail

OVERLAY="${1:-kind-local}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="cdc-platform"
OPS_NAMESPACE="cdc-operators"
KIND_CLUSTER="${2:-${KIND_CLUSTER_NAME:-local-k8s}}"

echo "==> Using Kustomize overlay: '${OVERLAY}' (Kind cluster: '${KIND_CLUSTER}', kubectl context: '$(kubectl config current-context 2>/dev/null || echo unknown)')"

echo "==> [1/7] Applying namespaces..."
kubectl apply -k "${ROOT_DIR}/base/namespace" || kubectl apply -k "${ROOT_DIR}/base/namespace"

echo "==> [2/7] Generating/applying TLS certs and Secrets (kind-local only)..."
if [[ "${OVERLAY}" == "kind-local" ]]; then
  "${ROOT_DIR}/scripts/generate-secrets.sh"
fi

echo "==> [3/7] Installing Strimzi Kafka Operator via Helm..."
helm repo add strimzi https://strimzi.io/charts/ >/dev/null 2>&1 || true
helm repo update strimzi >/dev/null 2>&1 || true
helm upgrade --install strimzi-operator strimzi/strimzi-kafka-operator \
  --namespace "${OPS_NAMESPACE}" \
  --set watchNamespaces="{${NAMESPACE}}" \
  --wait

if [[ "${OVERLAY}" == "kind-local" ]]; then
  echo "==> [4/7] Pre-loading images into Kind cluster '${KIND_CLUSTER}'..."
  # Upstream platform-conductor:3.8.0 & platform-stage:3.8.0 currently publish linux/amd64 manifests only;
  # pre-pulling via --platform linux/amd64 enables emulation on Apple Silicon (arm64) Kind nodes.
  for img in quay.io/debezium/platform-conductor:3.8.0 quay.io/debezium/platform-stage:3.8.0; do
    docker pull --platform linux/amd64 "${img}"
    kind load docker-image "${img}" --name "${KIND_CLUSTER}"
  done
  docker build -t local/cdc-kafka-connect:3.8.0 "${ROOT_DIR}/base/kafka-connect"
  kind load docker-image local/cdc-kafka-connect:3.8.0 --name "${KIND_CLUSTER}"
fi

echo "==> [5/7] Deploying platform-postgres & Kustomize overlay '${OVERLAY}'..."
kubectl apply -k "${ROOT_DIR}/base/platform"
kubectl -n "${NAMESPACE}" rollout status statefulset/platform-postgres --timeout=180s

# Clean up any prior stuck pending-install release cleanly
if helm status debezium-platform -n "${NAMESPACE}" 2>/dev/null | grep -q "STATUS: pending-install"; then
  echo "==> Cleaning up prior stuck 'pending-install' release..."
  helm uninstall debezium-platform -n "${NAMESPACE}" --ignore-not-found || true
fi

echo "==> [6/7] Installing Debezium Platform 3.8 Helm chart & applying full overlay..."
helm upgrade --install debezium-platform oci://quay.io/debezium-charts/debezium-platform \
  --version 3.8.0 \
  --namespace "${NAMESPACE}" \
  -f "${ROOT_DIR}/base/platform/values.yaml" \
  --wait --timeout 5m

# Harden upstream Helm Deployments to comply with namespace PSS 'restricted'
# (stage image uses non-numeric USER 'node' -> explicit runAsUser: 1000)
kubectl -n "${NAMESPACE}" patch deployment debezium-operator --type=strategic -p '{"spec":{"template":{"spec":{"securityContext":{"runAsNonRoot":true,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"debezium-operator","securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}},"startupProbe":{"failureThreshold":18,"periodSeconds":10},"livenessProbe":{"failureThreshold":6,"periodSeconds":15}}]}}}}'
kubectl -n "${NAMESPACE}" patch deployment conductor --type=strategic -p '{"spec":{"template":{"spec":{"securityContext":{"runAsNonRoot":true,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"conductor","securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}}}'
kubectl -n "${NAMESPACE}" patch deployment stage --type=strategic -p '{"spec":{"template":{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":1000,"seccompProfile":{"type":"RuntimeDefault"}},"containers":[{"name":"stage","securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}}}'

kubectl apply -k "${ROOT_DIR}/overlays/${OVERLAY}"

# Ensure OIDC (Keycloak + oauth2-proxy) is deployed alongside Gateway API route 'debezium-platform-route'
if [[ "${OVERLAY}" == "kind-local" ]]; then
  "${ROOT_DIR}/scripts/setup-oidc-secrets.sh"
fi
kubectl apply -k "${ROOT_DIR}/base/oidc"
kubectl -n "${NAMESPACE}" rollout status deployment/keycloak --timeout=180s
kubectl -n "${NAMESPACE}" rollout status deployment/oauth2-proxy --timeout=120s

echo "==> [7/7] Waiting for core data services & bootstrapping sinks..."
kubectl -n "${NAMESPACE}" rollout status statefulset/postgres --timeout=180s
kubectl -n "${NAMESPACE}" rollout status statefulset/mongodb --timeout=180s
kubectl -n "${NAMESPACE}" rollout status statefulset/elasticsearch --timeout=240s
kubectl -n "${NAMESPACE}" wait kafka/cdc-kafka --for=condition=Ready --timeout=300s
kubectl -n "${NAMESPACE}" wait kafkaconnect/cdc-connect --for=condition=Ready --timeout=300s

echo "==> Bootstrapping MongoDB Replica Set + Sink User & Elasticsearch Index Templates + Sink Role..."
k8s_secret() {
  kubectl -n "${NAMESPACE}" get secret "$1" -o jsonpath="{.data.$2}" | base64 -d
}
MONGO_ADMIN_USER="$(k8s_secret mongodb-admin-secret username)"
MONGO_ADMIN_PW="$(k8s_secret mongodb-admin-secret password)"
MONGO_SINK_USER="$(k8s_secret mongodb-sink-secret username)"
MONGO_SINK_PW="$(k8s_secret mongodb-sink-secret password)"
ES_ADMIN_PW="$(k8s_secret elasticsearch-admin-secret password)"
ES_SINK_USER="$(k8s_secret elasticsearch-sink-secret username)"
ES_SINK_PW="$(k8s_secret elasticsearch-sink-secret password)"

# Initialize MongoDB rs0, wait for PRIMARY, and create least-privilege sink user
kubectl -n "${NAMESPACE}" exec -i mongodb-0 -- mongosh \
  --tls --tlsCAFile=/etc/mongo-tls/ca.crt --tlsAllowInvalidHostnames \
  --username "${MONGO_ADMIN_USER}" --password "${MONGO_ADMIN_PW}" \
  --authenticationDatabase admin --quiet <<EOF
try { rs.status(); } catch (e) { rs.initiate({_id:"rs0", members:[{_id:0, host:"mongodb-0.mongodb-headless.${NAMESPACE}.svc.cluster.local:27017"}]}); }
for (let i = 0; i < 30 && !db.hello().isWritablePrimary; i++) { sleep(1000); }
const dbAudit = db.getSiblingDB("cdc_audit");
if (!dbAudit.getUser("${MONGO_SINK_USER}")) {
  dbAudit.createUser({ user: "${MONGO_SINK_USER}", pwd: "${MONGO_SINK_PW}", roles: [{ role: "readWrite", db: "cdc_audit" }] });
}
print("MongoDB bootstrap OK");
EOF

# Register Elasticsearch strict index templates and least-privilege role/user (strict TLS SAN verification)
kubectl -n "${NAMESPACE}" exec -i elasticsearch-0 -- sh -eu <<EOF
curl -fsS --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_index_template/search-customers" \
  -H "Content-Type: application/json" --data-binary @- <<'JSON'
$(cat "${ROOT_DIR}/base/elasticsearch/index-template-customers.json")
JSON

curl -fsS --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_index_template/search-orders" \
  -H "Content-Type: application/json" --data-binary @- <<'JSON'
$(cat "${ROOT_DIR}/base/elasticsearch/index-template-orders.json")
JSON

curl -fsS --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_security/role/debezium_es_sink_role" \
  -H "Content-Type: application/json" -d '{
    "cluster": ["monitor"],
    "indices": [{"names": ["search-*"], "privileges": ["create_index","write","delete","view_index_metadata"]}]
  }'

curl -fsS --cacert /usr/share/elasticsearch/config/certs/ca.crt --resolve elasticsearch:9200:127.0.0.1 \
  -u "elastic:${ES_ADMIN_PW}" -X PUT "https://elasticsearch:9200/_security/user/${ES_SINK_USER}" \
  -H "Content-Type: application/json" -d '{
    "password": "${ES_SINK_PW}",
    "roles": ["debezium_es_sink_role"]
  }'
EOF

# Restart sink connector tasks in case Connect probed MongoDB/ES before bootstrap completed
for conn in mongodb-sink-audit-envelope elasticsearch-sink-customers elasticsearch-sink-orders; do
  kubectl -n "${NAMESPACE}" annotate kafkaconnector "${conn}" strimzi.io/restart-task="0" --overwrite >/dev/null || true
done

# Register live Vault, Source, Destination, and Pipeline in Conductor's DB so Stage UI shows them
"${ROOT_DIR}/scripts/register-conductor-ui.sh"

echo ""
echo "Deployment complete!"
echo "Add to /etc/hosts (local Kind):  127.0.0.1 platform.debezium.local kafka-ui.local"
echo "  Debezium Platform UI : https://platform.debezium.local"
echo "  Kafka UI             : https://kafka-ui.local  (read secret: kubectl -n ${NAMESPACE} get secret kafka-ui-auth -o jsonpath='{.data.password}' | base64 -d)"
