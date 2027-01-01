#!/usr/bin/env bash
# Generates local random credentials, replica-set keyfile, internal CA, and TLS certs
# into .secrets/ (chmod 600, git-ignored) and applies them as Kubernetes Secrets.
# NEVER commits plaintext secrets to Git.
set -euo pipefail

NAMESPACE="${CDC_NAMESPACE:-cdc-platform}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SECRETS_DIR="${ROOT_DIR}/.secrets"

mkdir -p "${SECRETS_DIR}/certs"
chmod 700 "${SECRETS_DIR}"

# Idempotency guard: check live Kubernetes Secret (no plaintext credentials.env file kept on disk)
if [[ "${1:-}" != "--rotate" ]] && kubectl -n "${NAMESPACE}" get secret platform-db-secret >/dev/null 2>&1; then
  echo "==> Existing Kubernetes Secrets detected in '${NAMESPACE}'; skipping regeneration (pass --rotate to force)."
  exit 0
fi

rand_pw() {
  openssl rand -base64 24 | tr -d '/+=' | cut -c1-24
}

echo "==> Generating internal Root CA and service TLS certificates..."
if [[ ! -f "${SECRETS_DIR}/certs/ca.key" ]]; then
  openssl req -x509 -newkey rsa:4096 -sha256 -days 365 -nodes \
    -keyout "${SECRETS_DIR}/certs/ca.key" \
    -out "${SECRETS_DIR}/certs/ca.crt" \
    -subj "/CN=cdc-internal-ca" 2>/dev/null
fi

gen_cert() {
  local name="$1"
  local san="$2"
  openssl req -newkey rsa:2048 -nodes \
    -keyout "${SECRETS_DIR}/certs/${name}.key" \
    -out "${SECRETS_DIR}/certs/${name}.csr" \
    -subj "/CN=${name}" 2>/dev/null
  cat > "${SECRETS_DIR}/certs/${name}.ext" <<EOF
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth,clientAuth
subjectAltName=${san}
EOF
  openssl x509 -req -in "${SECRETS_DIR}/certs/${name}.csr" \
    -CA "${SECRETS_DIR}/certs/ca.crt" -CAkey "${SECRETS_DIR}/certs/ca.key" -CAcreateserial \
    -out "${SECRETS_DIR}/certs/${name}.crt" -days 365 -sha256 \
    -extfile "${SECRETS_DIR}/certs/${name}.ext" 2>/dev/null
  rm -f "${SECRETS_DIR}/certs/${name}.csr" "${SECRETS_DIR}/certs/${name}.ext"
}

gen_cert "gateway" "DNS:platform.debezium.local,DNS:kafka-ui.local,DNS:localhost,IP:127.0.0.1"
gen_cert "platform-postgres" "DNS:platform-postgres,DNS:platform-postgres.${NAMESPACE}.svc.cluster.local"
gen_cert "source-postgres" "DNS:postgres,DNS:postgres.${NAMESPACE}.svc.cluster.local,DNS:localhost,IP:127.0.0.1"
gen_cert "mongodb" "DNS:mongodb,DNS:*.mongodb-headless.${NAMESPACE}.svc.cluster.local,DNS:mongodb.${NAMESPACE}.svc.cluster.local,DNS:localhost,IP:127.0.0.1"
gen_cert "elasticsearch" "DNS:elasticsearch,DNS:*.elasticsearch-headless.${NAMESPACE}.svc.cluster.local,DNS:elasticsearch.${NAMESPACE}.svc.cluster.local,DNS:localhost,IP:127.0.0.1"

cat "${SECRETS_DIR}/certs/mongodb.crt" "${SECRETS_DIR}/certs/mongodb.key" > "${SECRETS_DIR}/certs/mongodb.pem"
chmod 600 "${SECRETS_DIR}/certs/"*.key "${SECRETS_DIR}/certs/mongodb.pem"

echo "==> Generating JVM PKCS12 truststore for Kafka Connect HTTPS sinks..."
TRUST_PW="$(rand_pw)"
rm -f "${SECRETS_DIR}/certs/truststore.p12"
keytool -importcert -noprompt -alias cdc-internal-ca \
  -file "${SECRETS_DIR}/certs/ca.crt" \
  -keystore "${SECRETS_DIR}/certs/truststore.p12" \
  -storetype PKCS12 \
  -storepass "${TRUST_PW}" >/dev/null

echo "==> Generating credentials..."
PG_ADMIN_PW="$(rand_pw)"
PG_CDC_PW="$(rand_pw)"
PLATFORM_DB_PW="$(rand_pw)"
MONGO_ADMIN_PW="$(rand_pw)"
MONGO_SINK_PW="$(rand_pw)"
ES_ADMIN_PW="$(rand_pw)"
ES_SINK_PW="$(rand_pw)"
KAFKA_UI_PW="$(rand_pw)"
MONGO_KEYFILE="$(mktemp)"
trap 'rm -f "${MONGO_KEYFILE}"' EXIT
openssl rand -base64 756 > "${MONGO_KEYFILE}"
chmod 600 "${MONGO_KEYFILE}"

echo "==> Applying Kubernetes Secrets into namespace '${NAMESPACE}'..."
kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

kubectl -n "${NAMESPACE}" create secret tls cdc-gateway-tls \
  --cert="${SECRETS_DIR}/certs/gateway.crt" --key="${SECRETS_DIR}/certs/gateway.key" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret tls platform-postgres-tls \
  --cert="${SECRETS_DIR}/certs/platform-postgres.crt" --key="${SECRETS_DIR}/certs/platform-postgres.key" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret tls source-postgres-tls \
  --cert="${SECRETS_DIR}/certs/source-postgres.crt" --key="${SECRETS_DIR}/certs/source-postgres.key" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic mongodb-tls \
  --from-file=mongodb.pem="${SECRETS_DIR}/certs/mongodb.pem" \
  --from-file=tls-combined.pem="${SECRETS_DIR}/certs/mongodb.pem" \
  --from-file=ca.crt="${SECRETS_DIR}/certs/ca.crt" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic elasticsearch-tls \
  --from-file=tls.crt="${SECRETS_DIR}/certs/elasticsearch.crt" \
  --from-file=tls.key="${SECRETS_DIR}/certs/elasticsearch.key" \
  --from-file=ca.crt="${SECRETS_DIR}/certs/ca.crt" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic cdc-jvm-truststore \
  --from-file=truststore.p12="${SECRETS_DIR}/certs/truststore.p12" \
  --from-literal=password="${TRUST_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic platform-db-secret \
  --from-literal=username=debezium_platform --from-literal=password="${PLATFORM_DB_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic source-postgres-admin-secret \
  --from-literal=username=pgadmin --from-literal=password="${PG_ADMIN_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic source-postgres-cdc-secret \
  --from-literal=username=debezium_cdc --from-literal=password="${PG_CDC_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic mongodb-admin-secret \
  --from-literal=username=mongoadmin --from-literal=password="${MONGO_ADMIN_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic mongodb-keyfile-secret \
  --from-file=keyfile="${MONGO_KEYFILE}" \
  --dry-run=client -o yaml | kubectl apply -f -

MONGO_URI="mongodb://debezium_mongo_sink:${MONGO_SINK_PW}@mongodb.${NAMESPACE}.svc.cluster.local:27017/cdc_audit?replicaSet=rs0&authSource=cdc_audit&tls=true"
kubectl -n "${NAMESPACE}" create secret generic mongodb-sink-secret \
  --from-literal=username=debezium_mongo_sink \
  --from-literal=password="${MONGO_SINK_PW}" \
  --from-literal=connection-uri="${MONGO_URI}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic elasticsearch-admin-secret \
  --from-literal=username=elastic --from-literal=password="${ES_ADMIN_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic elasticsearch-sink-secret \
  --from-literal=username=debezium_es_sink --from-literal=password="${ES_SINK_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n "${NAMESPACE}" create secret generic kafka-ui-auth \
  --from-literal=username=cdc-viewer --from-literal=password="${KAFKA_UI_PW}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> Secrets generated and stored directly in Kubernetes Secrets in namespace '${NAMESPACE}' (no credentials.env written)."
