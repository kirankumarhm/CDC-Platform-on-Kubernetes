#!/usr/bin/env bash
# Generates random OIDC credentials for Dex + oauth2-proxy and stores them directly in Kubernetes Secrets.
# Zero plaintext credentials or hashes are written to disk or committed to git.
#
# To retrieve the generated Stage UI login credentials later:
#   kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.email}' | base64 -d; echo
#   kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.password}' | base64 -d; echo
set -euo pipefail

NAMESPACE="${NAMESPACE:-cdc-platform}"
ADMIN_EMAIL="${OIDC_ADMIN_EMAIL:-admin@debezium.local}"
ADMIN_USERNAME="${OIDC_ADMIN_USERNAME:-admin}"
ISSUER_URL="${OIDC_ISSUER_URL:-https://platform.debezium.local/dex}"
REDIRECT_URI="${OIDC_REDIRECT_URI:-https://platform.debezium.local/oauth2/callback}"

if kubectl -n "${NAMESPACE}" get secret oidc-client-secret >/dev/null 2>&1 \
   && kubectl -n "${NAMESPACE}" get secret dex-config >/dev/null 2>&1 \
   && kubectl -n "${NAMESPACE}" get secret oidc-admin-credentials >/dev/null 2>&1; then
  echo "==> OIDC Secrets already exist in namespace '${NAMESPACE}' (idempotent skip)."
  exit 0
fi

ADMIN_PASSWORD="$(openssl rand -base64 24 | tr -d '=/+' | cut -c1-24)"
CLIENT_SECRET="$(openssl rand -base64 32 | tr -d '=/+' | cut -c1-32)"
# oauth2-proxy requires exactly 16, 24, or 32 bytes for cookie secret
COOKIE_SECRET="$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=' | cut -c1-32)"
USER_ID="$(openssl rand -hex 12)"

# Generate bcrypt hash compatible with Dex ($2a$)
ADMIN_HASH="$(htpasswd -nbBC 10 "" "${ADMIN_PASSWORD}" | tr -d ':\n' | sed 's/^\$2y/\$2a/')"

DEX_CFG="$(cat <<EOF
issuer: ${ISSUER_URL}
storage:
  type: memory
web:
  http: 0.0.0.0:5556
telemetry:
  http: 0.0.0.0:5558
oauth2:
  skipApprovalScreen: true
enablePasswordDB: true
staticPasswords:
  - email: "${ADMIN_EMAIL}"
    hash: "${ADMIN_HASH}"
    username: "${ADMIN_USERNAME}"
    userID: "${USER_ID}"
staticClients:
  - id: oauth2-proxy
    name: Debezium Platform UI
    secretEnv: OAUTH2_PROXY_CLIENT_SECRET
    redirectURIs:
      - "${REDIRECT_URI}"
EOF
)"

kubectl -n "${NAMESPACE}" create secret generic oidc-admin-credentials \
  --from-literal=email="${ADMIN_EMAIL}" \
  --from-literal=password="${ADMIN_PASSWORD}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

kubectl -n "${NAMESPACE}" create secret generic oidc-client-secret \
  --from-literal=client-id="oauth2-proxy" \
  --from-literal=client-secret="${CLIENT_SECRET}" \
  --from-literal=cookie-secret="${COOKIE_SECRET}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

printf '%s' "${DEX_CFG}" | kubectl -n "${NAMESPACE}" create secret generic dex-config \
  --from-file=config.yaml=/dev/stdin \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

echo "==> OIDC Secrets created in namespace '${NAMESPACE}' (oidc-admin-credentials, oidc-client-secret, dex-config)."
echo "    Retrieve login: kubectl -n ${NAMESPACE} get secret oidc-admin-credentials -o jsonpath='{.data.email}' | base64 -d; echo"
echo "    Retrieve pass : kubectl -n ${NAMESPACE} get secret oidc-admin-credentials -o jsonpath='{.data.password}' | base64 -d; echo"
