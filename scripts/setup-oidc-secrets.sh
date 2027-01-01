#!/usr/bin/env bash
# Generates random Keycloak + oauth2-proxy credentials and realm import JSON directly in Kubernetes Secrets.
# Zero plaintext credentials or hashes are written to disk or committed to Git.
#
# Retrieve Stage UI login (realm 'debezium-cdc'):
#   kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.email}' | base64 -d; echo
#   kubectl -n cdc-platform get secret oidc-admin-credentials -o jsonpath='{.data.password}' | base64 -d; echo
#
# Retrieve Keycloak Admin Console login (https://platform.debezium.local/auth/admin/):
#   kubectl -n cdc-platform get secret keycloak-admin-secret -o jsonpath='{.data.username}' | base64 -d; echo
#   kubectl -n cdc-platform get secret keycloak-admin-secret -o jsonpath='{.data.password}' | base64 -d; echo
set -euo pipefail

NAMESPACE="${NAMESPACE:-cdc-platform}"
ADMIN_EMAIL="${OIDC_ADMIN_EMAIL:-admin@debezium.local}"
ADMIN_USERNAME="${OIDC_ADMIN_USERNAME:-admin}"
KC_ADMIN_USER="${KEYCLOAK_ADMIN_USER:-kcadmin}"
REALM_NAME="${KEYCLOAK_REALM:-debezium-cdc}"
REDIRECT_URI="${OIDC_REDIRECT_URI:-https://platform.debezium.local/oauth2/callback}"

if kubectl -n "${NAMESPACE}" get secret oidc-client-secret >/dev/null 2>&1 \
   && kubectl -n "${NAMESPACE}" get secret keycloak-realm-config >/dev/null 2>&1 \
   && kubectl -n "${NAMESPACE}" get secret keycloak-admin-secret >/dev/null 2>&1 \
   && kubectl -n "${NAMESPACE}" get secret oidc-admin-credentials >/dev/null 2>&1; then
  echo "==> Keycloak & OIDC Secrets already exist in namespace '${NAMESPACE}' (idempotent skip)."
  exit 0
fi

rand_pw() {
  openssl rand -base64 24 | tr -d '=/+' | cut -c1-24
}

USER_PASSWORD="$(rand_pw)"
KC_ADMIN_PASSWORD="$(rand_pw)"
CLIENT_SECRET="$(openssl rand -base64 32 | tr -d '=/+' | cut -c1-32)"
# oauth2-proxy requires exactly 16, 24, or 32 bytes for cookie secret
COOKIE_SECRET="$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=' | cut -c1-32)"

REALM_JSON="$(REALM_NAME="${REALM_NAME}" USER_EMAIL="${ADMIN_EMAIL}" USER_NAME="${ADMIN_USERNAME}" \
  USER_PW="${USER_PASSWORD}" CLIENT_SECRET="${CLIENT_SECRET}" REDIRECT_URI="${REDIRECT_URI}" python3 -c '
import json, os
print(json.dumps({
  "realm": os.environ["REALM_NAME"],
  "enabled": True,
  "sslRequired": "external",
  "registrationAllowed": False,
  "loginWithEmailAllowed": True,
  "roles": {
    "realm": [
      {"name": "cdc-admin", "description": "Full Debezium Platform & pipeline management"},
      {"name": "cdc-viewer", "description": "Read-only Debezium Platform access"}
    ]
  },
  "clients": [
    {
      "clientId": "oauth2-proxy",
      "name": "Debezium Platform UI",
      "enabled": True,
      "protocol": "openid-connect",
      "publicClient": False,
      "secret": os.environ["CLIENT_SECRET"],
      "standardFlowEnabled": True,
      "directAccessGrantsEnabled": False,
      "redirectUris": [os.environ["REDIRECT_URI"]],
      "webOrigins": ["https://platform.debezium.local"],
      "attributes": {
        "pkce.code.challenge.method": "S256"
      },
      "defaultClientScopes": ["web-origins", "acr", "profile", "roles", "email"]
    }
  ],
  "users": [
    {
      "username": os.environ["USER_NAME"],
      "email": os.environ["USER_EMAIL"],
      "emailVerified": True,
      "firstName": "CDC",
      "lastName": "Admin",
      "enabled": True,
      "credentials": [
        {"type": "password", "value": os.environ["USER_PW"], "temporary": False}
      ],
      "realmRoles": ["cdc-admin"]
    }
  ]
}, indent=2))
')"

kubectl -n "${NAMESPACE}" create secret generic oidc-admin-credentials \
  --from-literal=email="${ADMIN_EMAIL}" \
  --from-literal=password="${USER_PASSWORD}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

kubectl -n "${NAMESPACE}" create secret generic keycloak-admin-secret \
  --from-literal=username="${KC_ADMIN_USER}" \
  --from-literal=password="${KC_ADMIN_PASSWORD}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

kubectl -n "${NAMESPACE}" create secret generic oidc-client-secret \
  --from-literal=client-id="oauth2-proxy" \
  --from-literal=client-secret="${CLIENT_SECRET}" \
  --from-literal=cookie-secret="${COOKIE_SECRET}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

printf '%s' "${REALM_JSON}" | kubectl -n "${NAMESPACE}" create secret generic keycloak-realm-config \
  --from-file=debezium-cdc-realm.json=/dev/stdin \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

echo "==> Keycloak & OIDC Secrets created in namespace '${NAMESPACE}'."
echo "    Stage UI login   : kubectl -n ${NAMESPACE} get secret oidc-admin-credentials -o jsonpath='{.data.email}' | base64 -d; echo"
echo "    Stage UI pass    : kubectl -n ${NAMESPACE} get secret oidc-admin-credentials -o jsonpath='{.data.password}' | base64 -d; echo"
echo "    Keycloak Admin   : kubectl -n ${NAMESPACE} get secret keycloak-admin-secret -o jsonpath='{.data.username}' | base64 -d; echo"
echo "    Keycloak Pass    : kubectl -n ${NAMESPACE} get secret keycloak-admin-secret -o jsonpath='{.data.password}' | base64 -d; echo"
