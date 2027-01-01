#!/usr/bin/env bash
# Safe, deadlock-free cleanup for Debezium CDC Platform + local hardening add-ons.
# Removes:
#   - Kustomize overlay ('cdc-platform', 'cdc-operators', Strimzi Kafka/Connect/Topics/Users)
#   - Helm releases: debezium-platform, strimzi-operator, cert-manager, external-secrets, vault
#   - Cluster-scoped CRs: ClusterIssuers, ClusterSecretStore
#   - Clears orphaned Strimzi finalizers if topic-operator dies alongside Kafka
set -euo pipefail

OVERLAY="${1:-kind-local}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="cdc-platform"
OPS_NAMESPACE="cdc-operators"

echo "==> Removing Kustomize overlay '${OVERLAY}' (non-blocking)..."
kubectl delete -k "${ROOT_DIR}/overlays/${OVERLAY}" --ignore-not-found=true --wait=false

echo "==> Uninstalling core Helm releases..."
helm uninstall debezium-platform -n "${NAMESPACE}" --ignore-not-found 2>/dev/null || true
helm uninstall strimzi-operator -n "${OPS_NAMESPACE}" --ignore-not-found 2>/dev/null || true

# If Strimzi topic-operator died alongside Kafka, 12 KafkaTopics stay stuck with strimzi.io/topic-operator finalizers
if kubectl get ns "${NAMESPACE}" >/dev/null 2>&1; then
  echo "==> Checking for orphaned Strimzi finalizers in '${NAMESPACE}'..."
  for kind in kafkatopic kafkauser kafkaconnector kafkaconnect kafka debeziumserver; do
    for obj in $(kubectl -n "${NAMESPACE}" get "${kind}" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true); do
      kubectl -n "${NAMESPACE}" patch "${kind}" "${obj}" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 || true
    done
  done
fi

echo "==> Uninstalling local hardening add-ons (cert-manager, external-secrets, vault)..."
helm uninstall cert-manager -n cert-manager --ignore-not-found 2>/dev/null || true
helm uninstall external-secrets -n external-secrets --ignore-not-found 2>/dev/null || true
helm uninstall vault -n vault --ignore-not-found 2>/dev/null || true
kubectl delete clusterissuer cdc-ca-issuer selfsigned-bootstrap-issuer --ignore-not-found 2>/dev/null || true
kubectl delete clustersecretstore cluster-vault-store --ignore-not-found 2>/dev/null || true

echo "==> Waiting for namespaces to finish deleting..."
kubectl delete namespace "${NAMESPACE}" "${OPS_NAMESPACE}" cert-manager external-secrets vault \
  --ignore-not-found=true --timeout=120s

echo "==> Done. Only the base cluster remains. Local generated secrets stay in ${ROOT_DIR}/.secrets/ (remove manually if desired)."
