#!/usr/bin/env bash
# Safe cleanup for Debezium CDC Platform deployment
set -euo pipefail

OVERLAY="${1:-kind-local}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="cdc-platform"
OPS_NAMESPACE="cdc-operators"

echo "==> Removing Kustomize overlay '${OVERLAY}'..."
kubectl delete -k "${ROOT_DIR}/overlays/${OVERLAY}" --ignore-not-found=true

echo "==> Uninstalling Helm releases..."
helm uninstall debezium-platform -n "${NAMESPACE}" || true
helm uninstall strimzi-operator -n "${OPS_NAMESPACE}" || true

echo "==> Removing namespaces (delete PVCs manually if retaining data is not desired)..."
kubectl delete namespace "${NAMESPACE}" "${OPS_NAMESPACE}" --ignore-not-found=true
echo "==> Done. Local generated secrets remain in ${ROOT_DIR}/.secrets/ (remove manually if desired)."
