#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
NAMESPACE="rule-based-orchestrator"
IMAGE="${IMAGE:-ghcr.io/jonrecarte/rule-based-multicluster-orchestrator:latest}"

kubectl apply -f "${SCRIPT_DIR}/00-namespace.yaml"

if ! kubectl -n "${NAMESPACE}" get secret orchestrator-kubeconfigs >/dev/null 2>&1; then
  echo "Missing Secret ${NAMESPACE}/orchestrator-kubeconfigs." >&2
  echo "Create it as described in docs/deployment.md before deploying." >&2
  exit 1
fi

kubectl -n "${NAMESPACE}" create configmap orchestrator-config \
  --from-file=config.yaml="${PROJECT_DIR}/config.k8s.yaml" \
  --from-file=rules.yaml="${PROJECT_DIR}/rules.yaml" \
  --from-file=metrics.yaml="${PROJECT_DIR}/metrics.yaml" \
  --from-file=actions.yaml="${PROJECT_DIR}/actions.yaml" \
  --from-file=cost_config.yaml="${PROJECT_DIR}/cost_config.yaml" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl apply -f "${SCRIPT_DIR}/10-runtime.yaml"
kubectl -n "${NAMESPACE}" set image \
  deployment/rule-based-multicluster-orchestrator \
  orchestrator="${IMAGE}"
kubectl -n "${NAMESPACE}" rollout restart deployment/rule-based-multicluster-orchestrator
kubectl -n "${NAMESPACE}" rollout status deployment/rule-based-multicluster-orchestrator --timeout=180s
