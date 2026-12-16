#!/bin/bash
set -euo pipefail

# ============================================================
# Apply ~/autoscaler/autoscaler.yaml and gomaxprocs_table.json.
#
# Usage (ON the k8s node):  ~/autoscaler/apply_config.sh
#
# Only the controller restarts (a few seconds). No NF restarts, and connections
# and GOMAXPROCS that were already tuned stay; ~/reset_autoscaler.sh sets them
# back. A mistake in the file is reported here and the running controller is left
# as it is.
# ============================================================
NAMESPACE="${NAMESPACE:-free5gc}"
cd "$(dirname "${BASH_SOURCE[0]}")"
kc() { kubectl -n "$NAMESPACE" "$@"; }

if [ ! -s image.txt ]; then
  echo "ERROR: no controller image deployed yet. Run ./deploy_autoscaler.sh <image.tar> first."
  exit 1
fi
IMAGE="$(cat image.txt)"
LOG_DIR="$(sed -nE '/^log:/,$ s/^ +dir: *([^ #]+).*/\1/p' autoscaler.yaml | head -n1)"
if [[ "$LOG_DIR" != /* ]]; then
  echo "ERROR: log.dir in autoscaler.yaml is not an absolute path: '${LOG_DIR}'"
  exit 1
fi

# The controller itself checks the files before anything is changed.
DOCKER=(docker)
docker info >/dev/null 2>&1 || DOCKER=(sudo docker)
if "${DOCKER[@]}" image inspect "$IMAGE" >/dev/null 2>&1; then
  "${DOCKER[@]}" run --rm -v "$PWD:/etc/autoscaler:ro" "$IMAGE" -check
fi

kc create configmap autoscaler-config --from-file=autoscaler.yaml --from-file=gomaxprocs_table.json \
  --dry-run=client -o yaml | kc apply -f -
sed "s|__NAMESPACE__|${NAMESPACE}|g; s|__IMAGE__|${IMAGE}|g; s|__LOG_DIR__|${LOG_DIR}|g" autoscaler-deploy.yaml | kc apply -f -
kc rollout restart deploy/autoscaler
if ! kc rollout status deploy/autoscaler --timeout=60s; then
  kc logs deploy/autoscaler --tail=20 || true
  exit 1
fi
sleep 1
kc logs deploy/autoscaler --tail=5
echo "Decisions: ${LOG_DIR}/autoscaler_decisions.txt   samples: ${LOG_DIR}/autoscaler_samples.txt"
