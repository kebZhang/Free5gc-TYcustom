#!/bin/bash
set -euo pipefail

# ============================================================
# Apply ~/autoscaler/autoscaler.yaml and gomaxprocs_table.json.
#
# Usage (ON the k8s node):  ~/autoscaler/apply_config.sh
#
# mode: observe / act -> only the controller restarts (a few seconds). No NF
#   restarts, and connections and GOMAXPROCS that were already tuned stay;
#   ~/reset_autoscaler.sh sets them back. A mistake in the file is reported here
#   and the running controller is left as it is.
# mode: off -> sets everything the autoscaler changed back to "initial", then
#   stops the controller. Run it without load.
# ============================================================
NAMESPACE="${NAMESPACE:-free5gc}"
cd "$(dirname "${BASH_SOURCE[0]}")"
kc() { kubectl -n "$NAMESPACE" "$@"; }

# True if any NF process ever got a command from the controller. One that never
# did (observe mode) still runs with its own start values: leave it alone.
was_changed() {
  local ip m
  for ip in $(kc get pods --no-headers -o custom-columns=N:.metadata.name,IP:.status.podIP |
    awk '$1 ~ /^free5gc-(amf|ausf|udm|udr|pcf|nrf|nssf|smf|chf)-/ && $2 != "<none>" {print $2}'); do
    m="$(kc exec deploy/autoscaler -- wget -q -T 2 -O- "http://${ip}:7070/agent/v1/metrics" 2>/dev/null || true)"
    if [[ "$m" == *'"last_decision":{"id":'* && "$m" != *'"last_decision":{"id":0}'* ]]; then return 0; fi
  done
  return 1
}

MODE="$(sed -nE 's/^mode: *"?([a-z]+).*/\1/p' autoscaler.yaml)"
if [ "$MODE" = off ]; then
  RESET=ok
  if [ "$(kc get deploy autoscaler -o jsonpath='{.spec.replicas}' --ignore-not-found)" = 1 ]; then
    if was_changed; then
      "$HOME/reset_autoscaler.sh" || RESET=failed
    fi
    kc scale deploy/autoscaler --replicas=0
    kc wait --for=delete pod -l app=autoscaler --timeout=60s
  fi
  echo "Autoscaler is OFF: nothing is measured, decided or logged."
  if [ "$RESET" = failed ]; then
    echo "WARNING: not everything is back at its initial value (see above). Restart the NFs before you measure."
    exit 1
  fi
  exit 0
fi

# [HPA 1218] The free5gc chart gives every NF an HPA with min = max = 1 (no values switch to turn it
# off) and helm recreates them on every upgrade: they scale an instance the autoscaler adds straight
# back to 1 and kill the new pod. Remove them whenever the autoscaler is switched on.
kc delete hpa --all --ignore-not-found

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
echo "Autoscaler is ON, mode: ${MODE}"
echo "Decisions: ${LOG_DIR}/autoscaler_decisions.txt   samples: ${LOG_DIR}/autoscaler_samples.txt"
