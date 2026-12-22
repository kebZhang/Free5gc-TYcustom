#!/bin/bash
# Restart every free5gc NF, on the k8s node. Images, settings and the UEs in
# MongoDB are kept. The logs inside the old pods are lost: collect them first.
# Order: UPF (SMF connects to it when it starts), then NRF (an NF that starts
# before the NRF is up never registers), then the others.
# [LB 1221] Copy of cloudlab/K8s/restart_free5gc.sh for several instances per NF.
# Usage: ./restart_free5gc.sh
set -euo pipefail

NS=free5gc
REST="ausf udm udr nssf pcf smf amf chf"

# [LB reset 1221] With lb.enabled (in the controller's running config) the
# controller gives every new SMF pod an index that it never gives again while it
# runs (4 in all, Free5gc-TYcustom/modify_plan/LB_plan_1219.md 14.3), so every
# restart used one up. It is stopped during the restart; started again, it sees
# only the new SMFs, which get index 0, 1, ... Safe because the UPF restart below drops
# every old PFCP session. Same steps as ~/reset_autoscaler.sh.
lb_enabled() {
  kubectl -n $NS get configmap autoscaler-config -o jsonpath='{.data.autoscaler\.yaml}' 2>/dev/null |
    sed -nE '/^lb:/,/^[^ #]/ s/^ +enabled: *(true|false).*/\1/p' | head -n1
}
AS_STOPPED=false
if [ "$(kubectl -n $NS get deploy autoscaler -o jsonpath='{.spec.replicas}' --ignore-not-found)" = 1 ] &&
   [ "$(lb_enabled)" = true ]; then
  AS_STOPPED=true
  # A failure from here on must not leave the core without its controller.
  trap 'if [ "$AS_STOPPED" = true ]; then echo "Starting the controller again"; kubectl -n $NS scale deploy/autoscaler --replicas=1 >/dev/null || true; fi' EXIT
  kubectl -n $NS scale deploy/autoscaler --replicas=0
  kubectl -n $NS wait --for=delete pod -l app=autoscaler --timeout=60s || true
fi

for nf in upf nrf; do
  kubectl -n $NS rollout restart deploy/free5gc-$nf
  kubectl -n $NS rollout status deploy/free5gc-$nf --timeout=300s
done
sleep 10    # NRF: from Running to answering requests

for nf in $REST; do kubectl -n $NS rollout restart deploy/free5gc-$nf; done
for nf in $REST; do kubectl -n $NS rollout status deploy/free5gc-$nf --timeout=300s; done
sleep 40    # old pods finish terminating

# Every NF type must be registered with the NRF.
for t in AMF AUSF UDM UDR SMF PCF NSSF; do
  if ! kubectl -n $NS exec deploy/free5gc-nrf -- wget -qO- \
      "http://127.0.0.1:8000/nnrf-disc/v1/nf-instances?requester-nf-type=AMF&target-nf-type=$t" \
      | grep '"nfStatus":"REGISTERED"' >/dev/null; then
    echo "ERROR: $t is not registered with the NRF, run this script again"
    exit 1
  fi
done

# [LB reset 1221] The controller again, once the old SMF pods are gone; [LB 1221]
# then wait until every NF has its instance.initial instances and all of them can
# take UEs (SMF: index and PFCP association; AMF: the N2 gateway is connected).
if [ "$AS_STOPPED" = true ]; then
  SMFS="$(kubectl -n $NS get deploy free5gc-smf -o jsonpath='{.spec.replicas}')"
  for i in $(seq 1 180); do
    if [ "$(kubectl -n $NS get pods --no-headers -o custom-columns=N:.metadata.name | grep -c '^free5gc-smf-' || true)" -eq "$SMFS" ]; then break; fi
    if [ "$i" = 180 ]; then echo "ERROR: not $SMFS free5gc-smf pod(s) after 180 s, old ones are still there"; exit 1; fi
    sleep 1
  done
  kubectl -n $NS scale deploy/autoscaler --replicas=1
  kubectl -n $NS rollout status deploy/autoscaler --timeout=60s
  AS_STOPPED=false
  STATUS=""
  for i in $(seq 1 180); do
    STATUS="$(kubectl -n $NS exec deploy/autoscaler -- wget -q -T 5 -O- http://127.0.0.1:7071/status 2>/dev/null || true)"
    if [[ "$STATUS" == *'"ready":true'* ]]; then break; fi
    sleep 1
  done
  if [[ "$STATUS" != *'"ready":true'* ]]; then
    echo "ERROR: not every instance can take UEs after 180 s: ${STATUS:-the controller does not answer GET /status (image older than 12-22?)}"
    exit 1
  fi
  echo "All instances can take UEs. SMF numbers: $(sed -nE 's/.*"smf_index":\{([^}]*)\}.*/\1/p' <<<"$STATUS")"
fi
echo "All NFs restarted and registered with the NRF."
