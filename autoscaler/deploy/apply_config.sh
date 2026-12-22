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
#
# [LB 1219] lb.enabled (modify_plan/LB_plan_1219.md sections 9, 12):
#   true  -> the controller runs in every mode, and the N2 gateway
#            (n2gw-deploy.yaml, next to this script) is deployed; PacketRusher
#            connects to it (entry_free5gc.sh).
#            [LB 1221] mode: off = the load balancer on its own: the controller
#            keeps every NF at instance.initial instances and at the initial
#            connections and GOMAXPROCS, and pushes the instance table; it decides
#            nothing. At the end this script waits until every NF has its instances
#            and all of them can take UEs.
#   false -> the gateway is deleted, [LB 1221] every NF goes back to 1 instance;
#            mode: off stops the controller as before.
#   A change of lb.enabled restarts the NFs (not the NRF), so that no UE starts
#   under one setting and goes on under the other (plan R14). Switch only between
#   two runs; restart the UPF before the next run (plan R16).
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

# [LB 1219] A file without an lb section is off.
LB_ENABLED="$(sed -nE '/^lb:/,/^[^ #]/ s/^ +enabled: *(true|false).*/\1/p' autoscaler.yaml | head -n1)"
LB_ENABLED="${LB_ENABLED:-false}"
LB_STATE_FILE=lb_state.txt   # lb.enabled as last applied
LB_NFS="amf ausf udm udr pcf nssf smf chf"

# [LB 1219] Restart the NFs when lb.enabled changed (plan R14).
lb_restart_nfs() {
  local prev nf smf_container smf_lb smf_restarted=false
  prev="$(cat "$LB_STATE_FILE" 2>/dev/null || echo false)"

  # The SMF must know its LB mode before the controller's first table arrives.
  # Derive the startup environment from the same lb.enabled switch; subsequent
  # scale-outs inherit it from the Deployment's pod template.
  smf_lb="$(kc get deploy free5gc-smf --ignore-not-found -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="TY_LB_ENABLED")].value}')"
  if [ "${smf_lb:-false}" != "$LB_ENABLED" ]; then
    smf_container="$(kc get deploy free5gc-smf -o jsonpath='{.spec.template.spec.containers[0].name}')"
    kc set env deploy/free5gc-smf --containers="$smf_container" "TY_LB_ENABLED=$LB_ENABLED"
    smf_restarted=true
  fi

  if [ "$prev" = "$LB_ENABLED" ]; then
    if [ "$smf_restarted" = true ]; then
      kc rollout status deploy/free5gc-smf --timeout=180s
    fi
    return 0
  fi
  echo "lb.enabled: ${prev} -> ${LB_ENABLED}: restarting the NFs (${LB_NFS})"
  # [LB 1221] Without LB the requests of one UE could reach different instances: 1 of
  # each. The controller with the old settings would add them again: stop it first
  # (it is started with the new ones below, unless mode is off).
  if [ "$LB_ENABLED" != true ]; then
    if [ -n "$(kc get deploy autoscaler -o name --ignore-not-found)" ]; then
      kc scale deploy/autoscaler --replicas=0
      kc wait --for=delete pod -l app=autoscaler --timeout=60s || true
    fi
    for nf in $LB_NFS; do kc scale "deploy/free5gc-${nf}" --replicas=1; done
  fi
  for nf in $LB_NFS; do
    # Updating the SMF environment has already started its rollout.
    if [ "$nf" = smf ] && [ "$smf_restarted" = true ]; then continue; fi
    kc rollout restart "deploy/free5gc-${nf}"
  done
  for nf in $LB_NFS; do kc rollout status "deploy/free5gc-${nf}" --timeout=180s; done
}

# [LB 1219] Deploy the N2 gateway with LB on, delete it with LB off (plan 12).
lb_apply_gateway() {
  local nf_image
  if [ "$LB_ENABLED" = true ]; then
    nf_image="$(kc get deploy free5gc-amf -o jsonpath='{.spec.template.spec.containers[0].image}')"
    sed "s|__NAMESPACE__|${NAMESPACE}|g; s|__IMAGE__|${nf_image}|g" n2gw-deploy.yaml | kc apply -f -
    kc rollout status deploy/free5gc-n2gw --timeout=60s
    echo "N2 gateway: free5gc-n2gw (image ${nf_image}); PacketRusher connects to it"
  else
    kc delete deploy/free5gc-n2gw svc/free5gc-n2gw --ignore-not-found
  fi
  echo "$LB_ENABLED" > "$LB_STATE_FILE"
}

# [LB 1221] Wait until every NF has its instances and all can take UEs: pods up,
# instance table received, SMF index and PFCP association there, the gateway
# connected to every AMF. The controller knows (GET /status).
lb_wait_complete() {
  local i s=""
  echo "Waiting until every instance can take UEs ..."
  for i in $(seq 1 180); do
    s="$(kc exec deploy/autoscaler -- wget -q -T 5 -O- http://127.0.0.1:7071/status 2>/dev/null || true)"
    if [[ "$s" == *'"ready":true'* ]]; then
      sleep 2   # the AMFs and the gateway get the complete table with the next push
      kc get deploy -o custom-columns='NF:.metadata.name,INSTANCES:.status.readyReplicas' |
        grep -E '^NF|^free5gc-(amf|ausf|udm|udr|pcf|nrf|nssf|smf|chf|n2gw) '
      return 0
    fi
    sleep 1
  done
  echo "ERROR: not every instance can take UEs after 180 s: ${s:-the controller does not answer GET /status (image older than 12-22?)}"
  echo "An SMF without an index: ~/reset_autoscaler.sh starts the SMF numbering from 0 again."
  return 1
}

if [ "$MODE" = off ] && [ "$LB_ENABLED" != true ]; then
  RESET=ok
  if [ "$(kc get deploy autoscaler -o jsonpath='{.spec.replicas}' --ignore-not-found)" = 1 ]; then
    if was_changed; then
      "$HOME/reset_autoscaler.sh" || RESET=failed
    fi
    kc scale deploy/autoscaler --replicas=0
    kc wait --for=delete pod -l app=autoscaler --timeout=60s
  fi
  lb_restart_nfs    # [LB 1219]
  lb_apply_gateway  # [LB 1219] deletes it: lb.enabled is false here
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

# [LB 1219] mode off with LB: the controller stays. [LB 1221] What an earlier run
# tuned or scaled needs no reset here any more: in mode off the controller itself
# sets every process and every number of instances to "initial".
lb_restart_nfs  # [LB 1219] before the controller (plan 9: NFs, then the controller, then the gateway)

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
lb_apply_gateway  # [LB 1219] after the controller: it connects to the AMFs the table names
if [ "$LB_ENABLED" = true ]; then lb_wait_complete; fi  # [LB 1221]
if [ "$MODE" = off ]; then
  echo "LB is ON, on its own: the number of instances is fixed (instance.initial), nothing is tuned or scaled."
else
  echo "Autoscaler is ON, mode: ${MODE}, lb.enabled: ${LB_ENABLED}"
fi
echo "Decisions: ${LOG_DIR}/autoscaler_decisions.txt   samples: ${LOG_DIR}/autoscaler_samples.txt"
