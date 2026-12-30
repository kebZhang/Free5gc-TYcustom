#!/bin/bash
set -euo pipefail

# ============================================================
# [LB 1228] Deploy the load balancer version of free5GC: 2 AMF + 3 UDM + 2 UDR (1 of every
# other NF), the controller and the N2 gateway. The three autoscaler rules (HTTP
# connections, GOMAXPROCS, number of instances) are off: their values are the fixed
# ones below. gctuner runs.
#
# Usage (ON the k8s node, without load):  ~/deploy_LB.sh
#
# Free5gc_K8s_Setup.sh uploads this script, both tars and everything used here,
# and sed-injects NAMESPACE / WORK_DIR / LB_TAG. Can be run again.
# ============================================================
NAMESPACE="free5gc"
WORK_DIR="/local/free5gc/gradiant-free5gc"
LB_TAG="NF1HTTP_alllogs_LB_GWAMF1k_timer_1230v2"   # both tars must come from the same build
INSTANCES="{default: 1, AMF: 2, UDM: 3, UDR: 2}"   # instances per NF
INSTANCE_MAX=3                             # not below the largest number in INSTANCES
HTTP_CONNS=8                               # connections per NF pair
PROCS="{default: 8, AMF: 64, UDM: 64, UDR: 16, AUSF: 16}"   # GOMAXPROCS of each instance
PICK="round_robin"                         # which instance a new UE gets: cpu or round_robin. [N2 conns 1229] cpu gives all new UEs of one second to the same instance
NGAP_WORKERS=7681                          # [N2 conns 1229] workers of each AMF: a prime above the number of gNBs, or their first messages share a few workers

NF_TAR="$HOME/free5gc-custom-v4.2.2-${LB_TAG}.tar"
AS_TAR="$HOME/free5gc-autoscaler-${LB_TAG}.tar"
YAML="$HOME/autoscaler/autoscaler.yaml"
AMFCFG="${WORK_DIR}/free5gc/charts/free5gc-amf/resources/config/amfcfg.yaml"   # helm renders the AMF's config from it
export NAMESPACE   # apply_config.sh reads it
kc() { kubectl -n "$NAMESPACE" "$@"; }

for f in "$NF_TAR" "$AS_TAR" "$YAML" "$AMFCFG" "$HOME/deploy_newtar.sh" "$HOME/autoscaler/deploy_autoscaler.sh"; do
  if [ ! -f "$f" ]; then
    echo "ERROR: not found: $f (run Free5gc_K8s_Setup.sh first)"
    exit 1
  fi
done

# 1. The settings. Mode act, not off: off would stop gctuner too.
# set_yaml <section> <key> <value>: change one value, keep the comment behind it.
set_yaml() {
  sed -i -E "/^$1:/,/^[^ #]/ s/^(  $2: *)(\{[^}]*\}|[^ #]+)/\1$3/" "$YAML"
  if ! sed -n "/^$1:/,/^[^ #]/s/\$/ /p" "$YAML" | grep -F "  $2: $3 " >/dev/null; then
    echo "ERROR: could not set $1.$2 to $3 in ${YAML}"
    exit 1
  fi
}
echo "[LB 1/3] Edit ${YAML} and ${AMFCFG}"
sed -i -E 's/^mode: *[a-z]+/mode: act/' "$YAML"
set_yaml http_conn  enabled false
set_yaml http_conn  initial "$HTTP_CONNS"
set_yaml gomaxprocs enabled false
set_yaml gomaxprocs initial "$PROCS"
set_yaml instance   enabled false
set_yaml instance   initial "$INSTANCES"
set_yaml instance   max     "$INSTANCE_MAX"
set_yaml gctuner    enabled true
set_yaml lb         enabled true
set_yaml lb         pick    "$PICK"
sed -i -e '/^  ngapWorkerPoolSize:/d' -e "s/^configuration:.*/&\n  ngapWorkerPoolSize: ${NGAP_WORKERS}/" "$AMFCFG"   # step 2 runs helm upgrade

# 2. The NF image. A controller from an earlier run is stopped first: it would give
#    every restarted SMF a new index and has only 4 of them. Step 3 starts it again.
echo "[LB 2/3] Deploy ${NF_TAR}"
if [ -n "$(kc get deploy autoscaler -o name --ignore-not-found)" ]; then
  kc scale deploy/autoscaler --replicas=0
  kc wait --for=delete pod -l app=autoscaler --timeout=60s || true
fi
"$HOME/deploy_newtar.sh" "$NF_TAR"
if ! kc exec deploy/free5gc-amf -- grep "^  ngapWorkerPoolSize: ${NGAP_WORKERS}$" /free5gc/config/amfcfg.yaml; then
  echo "ERROR: the AMF does not run with ngapWorkerPoolSize ${NGAP_WORKERS}"
  exit 1
fi

# 3. Controller, instances and N2 gateway; waits until every instance can take UEs.
echo "[LB 3/3] Deploy ${AS_TAR}, the instances and the N2 gateway"
"$HOME/autoscaler/deploy_autoscaler.sh" "$AS_TAR"
if ! kc logs deploy/free5gc-n2gw | grep "associations per AMF"; then
  echo "ERROR: the gateway in ${NF_TAR} still has one SCTP association per AMF: it was built before [N2 conns 1229]"
  exit 1
fi

echo "Done: LB is on, instances: ${INSTANCES}. Start ./entry_free5gc.sh in the PacketRusher pod; it connects to the N2 gateway."
