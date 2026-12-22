#!/bin/bash
set -euo pipefail

# ============================================================
# Put the core back to the start of an experiment:
#   instance.initial instances per NF (1; [LB 1221] adds missing ones too),
#   http_conn.initial connections per NF pair (1), gomaxprocs.initial (every NF 128, or all the node has if that is less).
# The values are the "initial" ones of the running controller's config.
#
# Usage (ON the k8s node, without load):  ~/reset_autoscaler.sh
#
# With mode: off and without LB there is nothing to do, apply_config.sh did it when
# it switched the autoscaler off.
#
# No NF restarts; UE data and logs stay. Logs of the extra pods that go away are
# copied to ~/autoscaler/removed_logs/<pod>/ first.
# Exits 1 if anything did not get back to its initial value.
#
# [LB reset 1221] Except with lb.enabled (in the controller's running config):
# then the UPF and the SMFs are restarted too, and the SMF numbering starts at 0
# again (modify_plan/LB_plan_1219.md 14.3). The controller never gives an SMF
# index twice while it runs (lb.smf_max_instances of them, 4) and counts every
# new SMF pod, so without this a few runs use them all up and a new SMF never
# gets ready. Their logs are copied to ~/autoscaler/removed_logs/ first. Takes
# about a minute more.
# ============================================================
NAMESPACE="${NAMESPACE:-free5gc}"
KEEP="$HOME/autoscaler/removed_logs"
kc() { kubectl -n "$NAMESPACE" "$@"; }

if ! kc get deploy autoscaler >/dev/null 2>&1; then
  echo "ERROR: the autoscaler is not deployed in namespace ${NAMESPACE}"
  exit 1
fi
if [ "$(kc get deploy autoscaler -o jsonpath='{.spec.replicas}')" = 0 ]; then
  echo "The autoscaler is off: nothing to reset."
  exit 0
fi

# copy_logs <pod>: its /tmp/*.txt -> ${KEEP}/<pod>/
copy_logs() {
  mkdir -p "${KEEP}/$1"
  for f in $(kc exec "$1" -- sh -c 'ls /tmp/*.txt 2>/dev/null || true'); do
    kc cp "$1:${f}" "${KEEP}/$1/$(basename "$f")" >/dev/null 2>&1 || echo "WARN: could not copy $1:${f}"
  done
  echo "Logs of $1 -> ${KEEP}/$1/"
}

# [LB 1221] What the controller knows about the core, JSON (autoscaler/controller/initial.go).
core_status() { kc exec deploy/autoscaler -- wget -q -T 5 -O- http://127.0.0.1:7071/status 2>/dev/null; }

# The pods above instance.initial are going to be removed (the newest ones).
if ! STATUS="$(core_status)"; then
  echo "NOT RESET: the controller does not answer GET /status. Either it does not run"
  echo "(kubectl -n ${NAMESPACE} logs deploy/autoscaler), or its image is older than this script: deploy"
  echo "the free5gc-autoscaler tar that was built together with the NF image."
  exit 1
fi
for pod in $(python3 -c 'import json, sys; print(*(json.loads(sys.argv[1])["extra"] or []))' "$STATUS"); do
  copy_logs "$pod"
done

echo "Resetting (removing or adding an instance takes a few seconds) ..."
if ! REPORT="$(kc exec deploy/autoscaler -- wget -q -T 180 -O- --post-data='' http://127.0.0.1:7071/reset)"; then
  echo "NOT RESET: the controller does not answer. See: kubectl -n ${NAMESPACE} logs deploy/autoscaler"
  exit 1
fi
python3 -c '
import json, sys
r = json.loads(sys.argv[1])
r["nfs"] = r["nfs"] or []
if r["nfs"]:
    print("%-5s %-10s %-11s %s" % ("NF", "instances", "GOMAXPROCS", "HTTP connections per target"))
for n in r["nfs"]:   # one line per instance
    conns = " ".join("%s=%d" % (h, c) for h, c in sorted((n["http_conns"] or {}).items())) or "-"
    print("%-5s %-10d %-11d %s%s" % (n["nf"], n["instances"], n["gomaxprocs"], conns, "" if n["ok"] else "   <- WRONG"))
if not r["ok"]:
    sys.exit("NOT RESET: " + r.get("error", "unknown error"))' "$REPORT"
# "Reset done." moved to the end of this file. [LB reset 1221]

# ============================================================
# [LB reset 1221] With lb.enabled: a fresh UPF and SMF, SMF numbering from 0.
#   1. copy the SMF and UPF logs (the restart deletes them);
#   2. stop the controller, so it gives the new SMF pods no index yet;
#   3. restart the UPF (drops every PFCP session: a reused index can clash with
#      no old TEID or UE IP), then the SMFs (their UE IP shares are empty again);
#   4. start the controller once the old pods are gone: the SMFs it sees have no
#      index, so they get 0, 1, ... (the controller learns indexes back only
#      from running SMFs);
#   5. [LB 1221] wait until every NF has its instances and all can take UEs (SMF:
#      index applied, PFCP associated; AMF: the N2 gateway is connected to it).
# ============================================================
lb_enabled() {
  kc get configmap autoscaler-config -o jsonpath='{.data.autoscaler\.yaml}' 2>/dev/null |
    sed -nE '/^lb:/,/^[^ #]/ s/^ +enabled: *(true|false).*/\1/p' | head -n1
}
pods_of() { kc get pods --no-headers -o custom-columns=N:.metadata.name | grep "^free5gc-$1-" || true; }
# wait_pods <nf> <n>: until only its n new pods are left (terminating ones are listed too).
wait_pods() {
  local i
  for i in $(seq 1 180); do
    if [ "$(pods_of "$1" | wc -l)" -eq "$2" ]; then return 0; fi
    sleep 1
  done
  echo "ERROR: not $2 free5gc-$1 pod(s) after 180 s: $(pods_of "$1" | tr '\n' ' ')"
  return 1
}

if [ "$(lb_enabled)" = true ]; then
  echo "lb.enabled: restarting the UPF and the SMF, SMF numbering from 0 ..."
  for pod in $(pods_of smf) $(pods_of upf); do
    copy_logs "$pod"
  done
  SMFS="$(kc get deploy free5gc-smf -o jsonpath='{.spec.replicas}')"   # instance.initial, set by the reset above

  AS_STOPPED=true
  # A failure from here on must not leave the core without its controller.
  trap 'if [ "$AS_STOPPED" = true ]; then echo "Starting the controller again"; kc scale deploy/autoscaler --replicas=1 >/dev/null || true; fi' EXIT
  kc scale deploy/autoscaler --replicas=0
  kc wait --for=delete pod -l app=autoscaler --timeout=60s || true

  kc rollout restart deploy/free5gc-upf
  kc rollout status deploy/free5gc-upf --timeout=300s
  wait_pods upf 1
  kc rollout restart deploy/free5gc-smf
  kc rollout status deploy/free5gc-smf --timeout=300s
  wait_pods smf "$SMFS"

  kc scale deploy/autoscaler --replicas=1
  kc rollout status deploy/autoscaler --timeout=60s
  AS_STOPPED=false

  READY=false
  for i in $(seq 1 180); do
    STATUS="$(core_status || true)"
    if [[ "$STATUS" == *'"ready":true'* ]]; then READY=true; break; fi
    sleep 1
  done
  if [ "$READY" != true ]; then
    echo "NOT RESET: the core is not complete after 180 s: ${STATUS:-the controller does not answer}"
    echo "See: kubectl -n ${NAMESPACE} logs deploy/free5gc-smf | grep LB ; kubectl -n ${NAMESPACE} logs deploy/autoscaler"
    exit 1
  fi
  python3 -c '
import json, sys
idx = json.loads(sys.argv[1])["smf_index"]
print("All instances can take UEs. SMF numbers: " + " ".join("%s=%d" % p for p in sorted(idx.items(), key=lambda p: p[1])))
if sorted(idx.values()) != list(range(int(sys.argv[2]))):
    print("WARN: expected the SMF numbers 0..%d" % (int(sys.argv[2]) - 1))' "$STATUS" "$SMFS"
fi
echo "Reset done."
