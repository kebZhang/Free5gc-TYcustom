#!/bin/bash
set -euo pipefail

# ============================================================
# Put the core back to the start of an experiment:
#   1 instance per NF, http_conn.initial connections per NF pair (1),
#   gomaxprocs.initial (every NF 128, or all the node has if that is less).
# The values are the "initial" ones of the running controller's config.
#
# Usage (ON the k8s node, without load):  ~/reset_autoscaler.sh
#
# With mode: off there is nothing to do, apply_config.sh did it when it switched
# the autoscaler off.
#
# No NF restarts; UE data and logs stay. Logs of the extra pods that go away are
# copied to ~/autoscaler/removed_logs/<pod>/ first.
# Exits 1 if anything did not get back to its initial value.
#
# [LB reset 1221] Except with lb.enabled (in the controller's running config):
# then the UPF and the SMF are restarted too, and the SMF numbering starts at 0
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

# Every pod of an NF except its oldest one is going to be removed.
EXTRA="$(kc get pods --sort-by=.metadata.creationTimestamp --no-headers | awk '
  $3 == "Running" && match($1, /^free5gc-(amf|ausf|udm|udr|pcf|nrf|nssf|smf|chf)-/) {
    if (seen[substr($1, 1, RLENGTH)]++) print $1
  }')"
for pod in $EXTRA; do
  copy_logs "$pod"
done

echo "Resetting (removing an instance takes a few seconds) ..."
if ! REPORT="$(kc exec deploy/autoscaler -- wget -q -T 180 -O- --post-data='' http://127.0.0.1:7071/reset)"; then
  echo "NOT RESET: the controller does not answer. See: kubectl -n ${NAMESPACE} logs deploy/autoscaler"
  exit 1
fi
python3 -c '
import json, sys
r = json.loads(sys.argv[1])
if r["nfs"]:
    print("%-5s %-10s %-11s %s" % ("NF", "instances", "GOMAXPROCS", "HTTP connections per target"))
for n in r["nfs"]:
    conns = " ".join("%s=%d" % (h, c) for h, c in sorted((n["http_conns"] or {}).items())) or "-"
    print("%-5s %-10d %-11d %s%s" % (n["nf"], n["instances"], n["gomaxprocs"], conns, "" if n["ok"] else "   <- WRONG"))
if not r["ok"]:
    sys.exit("NOT RESET: " + r.get("error", "unknown error"))' "$REPORT"
# "Reset done." moved to the end of this file. [LB reset 1221]

# ============================================================
# [LB reset 1221] With lb.enabled: a fresh UPF and SMF, SMF numbering from 0.
#   1. copy the SMF and UPF logs (the restart deletes them);
#   2. stop the controller, so it gives the new SMF pod no index yet;
#   3. restart the UPF (drops every PFCP session: a reused index can clash with
#      no old TEID or UE IP), then the SMF (its UE IP share is empty again);
#   4. start the controller once the old pods are gone: the only SMF it sees
#      has no index, so it gets 0 (the controller learns indexes back only
#      from running SMFs);
#   5. wait until the SMF reports lb_ready (index applied, PFCP associated).
# ============================================================
lb_enabled() {
  kc get configmap autoscaler-config -o jsonpath='{.data.autoscaler\.yaml}' 2>/dev/null |
    sed -nE '/^lb:/,/^[^ #]/ s/^ +enabled: *(true|false).*/\1/p' | head -n1
}
pods_of() { kc get pods --no-headers -o custom-columns=N:.metadata.name | grep "^free5gc-$1-" || true; }
# wait_single <nf>: until only the new pod is left (terminating ones are listed too).
wait_single() {
  local i
  for i in $(seq 1 180); do
    if [ "$(pods_of "$1" | wc -l)" -eq 1 ]; then return 0; fi
    sleep 1
  done
  echo "ERROR: old free5gc-$1 pod(s) still there after 180 s: $(pods_of "$1" | tr '\n' ' ')"
  return 1
}

if [ "$(lb_enabled)" = true ]; then
  echo "lb.enabled: restarting the UPF and the SMF, SMF numbering from 0 ..."
  for pod in $(pods_of smf) $(pods_of upf); do
    copy_logs "$pod"
  done

  AS_STOPPED=true
  # A failure from here on must not leave the core without its controller.
  trap 'if [ "$AS_STOPPED" = true ]; then echo "Starting the controller again"; kc scale deploy/autoscaler --replicas=1 >/dev/null || true; fi' EXIT
  kc scale deploy/autoscaler --replicas=0
  kc wait --for=delete pod -l app=autoscaler --timeout=60s || true

  kc rollout restart deploy/free5gc-upf
  kc rollout status deploy/free5gc-upf --timeout=300s
  wait_single upf
  kc rollout restart deploy/free5gc-smf
  kc rollout status deploy/free5gc-smf --timeout=300s
  wait_single smf

  kc scale deploy/autoscaler --replicas=1
  kc rollout status deploy/autoscaler --timeout=60s
  AS_STOPPED=false

  SMF_OK=false
  for i in $(seq 1 180); do
    m="$(kc exec deploy/free5gc-smf -- wget -q -T 2 -O- http://127.0.0.1:7070/agent/v1/metrics 2>/dev/null || true)"
    if [[ "$m" == *'"lb_ready":true'* ]]; then
      idx="$(sed -nE 's/.*"lb_index":(-?[0-9]+).*/\1/p' <<<"$m")"
      echo "SMF ready for LB: index ${idx}, PFCP association up"
      if [ "$idx" != 0 ]; then echo "WARN: SMF index ${idx}, expected 0"; fi
      SMF_OK=true
      break
    fi
    sleep 1
  done
  if [ "$SMF_OK" != true ]; then
    echo "NOT RESET: the SMF did not get ready for LB within 180 s (index or PFCP association missing)."
    echo "See: kubectl -n ${NAMESPACE} logs deploy/free5gc-smf | grep LB ; kubectl -n ${NAMESPACE} logs deploy/autoscaler"
    exit 1
  fi
fi
echo "Reset done."
