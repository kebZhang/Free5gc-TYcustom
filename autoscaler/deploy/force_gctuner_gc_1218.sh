#!/bin/bash
set -euo pipefail

# ============================================================
# [GCT 1218] Between two runs, put gctuner back to where it was before the
# autoscaler ever ran (modify_plan/AS_gctuner_plan_1218.md, section 6):
#   every NF instance stops its tuner, goes back to the GOGC it started with
#   (default 100) and runs one full GC; the controller forgets its gctuner
#   state. Its next round then allocates the budgets as right after a start,
#   if gctuner.enabled is true.
#
# Usage (ON the k8s node, without load):  ~/force_gctuner_gc_1218.sh
#
# reset_autoscaler.sh switches the tuners off as well, but runs no GC. To do
# both, run reset_autoscaler.sh first.
# Exits 1 if any instance did not get back to its start state.
# ============================================================
NAMESPACE="${NAMESPACE:-free5gc}"
kc() { kubectl -n "$NAMESPACE" "$@"; }

if ! kc get deploy autoscaler >/dev/null 2>&1; then
  echo "ERROR: the autoscaler is not deployed in namespace ${NAMESPACE}"
  exit 1
fi
if [ "$(kc get deploy autoscaler -o jsonpath='{.spec.replicas}')" = 0 ]; then
  echo "The autoscaler is off: no tuner runs (mode: off already switched them off)."
  exit 0
fi

echo "Resetting gctuner (one full GC in every NF instance) ..."
if ! REPORT="$(kc exec deploy/autoscaler -- wget -q -T 120 -O- --post-data='' http://127.0.0.1:7071/gctuner/reset)"; then
  echo "NOT RESET: the controller does not answer. See: kubectl -n ${NAMESPACE} logs deploy/autoscaler"
  exit 1
fi
python3 -c '
import json, sys
r = json.loads(sys.argv[1])
if r["instances"]:
    print("%-30s %-5s %-6s %-6s %-6s %s" % ("pod", "NF", "GOGC", "start", "tuner", "GC ms"))
for n in r["instances"]:
    print("%-30s %-5s %-6d %-6d %-6s %.1f%s" % (n["pod"], n["nf"], n["gogc"], n["start_gogc"],
          "on" if n["tuner_enabled"] else "off", n["gc_ms"], "" if n["ok"] else "   <- WRONG " + n.get("error", "")))
if not r["ok"]:
    sys.exit("NOT RESET: " + r.get("error", "unknown error"))
print("gctuner reset done.")' "$REPORT"
