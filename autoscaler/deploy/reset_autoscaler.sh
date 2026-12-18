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

# Every pod of an NF except its oldest one is going to be removed.
EXTRA="$(kc get pods --sort-by=.metadata.creationTimestamp --no-headers | awk '
  $3 == "Running" && match($1, /^free5gc-(amf|ausf|udm|udr|pcf|nrf|nssf|smf|chf)-/) {
    if (seen[substr($1, 1, RLENGTH)]++) print $1
  }')"
for pod in $EXTRA; do
  mkdir -p "${KEEP}/${pod}"
  for f in $(kc exec "$pod" -- sh -c 'ls /tmp/*.txt 2>/dev/null || true'); do
    kc cp "${pod}:${f}" "${KEEP}/${pod}/$(basename "$f")" >/dev/null 2>&1 || echo "WARN: could not copy ${pod}:${f}"
  done
  echo "Logs of ${pod} -> ${KEEP}/${pod}/"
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
    sys.exit("NOT RESET: " + r.get("error", "unknown error"))
print("Reset done.")' "$REPORT"
