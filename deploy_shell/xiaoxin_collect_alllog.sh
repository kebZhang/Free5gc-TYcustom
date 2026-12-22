#!/bin/bash
# Pull the logs of every run (all RQ/UE groups) from the CloudLab node into DEST_DIR.
# [LB 1221] Copy of cloudlab/K8s/xiaoxin_collect_alllog.sh + the logs of the load
# balancer (N2GW_log, LB_log; AMF_gw_log is in AMF*).
# Usage: edit REMOTE_HOST and DEST_DIR, then ./xiaoxin_collect_alllog.sh
set -uo pipefail

# REMOTE_HOST="Tianyang@clnode175.clemson.cloudlab.us"   # c6320
# REMOTE_HOST="Tianyang@clnode299.clemson.cloudlab.us"   # r6525 (2026-12-06)
REMOTE_HOST="Tianyang@clnode293.clemson.cloudlab.us"     # (2026-12-18)
SSH_KEY="/home/tyz/.ssh/cloudlab"
LOG_DIR="/local/free5gcLog"
# LOG_DIR="/local/aetherLog"

# Local destination. A Windows path (D:\...) is converted with wslpath; a Linux path is used as is.
DEST_DIR='D:\UB\Nemo\5GC_project\code\cloudlab\Ty_log\Free5gc\LB\LBonly_1222'
# DEST_DIR='D:\UB\Nemo\5GC_project\code\cloudlab\Ty_log\Aether\PDU\R6525_NF1HTTP_UPFdebuglog_bessmin1max16_1206v1'

# Remote paths to fetch. Globs expand on the remote side; directories are copied recursively.
FILES=(
  "${LOG_DIR}/PFCP*"
  "${LOG_DIR}/AMF*"
  "${LOG_DIR}/DB*"
  "${LOG_DIR}/HTTP*"
  "${LOG_DIR}/N2GW*"     # [LB 1221]
  "${LOG_DIR}/LB_log*"   # [LB 1221]
  "${LOG_DIR}/BESSD*"
  "${LOG_DIR}/UPF*"
  "~/latency*"
  "~/Cpu*"
  "~/prof_trace"
  # [AS 1216] autoscaler: the decisions, the 100 ms samples, and the settings they were made with
  # [ASlog 1218] one pair per run, saved by ~/autoscaler/rename_ASlog.sh <RQ> <UE>;
  # the unsuffixed autoscaler_*.txt only holds what came after the last run, so it is not fetched
  "/local/autoscaler_log/autoscaler_*_RQ*"
  "~/autoscaler/autoscaler.yaml"
  "~/autoscaler/gomaxprocs_table.json"
  "~/autoscaler/image.txt"
)

case "$DEST_DIR" in
  [A-Za-z]:*) DEST_DIR="$(wslpath -u "$DEST_DIR")" || exit 1 ;;
esac
mkdir -p "$DEST_DIR" || exit 1

failed=()
for f in "${FILES[@]}"; do
  scp -r -i "$SSH_KEY" "${REMOTE_HOST}:${f}" "${DEST_DIR}/" || failed+=("$f")
done

if [ ${#failed[@]} -gt 0 ]; then
  echo "ERROR: failed to fetch: ${failed[*]}" >&2
  exit 1
fi
