#!/usr/bin/env bash
#
# collect_HTTPDBAMFPFCPlog_Free5gc_1122.sh — manage the per-pod logs that the
# TYcustom free5gc NFs write to /tmp, for images built from Free5gc-TYcustom
# on/after 2026-11-22 (HTTP/DB/AMF logs on, SMF instrumented, PFCP_log on SMF
# and UPF). Based on collect_HTTPDBAMFlog_AMFdetail0723_Free5gc.sh; what is new:
#   - SMF also writes HTTP_log.txt;
#   - SMF and UPF write PFCP_log.txt (one line per PFCP request/response
#     exchange, from that NF's view).
#
# [LB 1221] Copy of cloudlab/K8s/collect_HTTPDBAMFPFCPlog_Free5gc_1122.sh for
# several instances per NF and the load balancer (LB_plan_1219.md E20, 16):
#   - every pod of an NF is collected and cleared, not only the first one;
#   - every merged line gets a last field "pod":"<pod name>", because two pods of
#     one NF write the same "src"/"nf"; the files under raw/ are as written, one
#     per pod;
#   - three more logs: N2GW_log (the gateway), AMF_gw_log (its messages as each
#     AMF saw them), LB_log (instance table and warm-up, every NF and the gateway).
# A pod that a scale-in removed during the run is gone with its logs.
# ~/reset_autoscaler.sh saves those of the pods it removes or restarts itself in
# ~/autoscaler/removed_logs/.
#
# Each NF runs as its own pod. Records are JSON Lines and each carries a
# "src"/"nf" field identifying the NF, so merged files can be analyzed by
# timestamp regardless of order.
#
# Which pods have which file:
#   HTTP_log.txt        amf ausf udm udr nrf pcf nssf smf chf (chf since 1124)
#   DB_log.txt          udr nrf pcf (the others open it but never write to it)
#   AMF_log.txt         amf
#   AMF_worker_log.txt  amf
#   PFCP_log.txt        smf upf
#   N2GW_log.txt        n2gw                                    [LB 1221]
#   AMF_gw_log.txt      amf                                     [LB 1221]
#   LB_log.txt          amf ausf udm udr nrf pcf nssf smf chf n2gw   [LB 1221]
#
# [LB 1221] With several SMFs or AMFs direction + seq is not unique: every SMF
# counts its PFCP seq from 1, every AMF its downlink seq. Pair the UPF's PFCP
# lines with the SMF whose pod IP is their "peer"; pair N2GW_log's DL lines with
# AMF_gw_log by (AMF number, seq). UL seq is given by the gateway and is unique.
#
# PFCP_log: pair an SMF line with a UPF line by direction + seq (SMF "tx" with
# UPF "rx", UPF "tx" with SMF "rx"), not by address. seq restarts at 1 when the
# SMF restarts but the UPF's file is append-only, so run "clear" before every
# run; otherwise the UPF's file can hold lines from an earlier SMF process.
#
# Subcommands:
#   collect   copy every pod's logs and merge them into /local/free5gcLog
#             (default — no args only collects, nothing is deleted or cleared)
#   clear     delete the local merged/raw files, then truncate every pod's logs
#   all       collect, then truncate the pod logs (does NOT delete local files)
#
# Usage:
#   ./collect_HTTPDBAMFPFCPlog_Free5gc_1122.sh [collect|clear|all] [-n NAMESPACE] [-o OUTDIR] \
#       [-p HTTP_PATH] [-d DB_PATH] [-a AMF_PATH] [-w AMFWORKER_PATH] [-f PFCP_PATH]
#
# collect output (default OUTDIR /local/free5gcLog):
#   /local/free5gcLog/HTTP_log.txt          merged HTTP log (all NFs above)
#   /local/free5gcLog/DB_log.txt            merged DB log   (UDR/NRF/PCF)
#   /local/free5gcLog/AMF_log.txt           merged AMF log (all AMFs)
#   /local/free5gcLog/AMF_worker_log.txt    merged AMF worker log (all AMFs)
#   /local/free5gcLog/PFCP_log.txt          merged PFCP log (SMF + UPF)
#   /local/free5gcLog/N2GW_log.txt          gateway log               [LB 1221]
#   /local/free5gcLog/AMF_gw_log.txt        merged AMF_gw_log         [LB 1221]
#   /local/free5gcLog/LB_log.txt            merged LB_log (all)       [LB 1221]
#   /local/free5gcLog/raw/<log>.<pod>.txt   one file per log and pod, as written:
#                                           HTTP_log.free5gc-udm-....txt
#
# clear uses truncation (": > file"), NOT rm, so each NF keeps writing to the
# same open file after it is emptied (rm would orphan the open fd and lose logs).
# Every log is opened with O_APPEND, so writes after the truncation land at the
# new end of the file.
#
# Defaults match the Gradiant free5gc chart (namespace "free5gc", deployments
# named free5gc-<nf>).

set -uo pipefail

ACTION="collect"
case "${1:-}" in
  collect|clear|all) ACTION="$1"; shift ;;
  -*) ;;                       # no subcommand, options follow
  "") ;;                       # no args at all
  *) echo "unknown subcommand: $1 (expected collect|clear|all)" >&2; exit 2 ;;
esac

NAMESPACE="free5gc"
OUTDIR="/local/free5gcLog"
HTTP_PATH="/tmp/HTTP_log.txt"
DB_PATH="/tmp/DB_log.txt"
AMF_PATH="/tmp/AMF_log.txt"
AMFWORKER_PATH="/tmp/AMF_worker_log.txt"
PFCP_PATH="/tmp/PFCP_log.txt"
N2GW_PATH="/tmp/N2GW_log.txt"      # [LB 1221]
AMFGW_PATH="/tmp/AMF_gw_log.txt"   # [LB 1221]
LB_PATH="/tmp/LB_log.txt"          # [LB 1221]

# NFs instrumented for HTTP (client + server view), for DB, and for PFCP.
HTTP_NFS=(amf ausf udm udr nrf pcf nssf smf chf)   # chf added 1124 (needs an image built on/after 1124)
DB_NFS=(udr nrf pcf)
PFCP_NFS=(smf upf)
LB_NFS=("${HTTP_NFS[@]}" n2gw)   # [LB 1221]

while getopts "n:o:p:d:a:w:f:h" opt; do
  case "$opt" in
    n) NAMESPACE="$OPTARG" ;;
    o) OUTDIR="$OPTARG" ;;
    p) HTTP_PATH="$OPTARG" ;;
    d) DB_PATH="$OPTARG" ;;
    a) AMF_PATH="$OPTARG" ;;
    w) AMFWORKER_PATH="$OPTARG" ;;
    f) PFCP_PATH="$OPTARG" ;;
    h)
      grep '^#' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *) echo "unknown option" >&2; exit 2 ;;
  esac
done

# [LB 1221] pods_for <nf> : print the names of all pods of that NF, one per line.
pods_for() {
  local nf="$1" pods
  # Try the common label first, then fall back to a name match.
  pods=$(kubectl -n "$NAMESPACE" get pods \
          -l "app.kubernetes.io/name=$nf" \
          -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null)
  if [[ -z "$pods" ]]; then
    pods=$(kubectl -n "$NAMESPACE" get pods --no-headers 2>/dev/null \
            | awk '{print $1}' | grep -E "(^|-)${nf}(-|$)")
  fi
  echo "$pods"
}

# copy_logs <path_in_pod> <merged file name> <nf>... : copy the log of every pod of
# these NFs to raw/ and append it to the merged file, each line with its pod name
# as last field. Several runs accumulate in the merged file. [LB 1221]
copy_logs() {
  local src="$1" out="$OUTDIR/$2" nf pod pods raw
  shift 2
  echo "Collecting $src ..."
  touch "$out"
  for nf in "$@"; do
    pods=$(pods_for "$nf")
    if [[ -z "$pods" ]]; then
      echo "  [skip] $nf: no pod found in ns $NAMESPACE" >&2
      continue
    fi
    for pod in $pods; do
      raw="$OUTDIR/raw/$(basename "$out" .txt).${pod}.txt"
      rm -f "$raw"
      if kubectl -n "$NAMESPACE" cp "$pod:$src" "$raw" >/dev/null 2>&1 && [[ -s "$raw" ]]; then
        echo "  [ok]   $nf <- $pod:$src ($(wc -l < "$raw") lines)"
        sed "s/}\$/,\"pod\":\"${pod}\"}/" "$raw" >> "$out"
      else
        echo "  [warn] $nf: $src missing or empty on $pod" >&2
        rm -f "$raw"
      fi
    done
  done
}

# truncate_logs <path_in_pod> <nf>... : empty the file in place (keeps the inode) in
# every pod of these NFs. [LB 1221]
truncate_logs() {
  local path="$1" nf pod pods
  shift
  echo "Clearing $path ..."
  for nf in "$@"; do
    pods=$(pods_for "$nf")
    if [[ -z "$pods" ]]; then
      echo "  [skip] $nf: no pod found in ns $NAMESPACE" >&2
      continue
    fi
    for pod in $pods; do
      # ": > file" truncates if it exists; create empty otherwise. Stays the same
      # inode the NF process already has open, so appending continues uninterrupted.
      if kubectl -n "$NAMESPACE" exec "$pod" -- sh -c ": > '$path'" >/dev/null 2>&1; then
        echo "  [ok]   $nf: truncated $path on $pod"
      else
        echo "  [warn] $nf: failed to truncate $path on $pod" >&2
      fi
    done
  done
}

do_collect() {
  mkdir -p "$OUTDIR/raw"
  copy_logs "$HTTP_PATH"      HTTP_log.txt       "${HTTP_NFS[@]}"
  copy_logs "$DB_PATH"        DB_log.txt         "${DB_NFS[@]}"
  copy_logs "$AMF_PATH"       AMF_log.txt        amf
  copy_logs "$AMFWORKER_PATH" AMF_worker_log.txt amf
  copy_logs "$PFCP_PATH"      PFCP_log.txt       "${PFCP_NFS[@]}"
  # [LB 1221] no gateway pod with lb.enabled: false
  copy_logs "$N2GW_PATH"      N2GW_log.txt       n2gw
  copy_logs "$AMFGW_PATH"     AMF_gw_log.txt     amf
  copy_logs "$LB_PATH"        LB_log.txt         "${LB_NFS[@]}"

  echo
  echo "Merged into:"
  (cd "$OUTDIR" && wc -l HTTP_log.txt DB_log.txt AMF_log.txt AMF_worker_log.txt PFCP_log.txt N2GW_log.txt AMF_gw_log.txt LB_log.txt)
  echo "Per-pod raw files are under $OUTDIR/raw/"
}

do_clear() {
  truncate_logs "$HTTP_PATH"      "${HTTP_NFS[@]}"
  truncate_logs "$DB_PATH"        "${DB_NFS[@]}"
  truncate_logs "$AMF_PATH"       amf
  truncate_logs "$AMFWORKER_PATH" amf
  truncate_logs "$PFCP_PATH"      "${PFCP_NFS[@]}"
  truncate_logs "$N2GW_PATH"      n2gw             # [LB 1221]
  truncate_logs "$AMFGW_PATH"     amf              # [LB 1221]
  truncate_logs "$LB_PATH"        "${LB_NFS[@]}"   # [LB 1221]
}

case "$ACTION" in
  collect) do_collect ;;
  clear)
    echo "Removing local merged logs and raw files under $OUTDIR ..."
    rm -f "$OUTDIR/DB_log.txt" "$OUTDIR/HTTP_log.txt" "$OUTDIR/AMF_log.txt" "$OUTDIR/AMF_worker_log.txt" \
          "$OUTDIR/PFCP_log.txt" "$OUTDIR/N2GW_log.txt" "$OUTDIR/AMF_gw_log.txt" "$OUTDIR/LB_log.txt"
    rm -f "$OUTDIR"/raw/*
    do_clear
    ;;
  all)     do_collect; echo; do_clear ;;
esac
