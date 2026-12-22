#!/bin/bash
# Usage: ./rename.sh <RQ> <UE>
# Appends suffix _RQ<RQ>_UE<UE> to every log file in FILES below found in the
# current dir (incl. UPF_grpc_log / BESSD_rpc_log [logON 1203]).
# [LB 1221] Copy of cloudlab/K8s/rename.sh + the logs of the load balancer:
# N2GW_log, AMF_gw_log, LB_log.
# Example: ./rename.sh 20 200  ->  DB_log_RQ20_UE200.txt, ...

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <RQ> <UE>"
    exit 1
fi

RQ="$1"
UE="$2"
SUFFIX="RQ${RQ}_UE${UE}"

FILES="DB_log.txt AMF_log.txt AMF_worker_log.txt PFCP_log.txt HTTP_log.txt N2GW_log.txt AMF_gw_log.txt LB_log.txt UPF_grpc_log.txt BESSD_rpc_log.txt UDR_log.txt scp_main_log.txt amf_main_log.txt udm_main_log.txt ausf_main_log.txt"

for f in $FILES; do
    if [ -f "$f" ]; then
        base="${f%.txt}"
        new="${base}_${SUFFIX}.txt"
        mv -- "$f" "$new"
        echo "Renamed: $f -> $new"
    else
        echo "Skipped (not found): $f"
    fi
done
