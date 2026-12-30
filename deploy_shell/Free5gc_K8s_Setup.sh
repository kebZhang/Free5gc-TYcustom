#!/bin/bash
set -euo pipefail

# ============================================================
# Free5GC (Gradiant chart 0.1.2) on K8s - automated setup
#
# Interacts with the CloudLab node over SSH/SCP, same pattern
# as run.sh: a run_remote() helper wraps every remote command,
# and all override / manifest files are written on the remote
# side via here-docs so nothing needs to be staged locally.
#
# Scope: control plane + UPF.
#   - Uses its own mongo:6 MongoDB (chart MongoDB disabled)
#   - UPF deployed with chart defaults (needs the gtp5g kernel module, Step 0b)
#
# [LB 1221] Copy of cloudlab/K8s/Deploy_Update_Free5gc/Free5gc_K8s_Setup.sh for
# this checkout: Free5gc-TYcustom-LBbranch/deploy_shell/. Taken from this checkout:
# the autoscaler / LB files (AS_DIR = ../autoscaler) and, next to this script
# (SCRIPT_DIR), restart_free5gc.sh, the log-collect script and rename.sh, which
# handle several instances per NF. Every other shipped file still comes from
# cloudlab/K8s/ (K8S_DIR), which has to lie next to this checkout. To switch to a custom NF image afterwards, scp the tar to ~ on the
# node and run there: ./deploy_newtar.sh <image.tar>
# [LB 1228] The two LB tars (LB_TAG) and deploy_LB.sh are uploaded to ~ too, not run.
# For 2 AMF + 3 UDM + 2 UDR behind the N2 gateway run there afterwards: ./deploy_LB.sh
# [deploy_newtar 1123] deploy.sh was renamed to deploy_newtar.sh.
# ============================================================

# ===================
# Config (edit here)
# ===================
REMOTE_HOST="Tianyang@clnode160.clemson.cloudlab.us"
#REMOTE_HOST="Tianyang@amd247.utah.cloudlab.us"
SSH_KEY="/home/tyz/.ssh/cloudlab"

NAMESPACE="free5gc"
CHART_VERSION="0.1.2"
WORK_DIR="/local/free5gc/gradiant-free5gc"   # remote working dir for the chart

# gtp5g kernel module for the UPF (Step 0b). The chart's UPF image is
# free5gc/upf:v3.4.3, which needs gtp5g >= 0.8.6 and < 0.9.0; v0.8.10 is the
# last 0.8.x tag.
GTP5G_VERSION="v0.8.10"
GTP5G_DIR="/local/gtp5g-${GTP5G_VERSION}"   # remote build dir

# --- Final step: copy files into the packetrusher pod ---
# Local files to ship to the pod. They live in cloudlab/K8s/ (K8S_DIR), not next
# to this script (SCRIPT_DIR). [LB 1221]
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
K8S_DIR="$(cd "${SCRIPT_DIR}/../../cloudlab/K8s" && pwd)"   # [LB 1221]
PR_FILES=(
  "${K8S_DIR}/free5gc-PR-config.yaml"
  "${K8S_DIR}/entry_free5gc.sh"
  # "${K8S_DIR}/PR_exe/packetrusher_nonagle_decimal_TrueTR"   # [OFF 1123] replaced by packetrusher_reg_Pdu_repdu_dereg_1123
  # "${K8S_DIR}/PR_exe/packetrusher_reg_Pdu_1121"             # [OFF 1123] replaced by packetrusher_reg_Pdu_repdu_dereg_1123
  # "${K8S_DIR}/PR_exe/packetrusher_reg_Pdu_repdu_dereg_1123" # [OFF 1217] replaced by the forceGC_1217 one
  # "${K8S_DIR}/PR_exe/packetrusher_reg_Pdu_repdu_dereg_nGnbnum_deregTRwait_forceGC_1217" # [OFF 1228] replaced by the aper110_1223 one
  "${K8S_DIR}/PR_exe/packetrusher_reg_Pdu_repdu_dereg_nGnbnum_deregTRwait_forceGC_aper110_1223"   # the one entry_free5gc.sh runs (with GOGC=off): forceGC_1217 built with aper v1.1.0
  "${K8S_DIR}/rename_PR.sh"                                 # renames the two PR result files
  "${K8S_DIR}/force_gc_PR.sh"                               # [forceGC 1217] one forced GC in the running PacketRusher, run inside the pod
)
PR_STAGING_DIR="/local/free5gc_PR_cfg/"   # remote staging dir (scp target)
PR_POD_PREFIX="packetrusher"               # pod name may vary; matched by prefix
PR_POD_NAMESPACE="default"
PR_POD_PATH="/PacketRusher/"               # destination inside the pod

# PacketRusher install (used only when no running pod is found), same as
# Free5gc_Official_K8s_Setup.sh: Gradiant chart + sleep infinity.
PACKETRUSHER_RELEASE="packetrusher"
PACKETRUSHER_CHART="oci://registry-1.docker.io/gradiant/packetrusher"
PACKETRUSHER_CHART_VERSION="0.0.1"

# UE creation (Step 11): stage create_free5gc_UE.sh and sed-inject params.
UE_SCRIPT="${K8S_DIR}/create_free5gc_UE.sh"
UE_STAGING_DIR="${WORK_DIR}/ue-create/"
UE_START_IMSI="imsi-999700000000001"
# [UE 1k 1218] The setup creates only 1k UEs: they get the old webui's shape, so
# deploy_newtar.sh deletes them anyway and creates START..NEWTAR_UE_END_IMSI (1w)
# through the v4.2.2 webui (injected into ~/deploy_newtar.sh in Step 3.6).
UE_END_IMSI="imsi-999700000001000"
NEWTAR_UE_END_IMSI="imsi-999700000010000"

# Per-NF GOMAXPROCS overrides (Step 3.4): uploaded to the chart dir, not applied.
GOMAXPROCS_VALUES=(
  "${K8S_DIR}/free5gc-gomaxprocs_128_32.yaml"
  "${K8S_DIR}/free5gc-gomaxprocs_128_64.yaml"
  "${K8S_DIR}/free5gc-gomaxprocs_128_128.yaml"
)

# [AS 1216] Autoscaler: the files live in the NF repo; [LB 1221] this checkout.
AS_DIR="$(cd "${SCRIPT_DIR}/../autoscaler" && pwd)"
AUTOSCALER_FILES=(                # -> remote ~/autoscaler
  "${AS_DIR}/config/autoscaler.yaml"           # all settings; after a change run apply_config.sh
  "${AS_DIR}/config/gomaxprocs_table.json"
  "${AS_DIR}/deploy/autoscaler-deploy.yaml"
  "${AS_DIR}/deploy/apply_config.sh"
  "${AS_DIR}/deploy/n2gw-deploy.yaml"          # [LB 1219] N2 gateway; apply_config.sh applies it (next to itself) when lb.enabled
  "${AS_DIR}/deploy/deploy_autoscaler.sh"      # ~/autoscaler/deploy_autoscaler.sh <controller image.tar>
  "${K8S_DIR}/Autoscaler_shell/rename_ASlog.sh"   # [ASlog 1218] ~/autoscaler/rename_ASlog.sh <RQ> <UE>: save one run's autoscaler logs
)

# [LB 1228] Images of the LB version (Step 3.5): uploaded to ~, loaded by ~/deploy_LB.sh.
# Both must come from the same build. LB_TAG is injected into ~/deploy_LB.sh (Step 3.6).
LB_TAG="NF1HTTP_alllogs_LB_GWAMF1k_timer_1230v2"
LB_TARS=(                         # -> remote ~
  "${K8S_DIR}/Free5gc_docker_images/Load_Balance/free5gc-custom-v4.2.2-${LB_TAG}.tar"
  "${K8S_DIR}/Free5gc_docker_images/Load_Balance/free5gc-autoscaler-${LB_TAG}.tar"
)

# Experiment tools (Step 3.5): uploaded to the node, not run.
HOME_FILES=(                      # -> remote ~
  "${AS_DIR}/deploy/reset_autoscaler.sh"   # [AS 1216] instance.initial instances, initial connections and GOMAXPROCS again, between two runs; [LB reset 1221] with lb.enabled also a fresh UPF + SMF, SMF index from 0
  "${AS_DIR}/deploy/force_gctuner_gc_1218.sh"   # [GCT 1218] gctuner back to before the autoscaler ran (tuners off, GOGC back, one GC), between two runs
  "${SCRIPT_DIR}/restart_free5gc.sh"   # [LB 1221] this folder's; [restart 1216] ordered restart of every NF (UPF, NRF, others), image and UE data kept; [LB reset 1221] with lb.enabled the controller is paused so the new SMF gets index 0
  "${K8S_DIR}/Deploy_Update_Free5gc/deploy_newtar.sh"   # ./deploy_newtar.sh <image.tar>: load + helm upgrade + ordered restart (Step 3.6 injects params) [deploy_newtar 1123]
  "${SCRIPT_DIR}/deploy_LB.sh"         # [LB 1228] ./deploy_LB.sh: LB_TARS with 2 AMF + 3 UDM + 2 UDR, controller and N2 gateway (Step 3.6 injects params)
  "${K8S_DIR}/Deploy_Update_Free5gc/Update_opengctrace_Max128_GCon.sh"     # [Update scripts 1123] every NF GOMAXPROCS=128 (nproc if less) + gctrace, GC default; ordered restart + per-NF check. [AS 1217] start values of the autoscaler
  "${K8S_DIR}/Deploy_Update_Free5gc/Update_opengctrace_AMF128UDR128_32_GCon.sh"   # [AS 1216] amf, udr 128 (or nproc if less) / others 32 + gctrace (the autoscaler's start values until 12-17)
  "${K8S_DIR}/Deploy_Update_Free5gc/Update_opengctrace_Max12832_GCon.sh"   # [Update scripts 1123] amf 128 / others 32 + gctrace, GC default; same restart + check
  "${K8S_DIR}/trace_cpu_sche_block_mutex_allNF.sh"
  "${K8S_DIR}/trace_cpu_sche_block_mutex_allNF_gctrace_allocM.sh"
  "${K8S_DIR}/delete_runtime.sh"   # clears one label's prof_trace files before a rerun
  "${K8S_DIR}/force_gc_allNF.sh"   # one forced GC per NF between runs (noGC experiment)
  "${K8S_DIR}/force_gcon_allNF.sh" # one forced GC per NF between runs (GC on, default GOGC)
  "${K8S_DIR}/Move_latency_fromPRpod.sh"   # [Move_latency 1207] copies every latency_* file (renamed by rename_PR.sh) from the PacketRusher pod into ~ (same file Deploy_Aether_K8s.sh ships)
  # gctrace experiment: GOMAXPROCS values with GODEBUG=gctrace=1
  "${K8S_DIR}/Free5gc_maxprocss_yaml/free5gc-gomaxprocs_128_32_gctrace.yaml"
  "${K8S_DIR}/Free5gc_maxprocss_yaml/free5gc-gomaxprocs_128_64_gctrace.yaml"
  "${K8S_DIR}/Free5gc_maxprocss_yaml/free5gc-gomaxprocs_128_128_gctrace.yaml"
  # noGC experiment (GoRuntime_NoGC_Readme.md): GOGC=off values
  "${K8S_DIR}/Free5gc_maxprocss_yaml/free5gc-gomaxprocs_128_32_noGC.yaml"
  "${K8S_DIR}/Free5gc_maxprocss_yaml/free5gc-gomaxprocs_128_64_noGC.yaml"
  "${K8S_DIR}/Free5gc_maxprocss_yaml/free5gc-gomaxprocs_128_128_noGC.yaml"
)
COLLECT_DIR="/local/free5gcLog"   # also the collect script's default OUTDIR
COLLECT_DIR_FILES=(               # -> remote ${COLLECT_DIR}
  "${K8S_DIR}/collect_HTTPDBAMFlog_AMFdetail0723_Free5gc.sh"
  "${SCRIPT_DIR}/collect_HTTPDBAMFPFCPlog_Free5gc_1222.sh"   # [LB 1221] this folder's: every pod of an NF, + the LB logs; images built from 1122 on: + SMF HTTP_log, SMF/UPF PFCP_log
  "${SCRIPT_DIR}/rename.sh"       # [LB 1221] this folder's: + the LB logs; renames the collected logs in place
)

run_remote() {
  ssh -i "$SSH_KEY" "$REMOTE_HOST" "$@"
}

find_pr_pod() {
  run_remote "kubectl get pods -n ${PR_POD_NAMESPACE} --no-headers 2>/dev/null | grep ${PR_POD_PREFIX} | grep Running | awk '{print \$1}' | head -n 1"
}

ensure_packetrusher() {
  local pod_name
  pod_name="$(find_pr_pod || true)"
  if [ -n "$pod_name" ]; then
    echo "[10/12] PacketRusher pod already running: ${pod_name}"
    return
  fi

  echo "[10/12] Remote: PacketRusher pod not found, installing ${PACKETRUSHER_CHART_VERSION}"
  run_remote "helm -n ${PR_POD_NAMESPACE} upgrade --install ${PACKETRUSHER_RELEASE} ${PACKETRUSHER_CHART} \
    --version ${PACKETRUSHER_CHART_VERSION} \
    --set command=\"{/bin/sh,-lc}\" \
    --set args=\"{sleep infinity}\""

  echo "[10/12] Remote: wait for PacketRusher pod"
  run_remote "kubectl -n ${PR_POD_NAMESPACE} rollout status deployment/${PACKETRUSHER_RELEASE} --timeout=300s || true"

  for i in $(seq 1 30); do
    pod_name="$(find_pr_pod || true)"
    [ -n "$pod_name" ] && break
    sleep 5
  done
  if [ -z "$pod_name" ]; then
    echo "ERROR: PacketRusher was installed but no running pod was found"
    run_remote "kubectl get pods -n ${PR_POD_NAMESPACE} | grep ${PR_POD_PREFIX} || true"
    exit 1
  fi
  echo "[10/12] PacketRusher pod installed: ${pod_name}"
}

# ===================
# Step 0: Ensure OpenEBS storageClass exists (free5gc-mongodb PVC needs it)
#   The mongo:6 PVC below requests storageClassName: openebs-hostpath. On a
#   fresh cluster that class does not exist (the default may be nfs-client),
#   which leaves the PVC Pending and the mongodb pod unschedulable. Install
#   the OpenEBS operator and mark openebs-hostpath as default. Idempotent:
#   re-applying the operator and patching an existing class are both no-ops.
# ===================
echo "[0/9] Remote: ensure OpenEBS storageClass (openebs-hostpath)"
if run_remote "kubectl get sc openebs-hostpath >/dev/null 2>&1"; then
  echo "[0/9] openebs-hostpath storageClass already present"
else
  echo "[0/9] Remote: install OpenEBS operator"
  run_remote "kubectl apply -f https://openebs.github.io/charts/openebs-operator.yaml"
  echo "[0/9] Remote: wait for openebs-hostpath storageClass to appear"
  for i in $(seq 1 30); do
    if run_remote "kubectl get sc openebs-hostpath >/dev/null 2>&1"; then
      break
    fi
    sleep 5
  done
  if ! run_remote "kubectl get sc openebs-hostpath >/dev/null 2>&1"; then
    echo "ERROR: OpenEBS installed but openebs-hostpath storageClass never appeared"
    run_remote "kubectl get sc || true"
    run_remote "kubectl -n openebs get pods || true"
    exit 1
  fi
fi
echo "[0/9] Remote: mark openebs-hostpath as default storageClass"
run_remote "kubectl patch storageclass openebs-hostpath -p '{\"metadata\": {\"annotations\":{\"storageclass.kubernetes.io/is-default-class\":\"true\"}}}' || true"
run_remote "kubectl get sc"

# ===================
# Step 0b: Ensure the gtp5g kernel module is loaded (the UPF needs it)
#   The chart's UPF uses `forwarder: gtp5g`; without the module on the host the
#   UPF pod crash-loops and Step 6 times out. Skipped when 0.8.x is already
#   loaded; otherwise build ${GTP5G_VERSION} and `make install` (installs the
#   .ko, modprobes it, and adds /etc/modules-load.d/gtp5g.conf for reboots).
# ===================
echo "[0b/9] Remote: ensure gtp5g ${GTP5G_VERSION} kernel module (needed by UPF)"
LOADED_GTP5G="$(run_remote "cat /sys/module/gtp5g/version 2>/dev/null || true")"
if [[ "$LOADED_GTP5G" == 0.8.* ]]; then
  echo "[0b/9] gtp5g ${LOADED_GTP5G} already loaded"
elif [ -n "$LOADED_GTP5G" ]; then
  echo "ERROR: gtp5g ${LOADED_GTP5G} is loaded, but UPF v3.4.3 needs 0.8.x."
  echo "       Stop any UPF using it, then on the node: sudo rmmod gtp5g, and rerun."
  exit 1
else
  run_remote "sudo apt-get update && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y git make gcc linux-headers-\$(uname -r)"
  run_remote "rm -rf ${GTP5G_DIR} && git clone --depth 1 --branch ${GTP5G_VERSION} https://github.com/free5gc/gtp5g.git ${GTP5G_DIR}"
  run_remote "cd ${GTP5G_DIR} && make clean && make && sudo make install"
  LOADED_GTP5G="$(run_remote "cat /sys/module/gtp5g/version 2>/dev/null || true")"
  if [[ "$LOADED_GTP5G" != 0.8.* ]]; then
    echo "ERROR: gtp5g 0.8.x not loaded after install (got '${LOADED_GTP5G}')"
    run_remote "uname -r; sudo dmesg | grep -i gtp5g | tail -n 20 || true"
    exit 1
  fi
  echo "[0b/9] gtp5g ${LOADED_GTP5G} installed and loaded"
fi

# ===================
# Step 1: Create namespace
# ===================
echo "[1/9] Remote: create namespace ${NAMESPACE}"
run_remote "kubectl create namespace ${NAMESPACE} --dry-run=client -o yaml | kubectl apply -f -"
run_remote "kubectl get ns | grep ${NAMESPACE} || true"

# ===================
# Step 2: Pull Gradiant free5GC chart (must be 0.1.2)
# ===================
echo "[2/9] Remote: pull free5GC chart ${CHART_VERSION}"
run_remote "mkdir -p ${WORK_DIR} && cd ${WORK_DIR} && \
  helm pull oci://registry-1.docker.io/gradiant/free5gc --version ${CHART_VERSION} && \
  tar -xzf free5gc-${CHART_VERSION}.tgz"

# Inspect default PLMN / slice config (expect mcc 999, mnc 70, tac 000001, sst 1, sd ffffff)
echo "[2/9] Remote: inspect default chart config"
run_remote "cd ${WORK_DIR}/free5gc && \
  grep -nRi 'mcc\|mnc\|tac\|sst\|sd\|ngap\|38412' \
    charts/free5gc-amf/values.yaml \
    charts/free5gc-smf/values.yaml \
    charts/free5gc-nssf/values.yaml || true"

# ===================
# Step 3: Pre-create overrides (disable chart MongoDB)
# ===================
echo "[3/9] Remote: write override files (disable bundled MongoDB, widen UDR mongo pool)"

# 3.1 Disable bundled Bitnami MongoDB (it pulls a non-existent old image)
run_remote "cat > ${WORK_DIR}/free5gc/free5gc-use-own-mongodb.yaml <<'EOF'
mongodb:
  enabled: false
EOF"

# 3.1b Widen the UDR -> MongoDB connection pool.
#   The chart renders `url: mongodb://free5gc-mongodb:27017` with no options, so
#   mongo-driver falls back to maxPoolSize=100 / minPoolSize=0 / maxConnecting=2.
#   free5gc's UDR handles each SBI request on its own goroutine and calls
#   FindOne synchronously, so concurrency above 100 in-flight DB requests parks
#   the extra goroutines in the driver's checkOut wait queue. dbtrace stamps its
#   start time *before* checkOut, so that wait is silently folded into the
#   measured DB latency and looks like "MongoDB got slower".
#   minPoolSize pre-warms the pool: without it the pool grows from 0 at 2
#   connections at a time, putting a cold-start connect ramp on top of the first
#   seconds of every run. maxConnecting raises that ramp rate.
#   Note the "/" before "?" -- it is the (empty) database-name slot and the URI
#   fails to parse without it. Host must be spelled out here because supplying
#   .Values.config.mongodb.url disables the chart's default.
run_remote "cat > ${WORK_DIR}/free5gc/free5gc-udr-mongo-pool.yaml <<'EOF'
udr:
  config:
    mongodb:
      url: mongodb://free5gc-mongodb:27017/?maxPoolSize=1000&minPoolSize=200&maxConnecting=10
EOF"

# 3.2 [UPF ON 1121] UPF now uses the chart defaults (upf.enabled: true, no
#   resources / nodeSelector / config overrides). The old disable override is
#   kept below, commented. To turn UPF off again, uncomment it and add
#   `-f free5gc-disable-upf.yaml` back to the helm command in Step 5.
# run_remote "cat > ${WORK_DIR}/free5gc/free5gc-disable-upf.yaml <<'EOF'
# upf:
#   enabled: false
# EOF"

# 3.3 Set every NF's logger level to error (reduce log volume)
#   [UPF log error 1123] upf added: it was missing because UPF was disabled when
#   this file was written, so since UPF ON 1121 it logged at the chart default
#   (info), one line per PFCP session request. The free5gc-upf sub-chart renders
#   `level: {{ .Values.config.logger.level }}` into upfcfg.yaml, same key path as
#   the other NFs (checked on Gradiant/5g-charts main, free5gc-upf 0.1.3).
run_remote "cat > ${WORK_DIR}/free5gc/free5gc-all-log-error.yaml <<'EOF'
amf:
  config:
    logger:
      level: error

ausf:
  config:
    logger:
      level: error

chf:
  config:
    logger:
      level: error

nrf:
  config:
    logger:
      level: error

nssf:
  config:
    logger:
      level: error

pcf:
  config:
    logger:
      level: error

smf:
  config:
    logger:
      level: error

udm:
  config:
    logger:
      level: error

udr:
  config:
    logger:
      level: error

upf:
  config:
    logger:
      level: error
EOF"

# 3.4 Upload the per-NF GOMAXPROCS overrides next to the other overrides.
#   Staged only: Step 5 does NOT pass them to helm. To use one, append it
#   (e.g. `-f free5gc-gomaxprocs_128_32.yaml`) as the LAST -f of the helm command.
echo "[3/9] Local: upload GOMAXPROCS overrides (staged only, not applied)"
for file in "${GOMAXPROCS_VALUES[@]}"; do
  if [ ! -f "$file" ]; then
    echo "ERROR: GOMAXPROCS override not found: $file"
    exit 1
  fi
done
for file in "${GOMAXPROCS_VALUES[@]}"; do
  scp -i "$SSH_KEY" "$file" "${REMOTE_HOST}:${WORK_DIR}/free5gc/"
done

# 3.5 Upload the profiling and log-collection scripts used during experiments.
#   HOME_FILES go to the remote home: the empty path after "host:" is the
#   login directory under both legacy scp and SFTP-mode scp, whereas "~/"
#   needs the server's expand-path extension in SFTP mode.
echo "[3/9] Local: upload deploy / trace / delete / force-GC / latency-move / gctrace+noGC values / log-collect / rename scripts (staged only, not run)"
REMOTE_TOOLS=""
for file in "${HOME_FILES[@]}" "${COLLECT_DIR_FILES[@]}" "${AUTOSCALER_FILES[@]}" "${LB_TARS[@]}"; do
  if [ ! -f "$file" ]; then
    echo "ERROR: File not found: $file"
    exit 1
  fi
done
for file in "${HOME_FILES[@]}"; do
  scp -i "$SSH_KEY" "$file" "${REMOTE_HOST}:"
  REMOTE_TOOLS+=" ~/$(basename "$file")"
done
run_remote "mkdir -p ${COLLECT_DIR}"
for file in "${COLLECT_DIR_FILES[@]}"; do
  scp -i "$SSH_KEY" "$file" "${REMOTE_HOST}:${COLLECT_DIR}/"
  REMOTE_TOOLS+=" ${COLLECT_DIR}/$(basename "$file")"
done
run_remote "mkdir -p autoscaler"   # [AS 1216]
for file in "${AUTOSCALER_FILES[@]}"; do
  scp -i "$SSH_KEY" "$file" "${REMOTE_HOST}:autoscaler/"
  REMOTE_TOOLS+=" ~/autoscaler/$(basename "$file")"
done
run_remote "chmod +x ${REMOTE_TOOLS}"
run_remote "ls -l ${REMOTE_TOOLS}"
echo "[3/9] Local: upload the two LB image tars to ~ (about 490 MB)"   # [LB 1228]
for file in "${LB_TARS[@]}"; do
  scp -i "$SSH_KEY" "$file" "${REMOTE_HOST}:"
done

# 3.6 Point the uploaded deploy_newtar.sh at this setup's namespace / chart dir (it
#   derives the chart dir and the staged create_free5gc_UE.sh from WORK_DIR) and
#   at the UE range it creates [UE 1k 1218].
echo "[3/9] Remote: inject NAMESPACE / WORK_DIR / UE range into ~/deploy_newtar.sh"
run_remote "sed -i 's|^NAMESPACE=.*|NAMESPACE=\"${NAMESPACE}\"|; s|^WORK_DIR=.*|WORK_DIR=\"${WORK_DIR}\"|' ~/deploy_newtar.sh"
run_remote "sed -i 's|^UE_START_IMSI=.*|UE_START_IMSI=\"${UE_START_IMSI}\"|; s|^UE_END_IMSI=.*|UE_END_IMSI=\"${NEWTAR_UE_END_IMSI}\"|' ~/deploy_newtar.sh"
run_remote "grep -n '^NAMESPACE=\\|^WORK_DIR=\\|^UE_START_IMSI=\\|^UE_END_IMSI=' ~/deploy_newtar.sh"
run_remote "sed -i 's|^NAMESPACE=.*|NAMESPACE=\"${NAMESPACE}\"|; s|^WORK_DIR=.*|WORK_DIR=\"${WORK_DIR}\"|; s|^LB_TAG=.*|LB_TAG=\"${LB_TAG}\"|' ~/deploy_LB.sh"   # [LB 1228]
run_remote "grep -n '^NAMESPACE=\\|^WORK_DIR=\\|^LB_TAG=' ~/deploy_LB.sh"

# ===================
# Step 4: Deploy our own MongoDB (mongo:6), service name free5gc-mongodb
# ===================
echo "[4/9] Remote: deploy free5gc-mongodb (mongo:6)"
run_remote "cat > ${WORK_DIR}/free5gc/free5gc-mongodb-mongo6.yaml <<'EOF'
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: free5gc-mongodb
  namespace: free5gc
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: openebs-hostpath
  resources:
    requests:
      storage: 8Gi
---
apiVersion: v1
kind: Service
metadata:
  name: free5gc-mongodb
  namespace: free5gc
  labels:
    app: free5gc-mongodb
spec:
  type: ClusterIP
  selector:
    app: free5gc-mongodb
  ports:
    - name: mongodb
      port: 27017
      targetPort: 27017
      protocol: TCP
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: free5gc-mongodb
  namespace: free5gc
  labels:
    app: free5gc-mongodb
spec:
  replicas: 1
  selector:
    matchLabels:
      app: free5gc-mongodb
  template:
    metadata:
      labels:
        app: free5gc-mongodb
    spec:
      containers:
        - name: mongodb
          image: docker.io/mongo:6
          imagePullPolicy: IfNotPresent
          ports:
            - containerPort: 27017
              name: mongodb
          args:
            - \"--bind_ip_all\"
          volumeMounts:
            - name: data
              mountPath: /data/db
          readinessProbe:
            tcpSocket:
              port: 27017
            initialDelaySeconds: 5
            periodSeconds: 10
          livenessProbe:
            tcpSocket:
              port: 27017
            initialDelaySeconds: 30
            periodSeconds: 20
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: free5gc-mongodb
EOF"

# If a previous run left the PVC Pending (e.g. created before openebs-hostpath
# existed), delete it so the apply below re-creates it cleanly. A PVC's
# storageClassName is immutable, so a stale/unbound PVC cannot just be updated.
if run_remote "kubectl -n ${NAMESPACE} get pvc free5gc-mongodb -o jsonpath='{.status.phase}' 2>/dev/null | grep -q Pending"; then
  echo "[4/9] Remote: existing free5gc-mongodb PVC is Pending, deleting it for clean re-create"
  run_remote "kubectl -n ${NAMESPACE} delete pvc free5gc-mongodb --wait=false || true"
fi

run_remote "kubectl apply -f ${WORK_DIR}/free5gc/free5gc-mongodb-mongo6.yaml"

# Wait for MongoDB to become ready before installing the core
echo "[4/9] Remote: wait for free5gc-mongodb to be ready"
run_remote "kubectl -n ${NAMESPACE} rollout status deployment/free5gc-mongodb --timeout=300s"
run_remote "kubectl -n ${NAMESPACE} get pods | grep -i mongo || true"
run_remote "kubectl -n ${NAMESPACE} get svc | grep -i mongo || true"
run_remote "kubectl -n ${NAMESPACE} get pvc | grep -i mongo || true"

# ===================
# Step 5: Install free5GC core (control plane + UPF) with the overrides
#   [UPF ON 1121] `-f free5gc-disable-upf.yaml` was removed from this list.
# ===================
echo "[5/9] Remote: helm upgrade --install free5GC core + UPF (all NF logger level=error)"
run_remote "cd ${WORK_DIR}/free5gc && helm -n ${NAMESPACE} upgrade --install free5gc ./ \
  -f free5gc-use-own-mongodb.yaml \
  -f free5gc-udr-mongo-pool.yaml \
  -f free5gc-all-log-error.yaml"
# [HPA 1218] The chart creates an HPA with min = max = 1 for every NF (no values switch); it would
# scale an instance the autoscaler adds straight back to 1. Delete them after the install.
run_remote "kubectl -n ${NAMESPACE} delete hpa --all --ignore-not-found"

# ===================
# Step 6: Wait for all NFs, UPF included
# ===================
# Poll instead of a blind `sleep 300`: wait until every pod in the namespace
# reaches Ready, then confirm AMF specifically. Bounded by a timeout so a
# stuck pod (ImagePullBackOff / CrashLoop) fails fast with diagnostics instead
# of hanging the whole script.
echo "[6/9] Remote: wait for free5GC pods to become Ready (timeout 10 min)"
if ! run_remote "kubectl -n ${NAMESPACE} wait --for=condition=Ready pod --all --timeout=600s"; then
  echo "ERROR: not all free5GC pods became Ready in time. Diagnostics:"
  run_remote "kubectl -n ${NAMESPACE} get pods -o wide || true"
  run_remote "kubectl -n ${NAMESPACE} get events --sort-by=.lastTimestamp | tail -n 40 || true"
  exit 1
fi
run_remote "kubectl -n ${NAMESPACE} get pods"
run_remote "helm list -n ${NAMESPACE}"

# ===================
# Step 7: Confirm AMF NGAP service + endpoints
# ===================
echo "[7/9] Remote: confirm AMF NGAP / SBI services"
run_remote "kubectl -n ${NAMESPACE} get svc | grep -i amf || true"
echo "[7/9] Remote: confirm AMF NGAP endpoints (must be non-empty)"
run_remote "kubectl -n ${NAMESPACE} get endpoints free5gc-amf-ngap -o wide"
echo "[7/9] Remote: confirm UPF pod + PFCP / GTP-U services"
run_remote "kubectl -n ${NAMESPACE} get pods,svc | grep -i upf"

# ===================
# Step 8: Report AMF addresses for PacketRusher
# ===================
echo "[8/9] Remote: AMF NGAP service detail (38412/SCTP target for PacketRusher)"
run_remote "kubectl -n ${NAMESPACE} get svc free5gc-amf-ngap -o wide"

# ===================
# Step 9: Final status summary
# ===================
echo "[9/12] Remote: free5GC pod / svc summary"
run_remote "kubectl -n ${NAMESPACE} get pods -o wide"
run_remote "kubectl -n ${NAMESPACE} get svc"

echo "free5GC control plane + UPF deployed in namespace '${NAMESPACE}'."
echo "UPF uses chart defaults; bundled MongoDB replaced by mongo:6 (svc: free5gc-mongodb)."

# ===================
# Step 10: Ensure PacketRusher exists, then copy PR files into the pod
#   If no running packetrusher pod is found, install it the same way as
#   Free5gc_Official_K8s_Setup.sh (Gradiant chart + sleep infinity).
#   Local -> remote staging (scp) -> pod (kubectl cp), same as run.sh.
# ===================
ensure_packetrusher

echo "[10/12] Local: copy files -> remote -> packetrusher pod"

# Guard: PacketRusher's config.go treats a missing/zero logs.level as "unset"
# and forces InfoLevel, which floods the gNB/UE hot path with per-message
# logging and inflates the measured registration latency. Refuse to ship a
# config that would silently fall back to Info.
PR_CFG="${K8S_DIR}/free5gc-PR-config.yaml"
PR_LOG_LEVEL="$(sed -n '/^logs:/,/^[^[:space:]]/s/^[[:space:]]*level:[[:space:]]*\([0-9]\+\).*/\1/p' "$PR_CFG" | head -1)"
if [ -z "$PR_LOG_LEVEL" ] || [ "$PR_LOG_LEVEL" -eq 0 ]; then
  echo "ERROR: ${PR_CFG} has no non-zero 'logs.level'."
  echo "       Add the following (3=Warn) or PacketRusher will run at InfoLevel:"
  echo "         logs:"
  echo "           level: 3"
  exit 1
fi
echo "[10/12] PacketRusher logs.level=${PR_LOG_LEVEL} (0=Panic 1=Fatal 2=Error 3=Warn 4=Info 5=Debug)"

run_remote "mkdir -p ${PR_STAGING_DIR}"

for file in "${PR_FILES[@]}"; do
  if [ -f "$file" ]; then
    scp -i "$SSH_KEY" "$file" "${REMOTE_HOST}:${PR_STAGING_DIR}"
  else
    echo "ERROR: File not found: $file"
    exit 1
  fi
done

# Resolve the packetrusher pod name by prefix (name may vary)
PR_POD_NAME="$(find_pr_pod)"
if [ -z "$PR_POD_NAME" ]; then
  echo "ERROR: No running pod found with prefix: ${PR_POD_PREFIX} (namespace: ${PR_POD_NAMESPACE})"
  exit 1
fi
echo "[10/12] Resolved packetrusher pod: ${PR_POD_NAME}"

for file in "${PR_FILES[@]}"; do
  filename=$(basename "$file")
  run_remote "kubectl cp ${PR_STAGING_DIR}${filename} ${PR_POD_NAMESPACE}/${PR_POD_NAME}:${PR_POD_PATH}"
done

# [OFF 1123] old exes no longer shipped:
# run_remote "kubectl exec -n ${PR_POD_NAMESPACE} ${PR_POD_NAME} -- chmod +x ${PR_POD_PATH}entry_free5gc.sh ${PR_POD_PATH}packetrusher_nonagle_decimal_TrueTR ${PR_POD_PATH}packetrusher_reg_Pdu_1121 ${PR_POD_PATH}rename_PR.sh"
# [OFF 1228] run_remote "kubectl exec -n ${PR_POD_NAMESPACE} ${PR_POD_NAME} -- chmod +x ${PR_POD_PATH}entry_free5gc.sh ${PR_POD_PATH}packetrusher_reg_Pdu_repdu_dereg_nGnbnum_deregTRwait_forceGC_1217 ${PR_POD_PATH}rename_PR.sh ${PR_POD_PATH}force_gc_PR.sh"
run_remote "kubectl exec -n ${PR_POD_NAMESPACE} ${PR_POD_NAME} -- chmod +x ${PR_POD_PATH}entry_free5gc.sh ${PR_POD_PATH}packetrusher_reg_Pdu_repdu_dereg_nGnbnum_deregTRwait_forceGC_aper110_1223 ${PR_POD_PATH}rename_PR.sh ${PR_POD_PATH}force_gc_PR.sh"
run_remote "kubectl exec -n ${PR_POD_NAMESPACE} ${PR_POD_NAME} -- ls -lh ${PR_POD_PATH}"

echo "[10/12] Copied free5gc-PR-config.yaml and entry_free5gc.sh into ${PR_POD_NAME}:${PR_POD_PATH}"

# ===================
# Step 11: Stage create_free5gc_UE.sh, sed-inject params, and run it
#   Same pattern as Free5gc_Official_K8s_Setup.sh: ship the script from local,
#   discover the WebUI service by port (5000/TCP), inject NAMESPACE/WEBUI_SVC/
#   IMSI range, then execute it remotely.
# ===================
echo "[11/12] Remote: discover WebUI service (5000/TCP)"
run_remote "cat > ${WORK_DIR}/find_service_by_port.py <<'PY'
import json
import subprocess
import sys

namespace, port_text, proto = sys.argv[1], sys.argv[2], sys.argv[3].upper()
port = int(port_text)
raw = subprocess.check_output(['kubectl', '-n', namespace, 'get', 'svc', '-o', 'json'])
data = json.loads(raw)

for item in data.get('items', []):
    for svc_port in item.get('spec', {}).get('ports', []):
        if svc_port.get('port') == port and svc_port.get('protocol', 'TCP').upper() == proto:
            print(item['metadata']['name'])
            raise SystemExit(0)

print(f'no service found for {port}/{proto} in namespace {namespace}', file=sys.stderr)
raise SystemExit(1)
PY"
WEBUI_SVC="$(run_remote "python3 ${WORK_DIR}/find_service_by_port.py ${NAMESPACE} 5000 TCP")"
echo "[11/12] WebUI service: ${WEBUI_SVC}"

echo "[11/12] Local: stage create_free5gc_UE.sh and inject params"
if [ ! -f "$UE_SCRIPT" ]; then
  echo "ERROR: UE script not found: $UE_SCRIPT"
  exit 1
fi
run_remote "mkdir -p ${UE_STAGING_DIR}"
scp -i "$SSH_KEY" "$UE_SCRIPT" "${REMOTE_HOST}:${UE_STAGING_DIR}"

REMOTE_UE_SCRIPT="${UE_STAGING_DIR}create_free5gc_UE.sh"
run_remote "sed -i 's|^NAMESPACE=.*|NAMESPACE=\"${NAMESPACE}\"|' ${REMOTE_UE_SCRIPT}"
run_remote "sed -i 's|^WEBUI_SVC=.*|WEBUI_SVC=\"${WEBUI_SVC}\"|' ${REMOTE_UE_SCRIPT}"
run_remote "sed -i 's|^START_IMSI=.*|START_IMSI=\"${UE_START_IMSI}\"|' ${REMOTE_UE_SCRIPT}"
run_remote "sed -i 's|^END_IMSI=.*|END_IMSI=\"${UE_END_IMSI}\"|' ${REMOTE_UE_SCRIPT}"
run_remote "chmod +x ${REMOTE_UE_SCRIPT}"
run_remote "grep -n '^NAMESPACE=\\|^WEBUI_SVC=\\|^START_IMSI=\\|^END_IMSI=' ${REMOTE_UE_SCRIPT}"

echo "[12/12] Remote: execute create_free5gc_UE.sh"
run_remote "${REMOTE_UE_SCRIPT}"

echo "Done."
echo "UE subscribers created: ${UE_START_IMSI} .. ${UE_END_IMSI}."
echo "  (deploy_newtar.sh replaces them with ${UE_START_IMSI} .. ${NEWTAR_UE_END_IMSI} in the v4.2.2 shape)"
echo "PacketRusher pod: ${PR_POD_NAME}. To run registration:"
echo "  kubectl exec -it -n ${PR_POD_NAMESPACE} ${PR_POD_NAME} -- bash"
echo "  cd ${PR_POD_PATH} && ./entry_free5gc.sh"
echo "To switch the NFs to a custom image: scp the tar to ~ on the node, then there:"
echo "  ./deploy_newtar.sh <image.tar>"
echo "Or the load balancer version, 2 AMF + 3 UDM + 2 UDR (tars already in ~):"   # [LB 1228]
echo "  ./deploy_LB.sh"
echo "Then set GOMAXPROCS / gctrace (also restarts every NF and checks it):"
echo "  ./Update_opengctrace_Max128_GCon.sh      (or ./Update_opengctrace_Max12832_GCon.sh)"
