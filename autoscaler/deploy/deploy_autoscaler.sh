#!/bin/bash
set -euo pipefail

# ============================================================
# Deploy the autoscaler controller from an image tar.
#
# Usage (ON the k8s node):
#   ~/autoscaler/deploy_autoscaler.sh ~/free5gc-autoscaler-<tag>.tar
#
# The tar comes from Free5gc-TYcustom/Build/build_autoscaler.sh. The NFs must run
# an image that has the agent (built after [AS 1216]). Settings: autoscaler.yaml
# next to this script; change them later with ./apply_config.sh.
# ============================================================
if [ "$#" -ne 1 ] || [ ! -f "$1" ]; then
  echo "Usage: $0 <free5gc-autoscaler-....tar>"
  exit 1
fi
TAR="$(realpath "$1")"
cd "$(dirname "${BASH_SOURCE[0]}")"

REF="$(tar -xOf "$TAR" manifest.json | python3 -c 'import json, sys; print(json.load(sys.stdin)[0]["RepoTags"][0])')"
RUNTIME="$(kubectl get nodes -o jsonpath='{.items[0].status.nodeInfo.containerRuntimeVersion}')"
echo "Load ${REF} into ${RUNTIME}"
case "$RUNTIME" in
  docker://*)
    DOCKER=(docker)
    docker info >/dev/null 2>&1 || DOCKER=(sudo docker)
    "${DOCKER[@]}" load -i "$TAR"
    ;;
  containerd://*)
    sudo ctr -n k8s.io images import "$TAR"
    ;;
  *)
    echo "ERROR: unsupported container runtime: ${RUNTIME}"
    exit 1
    ;;
esac
echo "$REF" > image.txt
./apply_config.sh
