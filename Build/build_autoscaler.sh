#!/usr/bin/env bash
# bash build_autoscaler.sh <tag>
#
#   bash build_autoscaler.sh 1216v1
#     builds image  free5gc-autoscaler:1216v1
#     saves it to   Build/free5gc-autoscaler-1216v1.tar
#
# Then on the node: ~/autoscaler/deploy_autoscaler.sh <that tar>
set -euo pipefail

TAG="${1:?usage: bash build_autoscaler.sh <tag>   e.g. bash build_autoscaler.sh 1216v1}"

BUILD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
IMAGE="free5gc-autoscaler:$TAG"
TAR="$BUILD_DIR/free5gc-autoscaler-$TAG.tar"

cd "$(dirname "$BUILD_DIR")"
docker build -f "$BUILD_DIR/Dockerfile.autoscaler" -t "$IMAGE" .
docker save "$IMAGE" -o "$TAR"

echo "image: $IMAGE"
echo "tar:   $TAR"
