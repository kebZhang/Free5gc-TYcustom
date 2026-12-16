#!/usr/bin/env bash
# bash build_5gc_autoscaler.sh <tag>
#
# Builds everything with one command: the NF image (build.sh) and the autoscaler
# controller image (build_autoscaler.sh), both with the same tag.
#
#   bash build_5gc_autoscaler.sh NF1HTTP_alllog_autoscaler_1216v1
#     Build/free5gc-custom-v4.2.2-NF1HTTP_alllog_autoscaler_1216v1.tar
#     Build/free5gc-autoscaler-NF1HTTP_alllog_autoscaler_1216v1.tar
set -euo pipefail

TAG="${1:?usage: bash build_5gc_autoscaler.sh <tag>   e.g. bash build_5gc_autoscaler.sh NF1HTTP_alllog_autoscaler_1216v1}"
BUILD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# The controller first: it is small, so a mistake shows up early.
bash "$BUILD_DIR/build_autoscaler.sh" "$TAG"
bash "$BUILD_DIR/build.sh" "$TAG"

echo
echo "Done. Copy both to the node:"
ls -lh "$BUILD_DIR/free5gc-custom-v4.2.2-$TAG.tar" "$BUILD_DIR/free5gc-autoscaler-$TAG.tar"
