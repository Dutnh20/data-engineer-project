#!/usr/bin/env bash
# Local EDAI-2 cluster on Docker Desktop (WSL2): k3d + k3s 1.37, gVisor, RTX GPU through CDI.
# Usage: infra/local/cluster.sh up|down   (kubectl context: k3d-edai; the default context is left unchanged)
set -euo pipefail
cd "$(dirname "$0")"
IMAGE=edai/k3s-node:v1.37.3-k3s1

case "${1:-}" in
  up)
    docker build -t "$IMAGE" k3s-node
    k3d cluster create edai --image "$IMAGE" --gpus all --servers 1 --agents 0 \
      --k3s-arg "--disable=traefik@server:0" \
      --kubeconfig-update-default --kubeconfig-switch-context=false --wait --timeout 300s
    kubectl --context k3d-edai -n kube-system rollout status ds/nvidia-device-plugin-daemonset --timeout=180s
    ;;
  down)
    k3d cluster delete edai
    ;;
  *)
    echo "usage: $0 up|down" >&2
    exit 2
    ;;
esac
