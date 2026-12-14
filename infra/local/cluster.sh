#!/usr/bin/env bash
# Local EDAI-2 cluster on Docker Desktop (WSL2): k3d + k3s 1.37, gVisor, RTX GPU through CDI.
# Usage: infra/local/cluster.sh up|kagent|down   (kubectl context: k3d-edai; the default context is left unchanged)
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
  kagent)
    # kagent 1.x + Agent Substrate as Helm releases, bundled Postgres, WorkerPool kagent-default on gVisor.
    # shortcut: default ModelConfig uses the host's Ollama (it ignores the key) until the LLM gateway exists.
    docker build -t edai/local-tools:dev tools
    k3d kubeconfig get edai | sed 's#server: https://.*#server: https://k3d-edai-serverlb:6443#' |
      docker run --rm -i --network k3d-edai -e OLLAMA_API_KEY=unused-placeholder edai/local-tools:dev \
        sh -c 'mkdir -p /root/.kube && cat > /root/.kube/config && cd /tmp && kagent install --provider Ollama'
    # 8k context keeps qwen3:4b fully in the 8 GB VRAM; the 64k default spills to CPU (~4x slower).
    kubectl --context k3d-edai -n kagent patch modelconfig default-model-config --type merge \
      -p '{"spec":{"model":"qwen3:4b","ollama":{"options":{"num_ctx":"8192"}}}}'
    ;;
  down)
    k3d cluster delete edai
    ;;
  *)
    echo "usage: $0 up|kagent|down" >&2
    exit 2
    ;;
esac
