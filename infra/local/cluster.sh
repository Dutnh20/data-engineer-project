#!/usr/bin/env bash
# Local EDAI-2 cluster on Docker Desktop (WSL2): k3d + k3s 1.37, gVisor, RTX GPU through CDI.
# Usage: infra/local/cluster.sh up|base|link|ml|kagent|down   (kubectl context: k3d-edai; the default context is left unchanged)
set -euo pipefail
cd "$(dirname "$0")"
IMAGE=edai/k3s-node:v1.37.3-k3s1
VAULT_INIT=${VAULT_INIT:-$HOME/.edai/vault-local-init.json} # root token + unseal key, outside the repo

REPO=$(cd ../.. && (pwd -W 2>/dev/null || pwd)) # Windows path for docker -v under Git Bash

# Run a command in the tools container (helm, kubectl, kagent, envsubst) against the cluster; the repo is at /src.
tools() {
  k3d kubeconfig get edai | sed 's#server: https://.*#server: https://k3d-edai-serverlb:6443#' |
    MSYS_NO_PATHCONV=1 docker run --rm -i --network k3d-edai -v "$REPO:/src" -w /src -e EDAI_TARGET=local \
      edai/local-tools:dev sh -c 'mkdir -p /root/.kube && cat > /root/.kube/config && "$@"' sh "$@"
}
vault_exec() { kubectl --context k3d-edai -n vault exec -i vault-0 -- "$@"; }
vault_status() { vault_exec vault status -format=json 2>/dev/null || true; } # exit 2 = sealed, still valid JSON
json_field() { # first item if the field is a list (unseal_keys_b64); Windows python ends lines with CRLF
  python -c 'import json, sys; v = json.load(open(sys.argv[1]))[sys.argv[2]]; print(v[0] if isinstance(v, list) else v)' \
    "$VAULT_INIT" "$1" | tr -d '\r'
}
# Vault command with the root token on stdin (never on a command line or in output); the rest of stdin follows it.
vault_root() { { json_field root_token; cat; } | vault_exec sh -c "read -r VAULT_TOKEN && export VAULT_TOKEN && $1"; }

# Pods reach the Compose MinIO and feast-pg (the T17-T21 data) as minio.data.svc:9000 and postgres.data.svc:5432:
# the containers join the k3d network and a selector-less Service + EndpointSlice points at their IP there.
# Docker can hand out a new IP when a container is recreated: re-run `cluster.sh link` then.
link_data() {
  local spec svc port container ip
  for spec in minio:9000:edai-synthetic-minio-1 postgres:5432:edai-synthetic-feast-pg-1; do
    IFS=: read -r svc port container <<<"$spec"
    docker network connect k3d-edai "$container" 2>/dev/null || true # already connected
    ip=$(docker inspect -f '{{with index .NetworkSettings.Networks "k3d-edai"}}{{.IPAddress}}{{end}}' "$container")
    [[ -n $ip ]] || { echo "$container is not on the k3d-edai network" >&2; exit 1; }
    kubectl --context k3d-edai apply -f - <<EOF
apiVersion: v1
kind: Service
metadata: {name: $svc, namespace: data}
spec:
  ports: [{name: tcp, port: $port, targetPort: $port}]
---
apiVersion: discovery.k8s.io/v1
kind: EndpointSlice
metadata:
  name: $svc-compose
  namespace: data
  labels: {kubernetes.io/service-name: $svc}
addressType: IPv4
ports: [{name: tcp, port: $port}]
endpoints: [{addresses: ["$ip"]}]
EOF
  done
}

case "${1:-}" in
  up)
    docker build -t "$IMAGE" k3s-node
    k3d cluster create edai --image "$IMAGE" --gpus all --servers 1 --agents 0 \
      --k3s-arg "--disable=traefik@server:0" \
      --kubeconfig-update-default --kubeconfig-switch-context=false --wait --timeout 300s
    kubectl --context k3d-edai -n kube-system rollout status ds/nvidia-device-plugin-daemonset --timeout=180s
    ;;
  base)
    # T07: Vault in the cluster (stands in for the ops VM of T05, same Kubernetes auth and policy as the Ansible role),
    # then infra/helm/install.sh base: ESO + ClusterSecretStore, cert-manager + local CA, monitoring, NGINX.
    # Re-run after `k3d cluster start edai`: Vault comes back sealed and this unseals it.
    docker build -q -t edai/local-tools:dev tools >/dev/null
    tools helm upgrade --install vault vault --repo https://helm.releases.hashicorp.com --version 0.35.0 \
      -n vault --create-namespace -f infra/local/values/vault.yaml
    until vault_status | grep -q '"initialized"'; do sleep 3; done
    if vault_status | grep -q '"initialized": false'; then
      mkdir -p "$(dirname "$VAULT_INIT")"
      (umask 077 && vault_exec vault operator init -key-shares=1 -key-threshold=1 -format=json > "$VAULT_INIT")
    fi
    if vault_status | grep -q '"sealed": true'; then
      json_field unseal_keys_b64 | vault_exec sh -c 'read -r k && vault operator unseal "$k" >/dev/null'
    fi
    vault_root 'vault secrets list | grep -q ^secret/ || vault secrets enable -path=secret kv-v2' </dev/null
    vault_root 'vault policy write external-secrets -' < ../ansible/roles/vault/files/external-secrets.hcl
    # In-cluster Vault reviews ESO tokens with its own ServiceAccount (chart: authDelegator).
    vault_root 'vault auth list | grep -q ^kubernetes/ || vault auth enable kubernetes
      vault write auth/kubernetes/config kubernetes_host=https://kubernetes.default.svc
      vault write auth/kubernetes/role/external-secrets bound_service_account_names=external-secrets \
        bound_service_account_namespaces=external-secrets policies=external-secrets ttl=1h' </dev/null
    # Grafana admin password: generated inside the pod once, never printed (read it from secret monitoring/grafana-admin).
    vault_root 'vault kv get secret/edai/grafana >/dev/null 2>&1 || vault kv put secret/edai/grafana admin-user=admin \
      admin-password="$(head -c 18 /dev/urandom | base64 | tr -d /+=)" >/dev/null' </dev/null
    # The single node stands in for the cloud "serving" pool that NGINX is pinned to.
    kubectl --context k3d-edai label node --all pool=serving --overwrite >/dev/null
    tools bash infra/helm/install.sh base
    ;;
  link)
    link_data
    ;;
  ml)
    # T22: MLflow on the Compose Postgres (role + database mlflow) and MinIO (user mlflow, bucket mlflow only).
    # Passwords are generated once and kept in Vault secret/edai/mlflow; they stay in shell variables, never printed.
    # T23: Kubeflow Pipelines comes with install.sh ml (its own MySQL + SeaweedFS in namespace kubeflow).
    docker build -q -t edai/local-tools:dev tools >/dev/null
    link_data
    if vault_root 'vault kv get secret/edai/mlflow >/dev/null 2>&1' </dev/null; then
      db_pw=$(vault_root 'vault kv get -field=db-password secret/edai/mlflow' </dev/null | tr -d '\r')
      s3_pw=$(vault_root 'vault kv get -field=s3-secret-key secret/edai/mlflow' </dev/null | tr -d '\r')
    else
      db_pw=$(openssl rand -hex 24) s3_pw=$(openssl rand -hex 24)
      printf '{"db-username":"mlflow","db-password":"%s","s3-access-key":"mlflow","s3-secret-key":"%s"}' \
        "$db_pw" "$s3_pw" | vault_root 'vault kv put secret/edai/mlflow - >/dev/null'
    fi
    docker exec -i edai-synthetic-feast-pg-1 psql -q -U feast -d feast -v ON_ERROR_STOP=1 >/dev/null <<EOF
SELECT 'CREATE ROLE mlflow LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'mlflow')\gexec
ALTER ROLE mlflow PASSWORD '$db_pw';
SELECT 'CREATE DATABASE mlflow OWNER mlflow' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'mlflow')\gexec
EOF
    printf '%s\n' "$s3_pw" | MSYS_NO_PATHCONV=1 docker exec -i edai-synthetic-minio-1 sh -c '
      set -e
      read -r secret
      mc alias set edai http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
      trap "mc alias remove edai >/dev/null" EXIT
      mc mb --ignore-existing edai/mlflow >/dev/null
      mc admin user add edai mlflow "$secret" >/dev/null
      echo "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:*\"],
        \"Resource\":[\"arn:aws:s3:::mlflow\",\"arn:aws:s3:::mlflow/*\"]}]}" > /tmp/mlflow-rw.json
      mc admin policy create edai mlflow-rw /tmp/mlflow-rw.json >/dev/null
      rm -f /tmp/mlflow-rw.json
      case "$(mc admin user info edai mlflow)" in # the MinIO image has no grep
        *mlflow-rw*) ;;
        *) mc admin policy attach edai mlflow-rw --user mlflow >/dev/null ;;
      esac'
    tools bash infra/helm/install.sh ml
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
    echo "usage: $0 up|base|link|ml|kagent|down" >&2
    exit 2
    ;;
esac
