#!/usr/bin/env bash
# Local EDAI-2 cluster on Docker Desktop (WSL2): k3d + k3s 1.37, gVisor, RTX GPU through CDI.
# Usage: infra/local/cluster.sh up|base|link|observability|ml|train|serve|drift|mesh|mcp|routes|domain|llm|lora|llm-ab|llm-bench|kagent|agents|registry|obs-check|trace-check|sandbox-check|scale-check|golden|ab|a2a-check|fleet-check|chaos|jenkins|langfuse|stream|rag-eval|down   (kubectl context: k3d-edai; default context unchanged)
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

# Images go into k3d with `-m direct`: the default mode first writes the whole image as a tar file on the Docker disk.

# Pods reach the Compose MinIO and feast-pg (the T17-T21 data) as minio.data.svc:9000 and postgres.data.svc:5432:
# the containers join the k3d network and a selector-less Service + EndpointSlice points at their IP there.
# Docker can hand out a new IP when a container is recreated: re-run `cluster.sh link` then.
minio_user() { # bucket, user, policy, actions on that bucket (JSON items); the user's secret on stdin, never printed
  MSYS_NO_PATHCONV=1 docker exec -i edai-synthetic-minio-1 sh -c '
    set -e
    read -r secret
    mc alias set edai http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
    trap "mc alias remove edai >/dev/null" EXIT
    mc mb --ignore-existing "edai/$1" >/dev/null
    mc admin user add edai "$2" "$secret" >/dev/null
    printf "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[%s],\"Resource\":[%s]}]}" \
      "$4" "\"arn:aws:s3:::$1\",\"arn:aws:s3:::$1/*\"" > /tmp/policy.json
    mc admin policy create edai "$3" /tmp/policy.json >/dev/null
    rm -f /tmp/policy.json
    case "$(mc admin user info edai "$2")" in # the MinIO image has no grep
      *"$3"*) ;;
      *) mc admin policy attach edai "$3" --user "$2" >/dev/null ;;
    esac' sh "$@"
}

link_data() { # [service:port:container ...], default MinIO and feast-pg
  local spec svc port container ip specs=("$@")
  (( ${#specs[@]} )) || specs=(minio:9000:edai-synthetic-minio-1 postgres:5432:edai-synthetic-feast-pg-1)
  for spec in "${specs[@]}"; do
    IFS=: read -r svc port container <<<"$spec"
    # The aliases are for the Airflow tasks that run on this network (DAG edai_drift). The second one is the name inside
    # the cluster: MLflow answers a download with a presigned MinIO URL, and its signature covers the host name.
    docker network connect --alias "$svc" --alias "$svc.data.svc.cluster.local" k3d-edai "$container" 2>/dev/null || true # already connected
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
      --k3s-arg "--disable=traefik@server:0" --port "127.0.0.1:443:443@loadbalancer" \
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
  observability)
    # T09 + T10: logs (ECK, Fluent Bit) and traces (OTel Collector, Jaeger). About 2.5 GB of RAM in the VM. Passwords of the
    # Elasticsearch users are generated once into Vault secret/edai/elastic and never printed.
    docker build -q -t edai/local-tools:dev tools >/dev/null
    if ! vault_root 'vault kv get secret/edai/elastic >/dev/null 2>&1' </dev/null; then
      printf '{"fluent-bit":"%s","jaeger":"%s","kibana-viewer":"%s"}' \
        "$(openssl rand -hex 24)" "$(openssl rand -hex 24)" "$(openssl rand -hex 24)" |
        vault_root 'vault kv put secret/edai/elastic - >/dev/null'
    fi
    tools bash infra/helm/install.sh observability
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
    printf '%s\n' "$s3_pw" | minio_user mlflow mlflow mlflow-rw '"s3:*"'
    # T24: the KFP load step reads Gold (DP3 features, fact_orders) with a read-only key, secret/edai/ml-training.
    if vault_root 'vault kv get secret/edai/ml-training >/dev/null 2>&1' </dev/null; then
      train_pw=$(vault_root 'vault kv get -field=s3-secret-key secret/edai/ml-training' </dev/null | tr -d '\r')
    else
      train_pw=$(openssl rand -hex 24)
      printf '{"s3-access-key":"ml-training","s3-secret-key":"%s"}' "$train_pw" |
        vault_root 'vault kv put secret/edai/ml-training - >/dev/null'
    fi
    printf '%s\n' "$train_pw" |
      minio_user gold ml-training ml-training-ro '"s3:GetObject","s3:ListBucket","s3:GetBucketLocation"'
    # The same key writes ml-data: the DVC versions of the training frame and the shards of a distributed training.
    printf '%s\n' "$train_pw" | minio_user ml-data ml-training ml-data-rw \
      '"s3:GetObject","s3:PutObject","s3:DeleteObject","s3:ListBucket","s3:GetBucketLocation"'
    tools bash infra/helm/install.sh ml
    kubectl --context k3d-edai apply -f k8s/airflow-access.yaml
    ;;
  train)
    # T24: image edai/ml (on edai/feature-repo, so it carries the same Feast definitions) into k3d, then compile and run
    # the KFP pipeline purchase-propensity-training from a pod; extra args go to `submit` (e.g. --feat-version).
    docker build -q -t edai/feature-repo:dev ../../feature_repo >/dev/null
    docker build -q -t edai/ml:dev ../../ml >/dev/null
    k3d image import -m direct edai/ml:dev -c edai
    MSYS_NO_PATHCONV=1 kubectl --context k3d-edai -n kubeflow run "train-submit-$(date +%s)" --rm -i --restart=Never \
      --quiet --image=edai/ml:dev --image-pull-policy=Never --command -- \
      python -m ml.pipelines.purchase_propensity submit "${@:2}"
    ;;
  serve)
    # T26: model-inside-image. A pod with edai/ml (loaded by `train`) downloads the MLflow model version that holds the
    # alias (default production; a version number works too) and streams it out as tar. The predictor image is tagged with
    # that registry version, loaded into k3d, and the InferenceService is applied with that tag.
    alias=${2:-production} pod="model-fetch-$(date +%s)" model=../../ml/serving/model
    k() { MSYS_NO_PATHCONV=1 kubectl --context k3d-edai -n kubeflow "$@"; }
    k run "$pod" --restart=Never --image=edai/ml:dev --image-pull-policy=Never \
      --env=MLFLOW_TRACKING_URI=http://mlflow.ml.svc.cluster.local --command -- sleep 600 >/dev/null
    trap 'k delete pod "$pod" --wait=false >/dev/null' EXIT
    k wait --for=condition=Ready "pod/$pod" --timeout=2m >/dev/null
    fetch='import sys, mlflow; name, alias = sys.argv[1:]; '
    fetch+='v = alias if alias.isdigit() else mlflow.MlflowClient().get_model_version_by_alias(name, alias).version; '
    fetch+='mlflow.artifacts.download_artifacts(f"models:/{name}/{v}", dst_path="/tmp/model"); print(v)'
    version=$(k exec "$pod" -- python -c "$fetch" purchase-propensity "$alias" | tr -d '\r')
    [[ $version =~ ^[0-9]+$ ]] || { echo "no model version for alias $alias" >&2; exit 1; }
    rm -rf "$model" && mkdir -p "$model"
    k exec "$pod" -- tar -C /tmp/model -cf - . | tar -C "$model" -xf -
    # Tag = version plus content: a rebuilt predictor with the same model must roll out too.
    docker build -q -t edai/purchase-model:dev --build-arg MODEL_VERSION="$version" ../../ml/serving >/dev/null
    image="edai/purchase-model:v$version-$(docker image inspect -f '{{.Id}}' edai/purchase-model:dev | cut -c8-19)"
    docker tag edai/purchase-model:dev "$image"
    k3d image import -m direct "$image" -c edai
    if [[ ${3:-} == --image-only ]]; then echo "$image"; exit 0; fi # for an A/B test: jenkins/model-ab.sh start <image> <percent>
    sed "s#edai/purchase-model:MODEL_VERSION#$image#" ../k8s/ml/purchase-propensity-isvc.yaml |
      kubectl --context k3d-edai apply -f -
    kubectl --context k3d-edai -n kserve-models wait --for=condition=Ready isvc/purchase-propensity --timeout=5m
    # On update the isvc stays Ready on the old pods: wait for the controller to set the new image, then the rollout.
    kubectl --context k3d-edai -n kserve-models wait deploy/purchase-propensity-predictor --timeout=2m \
      --for=jsonpath='{.spec.template.spec.containers[0].image}'="$image"
    kubectl --context k3d-edai -n kserve-models rollout status deploy/purchase-propensity-predictor --timeout=5m
    echo "purchase-propensity: model version $version (alias $alias) served"
    ;;
  drift)
    # drift-api with the drift profile of the production model, then Knative Eventing: KServe logger -> broker -> drift-api.
    # Needs `ml`, `serve`, the KEDA of `agents` and the image edai/ml:dev that `train` loads.
    docker build -q -t edai/local-tools:dev tools >/dev/null
    version=$(tools bash jenkins/drift-fetch.sh edai/ml:dev | tr -d '\r')
    docker build -q -t edai/drift-api:dev -f ../../services/drift-api/Dockerfile --build-arg MODEL_VERSION="$version" ../../services >/dev/null
    tag="v$version-$(docker image inspect -f '{{.Id}}' edai/drift-api:dev | cut -c8-19)"
    docker tag edai/drift-api:dev "edai/drift-api:$tag"
    k3d image import -m direct "edai/drift-api:$tag" -c edai >/dev/null
    tools helm upgrade --install drift-api helm/mcp-server -n mcp -f helm/mcp-server/values/drift-api.yaml \
      --set image.tag="$tag" --atomic --wait --timeout 5m "${@:2}"
    tools bash infra/helm/install.sh eventing
    tools bash jenkins/drift-smoke.sh "$version"
    ;;
  mesh)
    # Istio ambient between ml-mcp and the model: only ml-mcp may call it, and a second version can take a share of the
    # requests (jenkins/model-ab.sh). Needs `ml`, `serve`; run `mcp` afterwards so that ml-mcp joins the mesh.
    docker build -q -t edai/local-tools:dev tools >/dev/null
    tools bash infra/helm/install.sh mesh
    ;;
  mcp)
    # T39 + T47: the 4 MCP servers as releases of helm/mcp-server in namespace mcp, extra args go to every `helm upgrade`
    # (e.g. --set replicas=1). They read Feast as Postgres role feast_reader (SELECT only); its password is generated
    # once, kept in Vault secret/edai/feast-reader and never printed. Hex, because the SQL registry URL embeds it.
    docker build -q -t edai/local-tools:dev tools >/dev/null
    link_data
    if vault_root 'vault kv get secret/edai/feast-reader >/dev/null 2>&1' </dev/null; then
      pg_pw=$(vault_root 'vault kv get -field=pg-password secret/edai/feast-reader' </dev/null | tr -d '\r')
    else
      pg_pw=$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')
      printf '{"pg-user":"feast_reader","pg-password":"%s"}' "$pg_pw" |
        vault_root 'vault kv put secret/edai/feast-reader - >/dev/null'
    fi
    docker exec -i edai-synthetic-feast-pg-1 psql -q -U feast -d feast -v ON_ERROR_STOP=1 >/dev/null <<EOF
SELECT 'CREATE ROLE feast_reader LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'feast_reader')\gexec
ALTER ROLE feast_reader PASSWORD '$pg_pw';
GRANT CONNECT ON DATABASE feast TO feast_reader;
GRANT USAGE ON SCHEMA public TO feast_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO feast_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE feast IN SCHEMA public GRANT SELECT ON TABLES TO feast_reader;
EOF
    kubectl --context k3d-edai apply -f ../k8s/base/namespaces.yaml >/dev/null
    docker build -q -t edai/feature-repo:dev ../../feature_repo >/dev/null
    docker build -q -t edai/rag-tasks:dev -f ../../pipelines/rag/Dockerfile ../../pipelines >/dev/null
    for svc in feature-mcp rag-mcp ml-mcp a2a-delegate; do
      docker build -q -t "edai/$svc:dev" -f "../../services/$svc/Dockerfile" ../../services >/dev/null
      tag=sha-$(docker image inspect -f '{{.Id}}' "edai/$svc:dev" | cut -c8-19) # changes only when the image does
      docker tag "edai/$svc:dev" "edai/$svc:$tag"
      k3d image import -m direct "edai/$svc:$tag" -c edai >/dev/null
      tools helm upgrade --install "$svc" helm/mcp-server -n mcp -f "helm/mcp-server/values/$svc.yaml" \
        --set image.tag="$tag" --atomic --wait --timeout 5m "${@:2}"
    done
    # T43: one gateway API key per agent identity, generated once into Vault (never printed), then the MCP gateway.
    if ! vault_root 'vault kv get secret/edai/mcp-agent-keys >/dev/null 2>&1' </dev/null; then
      keys=
      for agent in data-agent ml-rag-agent coordinator; do
        keys+="\"$agent\":{\"key\":\"$(openssl rand -hex 24)\",\"metadata\":{\"agent\":\"$agent\"}},"
      done
      printf '{%s}' "${keys%,}" | vault_root 'vault kv put secret/edai/mcp-agent-keys - >/dev/null'
    fi
    tools bash infra/helm/install.sh mcp
    ;;
  routes)
    # T08 + T42: HTTPS routes through NGINX on https://<name>.edai.localhost (browsers and curl resolve *.localhost to
    # this machine), certificates from the local CA. Basic-auth password and Web API key are generated once into Vault
    # (secret/edai/ingress, secret/edai/web-api-keys) and never printed.
    domain=${EDAI_DOMAIN:-edai.localhost}
    docker build -q -t edai/local-tools:dev tools >/dev/null
    if [[ -z $(docker port k3d-edai-serverlb 443 2>/dev/null) ]]; then # clusters created before T08
      k3d cluster edit edai --port-add "127.0.0.1:443:443@loadbalancer"
      k3d kubeconfig merge edai --kubeconfig-merge-default --kubeconfig-switch-context=false >/dev/null
    fi
    if ! vault_root 'vault kv get secret/edai/ingress >/dev/null 2>&1' </dev/null; then
      pw=$(openssl rand -hex 16)
      printf '{"username":"admin","password":"%s","htpasswd":"admin:%s"}' "$pw" \
        "$(printf '%s\n' "$pw" | openssl passwd -6 -stdin)" | vault_root 'vault kv put secret/edai/ingress - >/dev/null'
    fi
    if ! vault_root 'vault kv get secret/edai/web-api-keys >/dev/null 2>&1' </dev/null; then
      printf '{"web-client":"%s"}' "$(openssl rand -hex 24)" | vault_root 'vault kv put secret/edai/web-api-keys - >/dev/null'
    fi
    tools env EDAI_DOMAIN="$domain" bash infra/helm/install.sh routes
    kubectl --context k3d-edai -n monitoring wait --for=condition=Ready certificate/grafana-tls --timeout=2m
    kubectl --context k3d-edai -n mcp wait --for=condition=Ready certificate/api-tls --timeout=2m
    kubectl --context k3d-edai -n kagent wait --for=condition=Ready certificate/agents-tls --timeout=2m
    kubectl --context k3d-edai -n agentregistry wait --for=condition=Ready certificate/registry-tls --timeout=2m
    kubectl --context k3d-edai -n logging wait --for=condition=Ready certificate/kibana-tls --timeout=2m
    kubectl --context k3d-edai -n tracing wait --for=condition=Ready certificate/jaeger-tls --timeout=2m
    # The CA certificate (public) for curl --cacert or to trust it in the OS/browser.
    kubectl --context k3d-edai -n cert-manager get secret edai-local-ca -o jsonpath='{.data.ca\.crt}' | base64 -d \
      > "$(dirname "$VAULT_INIT")/edai-local-ca.crt"
    ;;
  domain)
    # T01 (R43): the same routes on a public DuckDNS domain with a Let's Encrypt wildcard certificate, next to *.edai.localhost.
    #   cluster.sh domain <name>.duckdns.org      needs ~/.edai/secrets/duckdns_token; the domain's IP on DuckDNS is 127.0.0.1
    # DNS-01, so nothing has to be reachable from the internet. No email is sent. ACME_SERVER=letsencrypt_test for a dry run.
    # shortcut: no automatic renewal, re-run within 90 days (acme.sh skips a certificate that is not due yet).
    domain=${2:?usage: cluster.sh domain <name>.duckdns.org}
    server=${ACME_SERVER:-letsencrypt}
    acme=$HOME/.edai/acme-$server
    mkdir -p "$acme"
    DuckDNS_Token=$(tr -d '\r\n' < "$HOME/.edai/secrets/duckdns_token")
    export DuckDNS_Token
    rc=0
    MSYS_NO_PATHCONV=1 docker run --rm -e DuckDNS_Token -v "$(cygpath -m "$acme" 2>/dev/null || echo "$acme"):/acme.sh" \
      neilpang/acme.sh:3.1.1 --issue --server "$server" --dns dns_duckdns -d "*.$domain" --keylength ec-256 \
      --key-file /acme.sh/tls.key --fullchain-file /acme.sh/tls.crt 2>&1 |
      sed "s/$DuckDNS_Token/****/g" || rc=$?
    unset DuckDNS_Token
    [[ $rc == 0 || $rc == 2 ]] || exit "$rc" # 2 = not due for renewal
    [[ $server == letsencrypt ]] || exit 0
    routes=$(sed -e "s/\${EDAI_DOMAIN}/$domain/" -e '/^    cert-manager:/d' -e '/cluster-issuer:/d' \
      -e 's/^    secret: .*-tls$/    secret: public-tls/' -e '/^metadata:/{n;s/$/-public/}' ../k8s/ingress/virtualservers.yaml)
    for ns in $(sed -n 's/^  namespace: //p' <<<"$routes" | sort -u); do
      kubectl create secret tls public-tls -n "$ns" --cert="$acme/tls.crt" --key="$acme/tls.key" \
        --dry-run=client -o yaml | kubectl --context k3d-edai apply -f -
    done
    kubectl --context k3d-edai apply -f - <<<"$routes"
    ;;
  llm)
    # T27: LLM serving on the local GPU, llm-d router (EPP + Envoy) -> vLLM (Qwen3-4B FP8). RAM is tight: scale KFP
    # and MCP to 0 first (see docs/edai2/llm_platform.md).
    docker build -q -t edai/local-tools:dev tools >/dev/null
    tools bash infra/helm/install.sh llm-serve
    # T29: one LLM gateway API key per client, generated once into Vault (never printed), then gateway + global ModelConfig.
    if ! vault_root 'vault kv get secret/edai/llm-api-keys >/dev/null 2>&1' </dev/null; then
      keys=
      for client in kagent abeval bench; do
        keys+="\"$client\":{\"key\":\"$(openssl rand -hex 24)\",\"metadata\":{\"client\":\"$client\"}},"
      done
      printf '{%s}' "${keys%,}" | vault_root 'vault kv put secret/edai/llm-api-keys - >/dev/null'
    fi
    tools bash infra/helm/install.sh llm
    ;;
  lora)
    # T30: QLoRA edai-sql-v1/v2 on the local GPU (k8s/train-lora.yaml), adapters to MinIO s3://llm/adapters/<name>/.
    # MinIO user llm may only touch bucket llm; its key is generated once into Vault secret/edai/llm-s3, never printed.
    # vLLM is scaled to 0 while training (one GPU) and back to 1 afterwards, also when the Job fails.
    link_data
    if vault_root 'vault kv get secret/edai/llm-s3 >/dev/null 2>&1' </dev/null; then
      s3_pw=$(vault_root 'vault kv get -field=AWS_SECRET_ACCESS_KEY secret/edai/llm-s3' </dev/null | tr -d '\r')
    else
      s3_pw=$(openssl rand -hex 24)
      printf '{"AWS_ACCESS_KEY_ID":"llm","AWS_SECRET_ACCESS_KEY":"%s"}' "$s3_pw" |
        vault_root 'vault kv put secret/edai/llm-s3 - >/dev/null'
    fi
    printf '%s\n' "$s3_pw" | minio_user llm llm llm-rw '"s3:*"'
    k() { kubectl --context k3d-edai -n llm "$@"; }
    k annotate externalsecret llm-s3 force-sync="$(date +%s)" --overwrite >/dev/null
    k wait --for=condition=Ready externalsecret/llm-s3 --timeout=2m
    k create configmap llm-code --from-file=../../llm --dry-run=client -o yaml | k apply -f - >/dev/null
    k delete job llm-train-lora --ignore-not-found --wait
    trap 'k scale deploy/llm-server --replicas=1' EXIT
    k scale deploy/llm-server --replicas=0
    k wait --for=delete pod -l app=llm-server --timeout=3m || true
    k apply -f k8s/train-lora.yaml
    until result=$(k get job llm-train-lora -o jsonpath='{.status.succeeded}{.status.failed}') && [[ -n $result ]]; do
      sleep 30
    done
    k logs job/llm-train-lora -c train | grep -vE 'it/s\]|s/it\]' | tail -40
    [[ $(k get job llm-train-lora -o jsonpath='{.status.succeeded}') == 1 ]]
    ;;
  kagent)
    # kagent 1.x + Agent Substrate as Helm releases, bundled Postgres, WorkerPool kagent-default on gVisor.
    # shortcut: default ModelConfig uses the host's Ollama (it ignores the key) until the LLM gateway exists.
    # Standalone sandboxes (SandboxTemplate, used by the R20 egress check) need a digest-pinned guest image; the chart
    # default is empty, so sandbox preparation fails with "guest images must be pinned by sha256 digest".
    guest=ghcr.io/kagent-dev/kagent/sandbox-guest@sha256:16e84a2285119ce02cc6ba45ea7f68181eb1527335de85477614fb9a6b5ecf03
    docker build -t edai/local-tools:dev tools
    k3d kubeconfig get edai | sed 's#server: https://.*#server: https://k3d-edai-serverlb:6443#' |
      docker run --rm -i --network k3d-edai -e OLLAMA_API_KEY=unused-placeholder -e GUEST=$guest edai/local-tools:dev \
        sh -c 'mkdir -p /root/.kube && cat > /root/.kube/config && cd /tmp && kagent install --provider Ollama &&
          helm upgrade kagent oci://ghcr.io/kagent-dev/kagent/helm/kagent --version 1.0.1 -n kagent --reuse-values \
            --wait --set config.sandboxes.guestImage=$GUEST \
            --set config.telemetry.traces.endpoint=http://otel-collector.tracing.svc.cluster.local:4317 \
            --set config.runtimeDefaults.telemetry.traces.endpoint=http://otel-collector.tracing.svc.cluster.local:4318/v1/traces \
            --set config.runtimeDefaults.telemetry.traces.protocol=http/protobuf'
    # qwen3:4b-instruct is Qwen3-4B-Instruct-2507, the model vLLM will serve (T27); plain qwen3:4b spends ~500 thinking
    # tokens per step. 8k context keeps it fully in the 8 GB VRAM; the 64k default spills to CPU (~4x slower).
    kubectl --context k3d-edai -n kagent patch modelconfig default-model-config --type merge \
      -p '{"spec":{"model":"qwen3:4b-instruct","ollama":{"options":{"num_ctx":"8192","temperature":"0"}}}}'
    ;;
  agents)
    # T48: KEDA + the agents' WorkerPools (needs `cluster.sh kagent` once).
    docker build -q -t edai/local-tools:dev tools >/dev/null
    tools bash infra/helm/install.sh agents
    ;;
  registry)
    # T50: agentregistry as a catalog on the Compose Postgres (role + database agentregistry; password only in Vault
    # secret/edai/agentregistry-db), then publish infra/agentregistry/*.yaml with arctl.
    docker build -q -t edai/local-tools:dev tools >/dev/null
    link_data
    if vault_root 'vault kv get secret/edai/agentregistry-db >/dev/null 2>&1' </dev/null; then
      db_pw=$(vault_root 'vault kv get -field=password secret/edai/agentregistry-db' </dev/null | tr -d '\r')
    else
      db_pw=$(openssl rand -hex 24)
      printf '{"password":"%s","url":"postgres://agentregistry:%s@postgres.data.svc.cluster.local:5432/agentregistry?sslmode=disable"}' \
        "$db_pw" "$db_pw" | vault_root 'vault kv put secret/edai/agentregistry-db - >/dev/null'
    fi
    docker exec -i edai-synthetic-feast-pg-1 psql -q -U feast -d feast -v ON_ERROR_STOP=1 >/dev/null <<EOF
SELECT 'CREATE ROLE agentregistry LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'agentregistry')\gexec
ALTER ROLE agentregistry PASSWORD '$db_pw';
SELECT 'CREATE DATABASE agentregistry OWNER agentregistry' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'agentregistry')\gexec
EOF
    tools bash infra/helm/install.sh registry
    tools bash -ec 'kubectl -n agentregistry port-forward svc/agentregistry 12121:12121 >/dev/null & sleep 3
      for f in mcp-servers data-agent ml-rag-agent coordinator; do arctl apply -f infra/agentregistry/$f.yaml; done
      arctl get mcps; arctl get agents'
    ;;
  obs-check)
    # T09 + T10: logs of every namespace, least privilege of the Elasticsearch users, a test span in Jaeger.
    tools bash loadtest/observability_check.sh
    ;;
  trace-check)
    # T45 + T47 + T60: one coordinator question is one trace with both A2A hops; its ID finds the services' logs.
    tools bash loadtest/trace_check.sh
    ;;
  sandbox-check)
    # R20 (T44): egress from a Substrate sandbox is limited to its EgressPolicy origins.
    tools bash loadtest/sandbox_egress_check.sh
    ;;
  scale-check)
    # R19/R25 (T48): KEDA takes a WorkerPool from 2 to 4 workers and back. Optional argument: the pool.
    tools bash loadtest/worker_pool_scale_check.sh "${@:2}"
    ;;
  golden)
    # T45-T47: golden conversations of an agent: cluster.sh golden data-agent [question set]. Needs the agent's model to be up.
    tools bash loadtest/agent_golden_check.sh "$2" "${3:-}"
    ;;
  llm-ab)
    # T33 (R53): edai-sql-v1 vs v2 through the LLM gateway (virtual model edai-sql, 50/50). Each answer runs read-only on
    # the Compose warehouse edai_dw as role reader (SELECT only); its password is generated once into Vault
    # secret/edai/warehouse-reader, never printed. Per-variant results go to PushGateway (Grafana "LLM telemetry").
    docker compose --project-directory ../.. -p edai-synthetic -f ../../compose.yaml -f ../../compose.warehouse.yaml \
      up -d --wait warehouse >/dev/null
    link_data warehouse:5432:edai-synthetic-warehouse-1
    if vault_root 'vault kv get secret/edai/warehouse-reader >/dev/null 2>&1' </dev/null; then
      dw_pw=$(vault_root 'vault kv get -field=password secret/edai/warehouse-reader' </dev/null | tr -d '\r')
    else
      dw_pw=$(openssl rand -hex 24)
      printf '{"password":"%s","dsn":"postgresql://reader:%s@warehouse.data:5432/edai_dw"}' "$dw_pw" "$dw_pw" |
        vault_root 'vault kv put secret/edai/warehouse-reader - >/dev/null'
    fi
    docker exec -i edai-synthetic-warehouse-1 psql -q -U edai -d edai_dw -v ON_ERROR_STOP=1 >/dev/null <<SQL
SELECT 'CREATE ROLE reader LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'reader')\gexec
ALTER ROLE reader PASSWORD '$dw_pw';
ALTER ROLE reader SET default_transaction_read_only = on;
GRANT CONNECT ON DATABASE edai_dw TO reader;
GRANT USAGE ON SCHEMA public TO reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO reader;
SQL
    k() { kubectl --context k3d-edai -n llm "$@"; }
    k annotate externalsecret llm-clients force-sync="$(date +%s)" --overwrite >/dev/null
    k wait --for=condition=Ready externalsecret/llm-clients --timeout=2m
    k create configmap llm-code --from-file=../../llm --dry-run=client -o yaml | k apply -f - >/dev/null
    k delete job llm-ab-eval --ignore-not-found --wait
    k apply -f k8s/ab-eval.yaml
    until result=$(k get job llm-ab-eval -o jsonpath='{.status.succeeded}{.status.failed}') && [[ -n $result ]]; do
      sleep 15
    done
    k logs job/llm-ab-eval -c eval | tail -40
    [[ $(k get job llm-ab-eval -o jsonpath='{.status.succeeded}') == 1 ]]
    ;;
  llm-bench)
    # T31 (R06): `vllm bench serve` (k8s/bench.yaml) on the optimized server (values/llm-server.yaml), then on the
    # baseline (+ values/llm-server-baseline.yaml), then vLLM goes back to optimized, also on failure. ~30 minutes.
    k() { kubectl --context k3d-edai -n llm "$@"; }
    serve() { tools helm upgrade llm-server helm/llm-server -n llm -f infra/local/values/llm-server.yaml "$@" \
      --wait --timeout 15m >/dev/null; }
    bench() {
      k delete job "llm-bench-$1" --ignore-not-found --wait
      sed "s/\${BENCH_CONFIG}/$1/g" k8s/bench.yaml | k apply -f -
      until result=$(k get job "llm-bench-$1" -o jsonpath='{.status.succeeded}{.status.failed}') && [[ -n $result ]]; do
        sleep 20
      done
      k logs "job/llm-bench-$1" | tail -35
      [[ $(k get job "llm-bench-$1" -o jsonpath='{.status.succeeded}') == 1 ]]
    }
    k create configmap llm-code --from-file=../../llm --dry-run=client -o yaml | k apply -f - >/dev/null
    bench optimized
    trap serve EXIT
    serve -f infra/local/values/llm-server-baseline.yaml || { k logs -l app=llm-server --previous --tail=20; exit 1; }
    bench baseline
    (k logs job/llm-bench-optimized; k logs job/llm-bench-baseline) | (cd ../.. && PYTHONIOENCODING=utf-8 python -m llm.bench_summary)
    ;;
  ab)
    # T62 (R52): A/B of the data agent, 50/50 at the A2A gateway only while it runs (~3 minutes)
    tools bash loadtest/agent_ab_check.sh "${2:-}"
    ;;
  jenkins)
    # T52 (R33-R36): Jenkins + image registry next to the cluster, from the same files as the cloud VM. UI http://localhost:8088,
    # user admin, password in Vault secret/edai/jenkins/admin. Safe to re-run: it renews the Vault AppRole secret and the kubeconfig.
    kubectl --context k3d-edai apply -f ../k8s/ci/jenkins-deployer.yaml -f k8s/vault-ci.yaml
    # The node pulls localhost:5000/* (where Docker pushes) from the registry container; containerd reads this file on each pull.
    MSYS_NO_PATHCONV=1 docker exec -i k3d-edai-server-0 sh -c 'd=/var/lib/rancher/k3s/agent/etc/containerd/certs.d/localhost:5000; mkdir -p "$d" && cat > "$d/hosts.toml"
      printf "mirrors:\n  localhost:5000:\n    endpoint: [http://edai-registry:5000]\n" > /etc/rancher/k3s/registries.yaml' <<'EOF'
server = "http://edai-registry:5000"
[host."http://edai-registry:5000"]
  capabilities = ["pull", "resolve"]
EOF
    deployer() { kubectl --context k3d-edai -n ci get secret jenkins-deployer-token -o jsonpath="{.data.$1}"; }
    kubeconfig=$(printf 'apiVersion: v1\nkind: Config\ncurrent-context: edai\nclusters: [{name: edai, cluster: {server: "https://k3d-edai-serverlb:6443", certificate-authority-data: "%s"}}]\nusers: [{name: jenkins, user: {token: "%s"}}]\ncontexts: [{name: edai, context: {cluster: edai, user: jenkins}}]\n' \
      "$(deployer 'ca\.crt')" "$(deployer token | base64 -d)")
    printf '%s' "$kubeconfig" | vault_root 'vault kv put secret/edai/jenkins/deployer kubeconfig=- >/dev/null'
    if ! vault_root 'vault kv get secret/edai/jenkins/admin >/dev/null 2>&1' </dev/null; then
      printf '%s' "$(openssl rand -hex 16)" | vault_root 'vault kv put secret/edai/jenkins/admin password=- >/dev/null'
      printf '%s' "$(openssl rand -hex 16)" | vault_root 'vault kv put secret/edai/jenkins/probe value=- >/dev/null'
    fi
    # Jenkins may only read secret/edai/jenkins/*; a token lives 20 minutes, the AppRole secret 30 days.
    vault_root 'vault auth list | grep -q "^approle/" || vault auth enable approle >/dev/null
      printf "path \"secret/data/edai/jenkins/*\" { capabilities = [\"read\"] }\n" | vault policy write jenkins - >/dev/null
      vault write auth/approle/role/jenkins token_policies=jenkins token_ttl=20m token_max_ttl=1h secret_id_ttl=720h >/dev/null' </dev/null
    export EDAI_JENKINS_ENV=$HOME/.edai/jenkins.env
    (umask 077; {
      echo "VAULT_ROLE_ID=$(vault_root 'vault read -field=role_id auth/approle/role/jenkins/role-id' </dev/null | tr -d '\r')"
      echo "VAULT_SECRET_ID=$(vault_root 'vault write -f -field=secret_id auth/approle/role/jenkins/secret-id' </dev/null | tr -d '\r')"
      echo "JENKINS_ADMIN_PASSWORD=$(vault_root 'vault kv get -field=password secret/edai/jenkins/admin' </dev/null | tr -d '\r')"
      echo "JENKINS_URL=http://localhost:8088/"
      echo "EDAI_GIT_BRANCH=${EDAI_GIT_BRANCH:-$(git -C "$REPO" rev-parse --abbrev-ref HEAD)}"
    } > "$EDAI_JENKINS_ENV")
    docker compose -f jenkins/compose.yml up -d --build
    until curl -fsS -o /dev/null http://localhost:8088/login 2>/dev/null; do sleep 3; done
    # Job DSL writes a new job during startup, then Jenkins loads its job list from disk without it (no error in the log);
    # a restart loads it. Costs ~20 s.
    docker compose -f jenkins/compose.yml restart jenkins >/dev/null
    until curl -fsS -o /dev/null http://localhost:8088/login 2>/dev/null; do sleep 3; done
    echo "Jenkins: http://localhost:8088"
    ;;
  langfuse)
    # T54 (R34): Langfuse v3 for the agents' prompts, from the cloud VM's Compose template (infra/ansible/roles/langfuse).
    # Secrets are generated once into ~/.edai/langfuse/.env (0600); the API key pair goes to Vault secret/edai/jenkins/langfuse
    # for Jenkins. Each agent's current prompt becomes version 1 with label production. UI http://localhost:3000, user admin@edai.local.
    # ~2 GB RAM: stop with `docker compose -p edai-langfuse stop` when no deploy is running.
    lf=$HOME/.edai/langfuse vars=../ansible/inventory/group_vars/ops.yml
    mkdir -p "$lf"
    ver=$(sed -n 's/^langfuse_version: "\(.*\)"/\1/p' $vars) silo=$(sed -n 's/^silo_image: //p' $vars)
    sed "s/{{ langfuse_version }}/$ver/g; s#{{ silo_image }}#$silo#g; s/{{ ops_ip }}/127.0.0.1/g" \
      ../ansible/roles/langfuse/templates/compose.yml.j2 > "$lf/compose.yml"
    [[ -f $lf/.env ]] || (umask 077; {
      for name in POSTGRES_PASSWORD CLICKHOUSE_PASSWORD REDIS_PASSWORD SILO_PASSWORD NEXTAUTH_SECRET SALT LANGFUSE_ADMIN_PASSWORD; do
        echo "$name=$(openssl rand -hex 16)"
      done
      echo "ENCRYPTION_KEY=$(openssl rand -hex 32)"
      echo "LANGFUSE_PUBLIC_KEY=pk-lf-$(openssl rand -hex 16)"
      echo "LANGFUSE_SECRET_KEY=sk-lf-$(openssl rand -hex 16)"
    } > "$lf/.env")
    docker compose -p edai-langfuse --project-directory "$lf" up -d --wait
    docker network connect k3d-edai edai-langfuse-langfuse-web-1 2>/dev/null || true # Jenkins and the seed container reach it by name
    until curl -fsS -o /dev/null http://127.0.0.1:3000/api/public/health; do sleep 5; done
    host=http://edai-langfuse-langfuse-web-1:3000
    key() { sed -n "s/^$1=//p" "$lf/.env"; }
    printf '{"host":"%s","public_key":"%s","secret_key":"%s"}' "$host" "$(key LANGFUSE_PUBLIC_KEY)" "$(key LANGFUSE_SECRET_KEY)" |
      vault_root 'vault kv put secret/edai/jenkins/langfuse - >/dev/null'
    lfw=$(cd "$lf" && (pwd -W 2>/dev/null || pwd)) # docker.exe needs the Windows path when MSYS_NO_PATHCONV is set
    for agent in data-agent ml-rag-agent coordinator; do
      kubectl --context k3d-edai -n kagent get configmap "prompt-$agent" -o jsonpath='{.data.prompt}' > "$lf/prompt-$agent.txt"
      MSYS_NO_PATHCONV=1 docker run --rm --network k3d-edai --env-file "$lfw/.env" -e LANGFUSE_HOST=$host -v "$REPO/jenkins:/j:ro" \
        -v "$lfw:/p:ro" python:3.12-slim python /j/langfuse_prompt.py seed "$agent" "/p/prompt-$agent.txt"
    done
    echo "Langfuse: http://localhost:3000"
    ;;
  stream)
    # T56 (R36): what jenkins/stream-features.Jenkinsfile needs: Kafka + feast-server (Compose) and MinIO user stream-push
    # (bucket silver only, where the job's checkpoint is); its key goes to Vault secret/edai/jenkins/stream-push, never printed.
    docker compose --project-directory ../.. -p edai-synthetic -f ../../compose.yaml -f ../../compose.feast.yaml \
      up -d --wait kafka feast-server
    if vault_root 'vault kv get secret/edai/jenkins/stream-push >/dev/null 2>&1' </dev/null; then
      s3_pw=$(vault_root 'vault kv get -field=secret_key secret/edai/jenkins/stream-push' </dev/null | tr -d '\r')
    else
      s3_pw=$(openssl rand -hex 24)
      printf '{"access_key":"stream-push","secret_key":"%s"}' "$s3_pw" |
        vault_root 'vault kv put secret/edai/jenkins/stream-push - >/dev/null'
    fi
    printf '%s\n' "$s3_pw" | minio_user silver stream-push stream-push-rw '"s3:*"'
    ;;
  rag-eval)
    # T63 (R56): what the Ragas gate Job (infra/k8s/ci/rag-eval*.yaml, run by jenkins/rag-eval.sh) needs. Its keys are
    # generated once into Vault and never printed: LLM gateway client `ragas`, MCP gateway identity `rag-eval` (allowed only
    # rag_search_chunks), MinIO user rag-eval (GetObject on rag-raw, for the golden set).
    link_data
    vault_root 'vault kv get -field=ragas secret/edai/llm-api-keys >/dev/null 2>&1' </dev/null ||
      printf '{"ragas":{"key":"%s","metadata":{"client":"ragas"}}}' "$(openssl rand -hex 24)" |
        vault_root 'vault kv patch secret/edai/llm-api-keys - >/dev/null'
    vault_root 'vault kv get -field=rag-eval secret/edai/mcp-agent-keys >/dev/null 2>&1' </dev/null ||
      printf '{"rag-eval":{"key":"%s","metadata":{"agent":"rag-eval"}}}' "$(openssl rand -hex 24)" |
        vault_root 'vault kv patch secret/edai/mcp-agent-keys - >/dev/null'
    if vault_root 'vault kv get secret/edai/rag-eval >/dev/null 2>&1' </dev/null; then
      s3_pw=$(vault_root 'vault kv get -field=s3-secret-key secret/edai/rag-eval' </dev/null | tr -d '\r')
    else
      s3_pw=$(openssl rand -hex 24)
      printf '{"s3-secret-key":"%s"}' "$s3_pw" | vault_root 'vault kv put secret/edai/rag-eval - >/dev/null'
    fi
    printf '%s\n' "$s3_pw" | minio_user rag-raw rag-eval rag-eval-read '"s3:GetObject"'
    kubectl --context k3d-edai apply -f ../k8s/ci/jenkins-deployer.yaml -f ../k8s/mcp/gateway.yaml -f ../k8s/ci/rag-eval.yaml
    for es in agentgateway-system/llm-api-keys mcp/mcp-agent-keys ci/rag-eval; do # gateways pick up the new keys now
      kubectl --context k3d-edai -n "${es%/*}" annotate externalsecret "${es#*/}" force-sync="$(date +%s)" --overwrite >/dev/null
      kubectl --context k3d-edai -n "${es%/*}" wait --for=condition=Ready externalsecret "${es#*/}" --timeout=2m
    done
    ;;
  chaos)
    # T64 (R57): faults E1-E4 with and without protection (~8 minutes, no LLM). Chaos Mesh is only there while this runs: its
    # daemon is privileged. PYTHON = a python with loadtest/requirements.txt.
    kubectl --context k3d-edai annotate ns mcp kserve-models chaos-mesh.org/inject=enabled --overwrite >/dev/null
    trap 'kubectl --context k3d-edai annotate ns mcp kserve-models chaos-mesh.org/inject- >/dev/null; tools helm uninstall chaos-mesh -n chaos-mesh --wait' EXIT
    tools helm upgrade --install chaos-mesh chaos-mesh --repo https://charts.chaos-mesh.org --version 2.8.10 -n chaos-mesh \
      --create-namespace -f infra/helm/values/chaos-mesh.yaml --wait --timeout 8m >/dev/null
    EDAI_API_KEY=$(vault_root 'vault kv get -field=web-client secret/edai/web-api-keys' </dev/null | tr -d '\r')
    export EDAI_API_KEY
    bash ../../loadtest/chaos_check.sh "${2:-all}"
    ;;
  a2a-check)
    # T47 (R24): who may call an agent, through the A2A gateway and around it
    tools bash loadtest/a2a_gateway_check.sh
    ;;
  fleet-check)
    # T49 (R27): 20 sessions on a few workers, cold vs warm start
    tools bash loadtest/fleet_check.sh
    ;;
  down)
    k3d cluster delete edai
    ;;
  *)
    echo "usage: $0 up|base|link|observability|ml|train|serve|drift|mesh|mcp|routes|domain|llm|lora|llm-ab|llm-bench|kagent|agents|registry|obs-check|trace-check|sandbox-check|scale-check|golden|ab|a2a-check|fleet-check|chaos|jenkins|langfuse|stream|rag-eval|down" >&2
    exit 2
    ;;
esac
