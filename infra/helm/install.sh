#!/usr/bin/env bash
# Cài lớp nền của cluster (bước 3) và LLM inference platform (bước 6) theo docs/edai2_infrastructure_design.md mục 11.
# Chạy lại được nhiều lần (helm upgrade --install, kubectl apply).
# Cần: kubectl trỏ vào cluster, helm >= 3.8 (OCI), envsubst; Vault đã có secret ở các file có comment "vault kv put".
#
#   install.sh [base|observability|ml|eventing|mesh|mcp|llm-serve|llm|agents|registry|routes|all]   (mặc định all)
#     base   : bước 1-4, namespace/CRD, ESO + Vault store, cert-manager, monitoring, NGINX (T07)
#     observability : log (T09: ECK, Fluent Bit) và trace (T10: OTel Collector, Jaeger), cần secret/edai/elastic trong Vault
#     ml     : MLflow (T22), Kubeflow Pipelines (T23); MLflow cần Postgres/MinIO ở Service data/postgres, data/minio
#              và secret/edai/mlflow, pipeline huấn luyện (T24) cần secret/edai/ml-training trong Vault;
#              KServe (T26) chế độ Standard; Kubeflow Trainer cho huấn luyện nhiều node
#     eventing : Knative Eventing + broker nhận sự kiện suy luận của KServe, chuyển tới drift-api; cần stage ml
#     mesh   : Istio ambient cho đường ml-mcp -> model: quyền theo ServiceAccount, chia trọng số A/B; cần stage ml
#     mcp    : MCP gateway (T43): agentgateway + infra/k8s/mcp/gateway.yaml, cần secret/edai/mcp-agent-keys trong Vault;
#              3 MCP server là release Helm do CI / infra/local/cluster.sh mcp deploy (tag image = bản build)
#     llm-serve : LLM serving (T27): CRD GAIE, router llm-d (EPP + Envoy), vLLM (helm/llm-server)
#     llm    : bước 5, llm-serve + agentgateway, kagent ModelConfig
#     agents : KEDA + WorkerPool của agent (T48); cần kagent + Substrate đã cài (`kagent install`), nên không nằm trong all
#     registry : agentregistry (T50), cần database và secret/edai/agentregistry-db trong Vault
#     routes : bước 6, VirtualServer ra ngoài (T08, T42), cần secret/edai/ingress và secret/edai/web-api-keys trong Vault
# Cloud:
#   EDAI_DOMAIN=edai.example.com ACME_EMAIL=... INGRESS_IP=... CLUSTER_ISSUER=letsencrypt-staging \
#   VAULT_SERVER=http://<ops_private_ip>:8200 infra/helm/install.sh
# Local k3d (EDAI_TARGET=local, gọi qua infra/local/cluster.sh base): values ghi đè ở infra/local/values/<release>.yaml,
# StorageClass local-path, CA tự ký thay ACME, Vault chạy trong cluster.
set -euo pipefail
stage=${1:-all}
target=${EDAI_TARGET:-cloud}
case "$stage" in base|observability|ml|eventing|mesh|mcp|llm-serve|llm|agents|registry|routes|all) ;; *) echo "usage: $0 [base|observability|ml|eventing|mesh|mcp|llm-serve|llm|agents|registry|routes|all]" >&2; exit 2 ;; esac
if [[ $target == local ]]; then
  : "${VAULT_SERVER:=http://vault.vault.svc:8200}" "${CLUSTER_ISSUER:=edai-local-ca}" "${INGRESS_IP:=}"
  if [[ $stage == routes || $stage == all ]]; then : "${EDAI_DOMAIN:?}"; fi
else
  : "${EDAI_DOMAIN:?}" "${ACME_EMAIL:?}" "${INGRESS_IP:?}" "${CLUSTER_ISSUER:?}" "${VAULT_SERVER:?}"
fi
export EDAI_DOMAIN ACME_EMAIL CLUSTER_ISSUER VAULT_SERVER
cd "$(dirname "$0")/../.."
values=infra/helm/values

up() { # release, chart, version, namespace, rest
  local release=$1 chart=$2 version=$3 namespace=$4 extra=()
  shift 4
  if [[ $target == local && -f infra/local/values/$release.yaml ]]; then extra=(-f "infra/local/values/$release.yaml"); fi
  helm upgrade --install "$release" "$chart" ${version:+--version "$version"} -n "$namespace" --atomic --wait --timeout 15m \
    "$@" "${extra[@]}"
}
# Chỉ thay các biến liệt kê; $ khác trong manifest (biến NGINX, script bash trong Job) giữ nguyên.
subst() { envsubst '${EDAI_DOMAIN} ${ACME_EMAIL} ${CLUSTER_ISSUER} ${VAULT_SERVER}' < "$1"; }
local_or() { if [[ $target == local ]]; then echo "infra/local/k8s/$1"; else echo "infra/k8s/base/$1"; fi; }
# Dashboard Grafana dạng ConfigMap có nhãn grafana_dashboard=1 (sidecar của Grafana tự nạp). Tham số: tên, file JSON.
dashboard() {
  kubectl -n monitoring create configmap "$1" --from-file="$2" --dry-run=client -o yaml |
    kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f -
}

if [[ $stage == base || $stage == all ]]; then
  # 1. Namespace, StorageClass, CRD dùng chung. CRD Prometheus cài trước vì ESO, cert-manager, agentgateway tạo ServiceMonitor.
  kubectl apply -f infra/k8s/base/namespaces.yaml -f "$(local_or storageclass.yaml)"
  # `kagent install` cũng cài Gateway API v1.7.0 (Helm release gateway-api-crd); đã có đúng bản thì không apply đè,
  # vì server-side apply sẽ tranh field với Helm.
  gw=$(kubectl get crd gateways.gateway.networking.k8s.io \
    -o jsonpath='{.metadata.annotations.gateway\.networking\.k8s\.io/bundle-version}' 2>/dev/null || true)
  if [[ $gw != v1.7.0 ]]; then
    kubectl apply --server-side \
      -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.7.0/standard-install.yaml
  fi
  helm show crds oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack --version 95.0.0 |
    kubectl apply --server-side -f -

  # 2. Secret từ Vault, chứng chỉ HTTPS.
  up external-secrets oci://ghcr.io/external-secrets/charts/external-secrets 2.15.0 external-secrets \
    -f $values/external-secrets.yaml
  subst infra/k8s/base/secret-store.yaml | kubectl apply -f -
  kubectl wait --for=condition=Ready clustersecretstore/vault --timeout=2m
  up cert-manager oci://quay.io/jetstack/charts/cert-manager v1.21.3 cert-manager -f $values/cert-manager.yaml
  subst "$(local_or cluster-issuers.yaml)" | kubectl apply -f -
  kubectl wait --for=condition=Ready "clusterissuer/$CLUSTER_ISSUER" --timeout=2m

  # 3. Monitoring (Grafana cần secret admin có trước).
  kubectl apply -f infra/k8s/base/grafana-admin.yaml
  kubectl -n monitoring wait --for=condition=Ready externalsecret/grafana-admin --timeout=2m
  up kube-prometheus-stack oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack 95.0.0 monitoring \
    -f $values/kube-prometheus-stack.yaml --skip-crds
  up prometheus-pushgateway oci://ghcr.io/prometheus-community/charts/prometheus-pushgateway 3.11.2 monitoring \
    -f $values/prometheus-pushgateway.yaml
  dashboard edai-compute-dashboard infra/k8s/monitoring/edai-compute-dashboard.json # R47 (T59)

  # 4. Ingress. Cloud: IP tĩnh từ Terraform; local: servicelb của k3s cấp IP của node.
  up nginx-ingress oci://ghcr.io/nginx/charts/nginx-ingress 2.9.2 ingress -f $values/nginx-ingress.yaml \
    ${INGRESS_IP:+--set controller.service.loadBalancerIP="$INGRESS_IP"}
fi

if [[ $stage == observability || $stage == all ]]; then
  # Elasticsearch trước, vì Fluent Bit và Jaeger ghi vào đó.
  obs=infra/k8s/observability
  kubectl apply -f infra/k8s/base/namespaces.yaml
  up elastic-operator eck-operator 3.6.0 elastic-system --repo https://helm.elastic.co \
    --set 'managedNamespaces={logging}' --set telemetry.disabled=true --set resources.limits.memory=256Mi
  kubectl apply -f $obs/elastic.yaml
  kubectl -n logging wait --for=condition=Ready externalsecret --all --timeout=2m
  kubectl -n logging wait --for=jsonpath='{.status.phase}'=Ready elasticsearch/edai --timeout=10m
  kubectl -n logging wait --for=jsonpath='{.status.health}'=green kibana/edai --timeout=10m
  kubectl -n logging delete job elastic-setup --ignore-not-found
  kubectl apply -f $obs/elastic-setup.yaml
  kubectl -n logging wait --for=condition=Complete job/elastic-setup --timeout=5m
  up fluent-bit fluent-bit 0.59.1 logging --repo https://fluent.github.io/helm-charts -f $values/fluent-bit.yaml
  kubectl apply -f $obs/tracing-policy.yaml
  up jaeger jaeger 4.21.0 tracing --repo https://jaegertracing.github.io/helm-charts -f $values/jaeger.yaml
  up otel-collector opentelemetry-collector 0.185.0 tracing \
    --repo https://open-telemetry.github.io/opentelemetry-helm-charts -f $values/otel-collector.yaml
fi

if [[ $stage == ml || $stage == all ]]; then
  # ML platform: MLflow (T22), Kubeflow Pipelines (T23), KServe (T26).
  kubectl apply -f infra/k8s/ml/mlflow-secret.yaml
  kubectl -n ml wait --for=condition=Ready externalsecret/mlflow --timeout=2m
  up mlflow mlflow 1.11.7 ml --repo https://community-charts.github.io/helm-charts -f $values/mlflow.yaml
  # KFP standalone. env/platform-agnostic cố định image ở đúng release (env/dev dùng tag master và proxy-agent của GCP).
  # Server-side apply vì CRD workflowtasksets của Argo (~650 KB) vượt giới hạn annotation của apply thường.
  kfp=github.com/kubeflow/pipelines/manifests/kustomize
  kubectl apply --server-side -k "$kfp/cluster-scoped-resources?ref=2.18.3"
  kubectl wait --for=condition=Established --timeout=1m crd/workflows.argoproj.io crd/scheduledworkflows.kubeflow.org
  kubectl apply --server-side -k "$kfp/env/platform-agnostic?ref=2.18.3"
  kubectl -n kubeflow wait --for=condition=Available deploy --all --timeout=15m
  # Khóa S3 chỉ đọc Gold cho bước load của pipeline huấn luyện (T24).
  kubectl apply -f infra/k8s/ml/ml-training-secret.yaml
  kubectl -n kubeflow wait --for=condition=Ready externalsecret/ml-training --timeout=2m
  # Huấn luyện nhiều node: bước train của pipeline tạo TrainJob (ml/distributed.py).
  kubectl apply -f infra/k8s/base/namespaces.yaml
  up kubeflow-trainer oci://ghcr.io/kubeflow/charts/kubeflow-trainer 2.4.0 kubeflow-system -f $values/kubeflow-trainer.yaml
  kubectl apply -f infra/k8s/ml/trainer-rbac.yaml
  # KServe chế độ Standard; webhook lấy chứng chỉ từ cert-manager (stage base). Không cài kserve-runtime-configs:
  # predictor là container riêng có model bên trong (infra/k8s/ml/purchase-propensity-isvc.yaml), không dùng
  # ServingRuntime. InferenceService được apply bởi `cluster.sh serve` (local) hoặc CI, vì tag image = version model.
  up kserve-crd oci://ghcr.io/kserve/charts/kserve-crd v0.21.0 kserve
  up kserve oci://ghcr.io/kserve/charts/kserve-resources v0.21.0 kserve -f $values/kserve.yaml
fi

if [[ $stage == eventing || $stage == all ]]; then
  knative=https://github.com/knative/eventing/releases/download/knative-v1.24.1
  kubectl apply -f $knative/eventing-crds.yaml
  kubectl wait --for=condition=Established --timeout=1m crd/brokers.eventing.knative.dev crd/triggers.eventing.knative.dev
  kubectl apply -f $knative/eventing-core.yaml -f $knative/in-memory-channel.yaml -f $knative/mt-channel-broker.yaml
  kubectl -n knative-eventing wait --for=condition=Available deploy --all --timeout=10m
  kubectl apply -f infra/k8s/ml/drift-events.yaml
  kubectl -n kserve-models wait --for=condition=Ready broker/inference trigger/drift-api --timeout=3m
fi

if [[ $stage == mesh || $stage == all ]]; then
  # istiod và cni xong trước khi namespace mang nhãn mesh: pod vào mesh lúc chưa có ztunnel thì mất mạng.
  charts=https://blob.istio.io/istio-release/charts
  kubectl create namespace istio-system --dry-run=client -o yaml | kubectl apply -f -
  up istio-base base 1.32.2 istio-system --repo $charts
  up istiod istiod 1.32.2 istio-system --repo $charts -f $values/istio.yaml
  up istio-cni cni 1.32.2 istio-system --repo $charts -f $values/istio.yaml
  up ztunnel ztunnel 1.32.2 istio-system --repo $charts -f $values/istio.yaml
  kubectl apply -f infra/k8s/ml/model-mesh.yaml
  kubectl -n kserve-models wait --for=condition=Programmed gateway/waypoint --timeout=3m
  kubectl apply -f infra/k8s/base/namespaces.yaml
  dashboard edai-model-ab-dashboard infra/k8s/monitoring/edai-model-ab-dashboard.json # F52
fi

agentgateway() { # controller shared by the MCP gateway (mcp) and the LLM gateway (llm); each has its own Gateway
  up agentgateway-crds oci://cr.agentgateway.dev/charts/agentgateway-crds v1.8.1 agentgateway-system
  up agentgateway oci://cr.agentgateway.dev/charts/agentgateway v1.8.1 agentgateway-system -f $values/agentgateway.yaml
}

if [[ $stage == mcp || $stage == all ]]; then
  agentgateway
  kubectl apply -f infra/k8s/mcp/gateway.yaml
  dashboard edai-web-api-dashboard infra/k8s/monitoring/edai-web-api-dashboard.json # R46 (T58)
  dashboard edai-drift-dashboard infra/k8s/monitoring/edai-drift-dashboard.json # F49
fi

if [[ $stage == llm-serve || $stage == llm || $stage == all ]]; then
  # 5a. LLM serving: router llm-d (EPP chọn pod theo prefix cache + tải) -> các pod vLLM của helm/llm-server.
  kubectl apply -f infra/k8s/base/namespaces.yaml
  kubectl apply -f https://github.com/kubernetes-sigs/gateway-api-inference-extension/releases/download/v1.6.2/v1-manifests.yaml
  up llm-d-router oci://ghcr.io/llm-d/charts/llm-d-router-standalone v1.1.0 llm -f $values/llm-d-router.yaml
  # vLLM tải image + model lần đầu khá lâu (startupProbe cho tới 20 phút), node GPU còn phải scale từ 0 lên.
  up llm-server helm/llm-server "" llm --timeout 30m
fi

if [[ $stage == llm || $stage == all ]]; then
  # 5b. LLM platform: gateway -> router llm-d -> cấu hình model toàn cục cho agent.
  agentgateway
  kubectl apply -f infra/k8s/llm/agentgateway.yaml
  dashboard llm-telemetry-dashboard infra/k8s/llm/llm-telemetry-dashboard.json
  kubectl apply -f infra/k8s/llm/jobs/secrets.yaml
  up kagent-crds oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds 1.0.1 kagent
  kubectl apply -f infra/k8s/llm/kagent-modelconfig.yaml
fi

if [[ $stage == agents ]]; then
  kubectl apply -f infra/k8s/base/namespaces.yaml
  up keda keda 2.21.2 keda --repo https://kedacore.github.io/charts
  kubectl apply -f infra/k8s/agents/worker-pools.yaml
  # Prompt trong file chỉ là bản đầu tiên: đã có thì giữ, vì Jenkins ghi bản production của Langfuse vào ConfigMap này (T54).
  for agent in data-agent ml-rag-agent coordinator; do
    kubectl -n kagent get configmap "prompt-$agent" >/dev/null 2>&1 || kubectl apply -f "infra/k8s/agents/$agent.yaml" -l edai.dev/prompt
  done
  kubectl apply -l '!edai.dev/prompt' -f infra/k8s/agents/data-agent.yaml -f infra/k8s/agents/ml-rag-agent.yaml # Agent 1, 2 (T45, T46)
  kubectl apply -f infra/k8s/agents/data-agent-b.yaml # nhánh B của thử nghiệm A/B (T62), bình thường không nhận traffic
  kubectl apply -l '!edai.dev/prompt' -f infra/k8s/agents/a2a-gateway.yaml -f infra/k8s/agents/coordinator.yaml # T47, cần a2a-delegate (stage mcp)
  dashboard edai-agents-dashboard infra/k8s/monitoring/edai-agents-dashboard.json # R51 (T61), metric từ span cần stage observability
fi

if [[ $stage == registry || $stage == all ]]; then
  kubectl apply -f infra/k8s/base/namespaces.yaml
  kubectl apply -f infra/k8s/agents/registry.yaml
  kubectl -n agentregistry wait --for=condition=Ready externalsecret/agentregistry-db --timeout=2m
  up agentregistry oci://ghcr.io/agentregistry-dev/agentregistry/charts/agentregistry 0.5.0 agentregistry -f $values/agentregistry.yaml
fi

if [[ $stage == routes || $stage == all ]]; then
  # 6. Route ra ngoài (sau cùng, khi Service đích đã có): grafana., kibana., jaeger., api., llm., agents., registry.<domain>.
  kubectl apply -f infra/k8s/ingress/policies.yaml
  subst infra/k8s/ingress/virtualservers.yaml | kubectl apply -f -
fi
