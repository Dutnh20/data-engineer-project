#!/usr/bin/env bash
# Cài lớp nền của cluster (bước 3) và LLM inference platform (bước 6) theo docs/edai2_infrastructure_design.md mục 11.
# Chạy lại được nhiều lần (helm upgrade --install, kubectl apply).
# Cần: kubectl trỏ vào edai-gke, helm >= 3.8 (OCI), envsubst; Vault đã có secret ở các file có comment "vault kv put".
#   EDAI_DOMAIN=edai.example.com ACME_EMAIL=... INGRESS_IP=$(terraform output -raw ingress_ip) \
#   CLUSTER_ISSUER=letsencrypt-staging infra/helm/install.sh
set -euo pipefail
: "${EDAI_DOMAIN:?}" "${ACME_EMAIL:?}" "${INGRESS_IP:?}" "${CLUSTER_ISSUER:?}"
cd "$(dirname "$0")/../.."
values=infra/helm/values

up() { # release, chart, version, namespace, rest
  local release=$1 chart=$2 version=$3 namespace=$4
  shift 4
  helm upgrade --install "$release" "$chart" --version "$version" -n "$namespace" --atomic --wait --timeout 15m "$@"
}
# Chỉ thay các biến liệt kê; $ khác trong manifest (biến NGINX, script bash trong Job) giữ nguyên.
subst() { envsubst '${EDAI_DOMAIN} ${ACME_EMAIL} ${CLUSTER_ISSUER}' < "$1"; }

# 1. Namespace, StorageClass, CRD dùng chung. CRD Prometheus cài trước vì ESO, cert-manager, agentgateway tạo ServiceMonitor.
kubectl apply -f infra/k8s/base/namespaces.yaml -f infra/k8s/base/storageclass.yaml
kubectl apply --server-side \
  -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v1.7.0/standard-install.yaml
helm show crds oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack --version 95.0.0 |
  kubectl apply --server-side -f -

# 2. Secret từ Vault, chứng chỉ HTTPS.
up external-secrets oci://ghcr.io/external-secrets/charts/external-secrets 2.15.0 external-secrets \
  -f $values/external-secrets.yaml
kubectl apply -f infra/k8s/base/secret-store.yaml
kubectl wait --for=condition=Ready clustersecretstore/vault --timeout=2m
up cert-manager oci://quay.io/jetstack/charts/cert-manager v1.21.3 cert-manager -f $values/cert-manager.yaml
subst infra/k8s/base/cluster-issuers.yaml | kubectl apply -f -

# 3. Monitoring (Grafana cần secret admin có trước).
kubectl apply -f infra/k8s/base/grafana-admin.yaml
kubectl -n monitoring wait --for=condition=Ready externalsecret/grafana-admin --timeout=2m
up kube-prometheus-stack oci://ghcr.io/prometheus-community/charts/kube-prometheus-stack 95.0.0 monitoring \
  -f $values/kube-prometheus-stack.yaml --skip-crds
up prometheus-pushgateway oci://ghcr.io/prometheus-community/charts/prometheus-pushgateway 3.11.2 monitoring \
  -f $values/prometheus-pushgateway.yaml

# 4. Ingress (IP tĩnh từ Terraform dns/).
up nginx-ingress oci://ghcr.io/nginx/charts/nginx-ingress 2.9.2 ingress -f $values/nginx-ingress.yaml \
  --set controller.service.loadBalancerIP="$INGRESS_IP"

# 5. LLM platform: gateway -> model server -> cấu hình model toàn cục cho agent.
up agentgateway-crds oci://cr.agentgateway.dev/charts/agentgateway-crds v1.8.1 agentgateway-system
up agentgateway oci://cr.agentgateway.dev/charts/agentgateway v1.8.1 agentgateway-system -f $values/agentgateway.yaml
kubectl apply -f infra/k8s/llm/agentgateway.yaml
# vLLM tải model lần đầu khá lâu (startupProbe cho tới 20 phút), node GPU còn phải scale từ 0 lên.
helm upgrade --install llm-server helm/llm-server -n llm --atomic --wait --timeout 30m
kubectl -n monitoring create configmap llm-telemetry-dashboard \
  --from-file=infra/k8s/llm/llm-telemetry-dashboard.json --dry-run=client -o yaml |
  kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f -
kubectl apply -f infra/k8s/llm/jobs/secrets.yaml
up kagent-crds oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds 1.0.1 kagent
kubectl apply -f infra/k8s/llm/kagent-modelconfig.yaml

# 6. Route ra ngoài (sau cùng, khi Service đích đã có): grafana.<domain>, llm.<domain>.
kubectl apply -f infra/k8s/ingress/policies.yaml
subst infra/k8s/ingress/virtualservers.yaml | kubectl apply -f -
