# Thiết kế hạ tầng EDAI-2 trên GKE (phần A: Infrastructure Layer)

Trạng thái: **bản thiết kế, chưa triển khai** (11/12/2026). Rubric: sheet `edai-2` trong [rubric_raw.txt](rubric_raw.txt).
Quyết định của người dùng: chạy trên **GKE** (phương án 1). Các chỗ ghi *(đề xuất)* là lựa chọn của người viết, có thể đổi.

## 1. Mục tiêu và phạm vi

- **Mục tiêu:** một hạ tầng duy nhất, dựng lại được bằng Terraform + Ansible + Helm, đủ để deploy, giám sát, test và chụp bằng chứng cho
  mọi tiêu chí EDAI-2. Thiết kế giữ chỗ cho các thành phần final coursework cần cùng hạ tầng (KEDA, Knative Eventing, service mesh),
  để không phải dựng lại.
- **Không làm:** HA kiểu production (stateful chạy 1 replica), multi-region, đưa bộ 100 GB lên cloud (trên cloud dùng `ml_history`).
- **Coi là thất bại dù chạy được:** hóa đơn GCP ngoài dự kiến (GPU chạy cả đêm), secret nằm trong Git hoặc image, thành phần trên
  diagram không phải deployable unit, bằng chứng không dựng lại được từ code trong repo.

## 2. Ràng buộc

| Ràng buộc | Hệ quả |
|---|---|
| Laptop 16 GB RAM (Docker 8 GB), RTX 4060 8 GB | Chỉ dùng để dev local (stack edai-1 bằng Compose) và chạy lệnh; mọi thứ EDAI-2 chạy trên GCP |
| GCP project có billing thật, quota GPU L4 ≥ 1 | Tài khoản dùng thử không đủ; phải xin quota `NVIDIA_L4_GPUS` ở region đã chọn trước khi tạo node pool GPU |
| Region `asia-southeast1` *(đề xuất)* | Gần Việt Nam; trang GPU của GCP liệt kê G2 (L4) ở cả 3 zone, nhưng còn máy trống hay không phải thử trên project |
| Rubric IaC: Terraform chia thư mục theo service; Ansible chia role | Mỗi nhóm tài nguyên là một root module Terraform riêng; VM cấu hình bằng các role Ansible |
| Agent Substrate (warm-up / agent fleet) | Chỉ chạy trên GKE **Standard** (không Autopilot); cần Workload Identity, Dataplane V2, runtime gVisor và bucket GCS lưu snapshot |
| Pipeline edai-1 hiện chạy bằng `DockerOperator` qua Docker socket | Trên GKE không có Docker socket: các task phải đổi sang `KubernetesPodOperator` (thay đổi code, không chỉ hạ tầng) |
| Community `ingress-nginx` đã ngừng phát triển từ 03/2026 (không còn bản vá bảo mật) | Dùng **F5 NGINX Ingress Controller** *(đề xuất)*: vẫn là NGINX Ingress Controller theo rubric, còn được bảo trì |
| Bitnami đã hạn chế catalog image miễn phí (2025) | Tránh chart Bitnami; dùng operator/chart chính thức (CloudNativePG, Strimzi, ECK, chart chính thức của từng dự án) |

## 3. Phương án đã cân nhắc

| Phương án | Ưu | Nhược | Kết luận |
|---|---|---|---|
| 1. GKE toàn bộ + 1 VM | Khớp rubric nhất (GKE, DNS, HTTPS thật); có GPU cho LLM; Agent Substrate chạy được | Tốn tiền theo giờ; cần quota GPU | **Chọn** (người dùng chọn 10/12/2026) |
| 2. GKE chỉ CPU + LLM nhỏ trên CPU | Rẻ, không cần quota GPU | Benchmark LLM yếu; TTFT rất cao | Dự phòng nếu không xin được quota L4 |
| 3. Laptop (kind) + RTX 4060 | Miễn phí | 16 GB RAM không đủ chạy cùng lúc; khó chứng minh Terraform/GKE; không có Agent Substrate | Loại |

## 4. Tổng quan

```text
Internet ──► Cloud DNS (*.edai.<domain>) ──► IP tĩnh ──► Load Balancer ──► NGINX Ingress Controller (ns ingress)
              ├─ api.        Web API kéo dữ liệu   (HTTPS + basic auth + rate limit)
              └─ grafana. kibana. jaeger. agents. registry.   (HTTPS + basic auth)

VPC edai-vpc (asia-southeast1)
 ├─ GKE Standard "edai-gke" (zonal, VPC-native, private nodes, Dataplane V2, Workload Identity)
 │   ├─ pool platform : dữ liệu, ML platform, observability, controller (stateful)
 │   ├─ pool serving  : Web API/MCP server, KServe, agentgateway, NGINX (stateless, autoscale)
 │   ├─ pool agents   : agent chạy trong gVisor (Agent Sandbox, Agent Substrate)
 │   └─ pool gpu      : vLLM trên 1 x L4 (tối thiểu 0 node)
 ├─ VM "edai-ops" (Ansible): Jenkins, Vault, Langfuse  (Docker Compose)
 └─ Cloud NAT (node và VM ra Internet kéo image, model)
Artifact Registry (image) · GCS (state Terraform, snapshot Agent Substrate)
```

## 5. Service chạy ở đâu

### 5.1 Trên GKE

| Nhóm | Service | Namespace | Pool | Persistent storage | GPU |
|---|---|---|---|---|---|
| Nền tảng cluster | F5 NGINX Ingress Controller (2 replica) | `ingress` | serving | — | — |
| | cert-manager, External Secrets Operator (đọc Vault), KEDA | `cert-manager`, `external-secrets`, `keda` | platform | — | — |
| | Istio, Knative Serving/Eventing, KServe | `istio-system`, `knative-*`, `kserve` | platform (control plane), serving (predictor) | — | — |
| Dữ liệu | PostgreSQL (CloudNativePG, 1 instance; DB `airflow`, `mlflow`, `feast`, `rag` có pgvector) | `data` | platform | PD 30 GB | — |
| | Kafka (Strimzi, KRaft, 1 broker) | `data` | platform | PD 20 GB | — |
| | MinIO/Silo (cùng image với local) cho lake và artifact | `data` | platform | PD 50 GB | — |
| | Airflow (chart chính thức, KubernetesExecutor; DAG đóng gói trong image) | `airflow` | platform | — (log gửi về MinIO) | — |
| | Task Spark/Python của DAG (`KubernetesPodOperator`, Spark local mode như hiện tại) | `airflow` | platform | — | — |
| | DataHub (GMS, frontend, OpenSearch riêng; dùng chung Kafka, PostgreSQL) | `datahub` | platform | PD 20 GB (OpenSearch) | — |
| Feature store | Redis (online store) | `feature-store` | platform | — *(đề xuất: dựng lại bằng materialize)* | — |
| | Feast feature server, job đẩy feature stream vào offline/online | `feature-store` | serving | — | — |
| ML | MLflow (metadata trên PostgreSQL, artifact trên MinIO) | `ml` | platform | — | — |
| | Kubeflow Pipelines standalone (cài bằng kustomize, kèm DB và artifact store riêng) | `kubeflow` | platform | PD 20 GB | — |
| | KServe InferenceService (model nằm trong image) | `kserve-models` | serving | — | — |
| LLM | vLLM phục vụ custom model (OpenAI-compatible) | `llm` | gpu | PD 100 GB cache model (khỏi tải lại khi scale từ 0) | **1 x L4** |
| Agent | agentgateway (LLM gateway, MCP gateway, A2A gateway) | `agentgateway-system` | serving | — | — |
| | kagent controller + UI (UI test agent), `ModelConfig` dùng chung | `kagent` | serving | — | — |
| | Agent registry + UI | `agents` | serving | dùng DB PostgreSQL chung | — |
| | MCP server = Web API kéo dữ liệu (FastAPI) | `agents` | serving | — | — |
| | 3 agent (kéo dữ liệu, ML/RAG, coordinator), multi-replica + autoscale | `agents` | agents (gVisor) | — | — |
| | Agent Sandbox (Sandbox, SandboxWarmPool) và Agent Substrate (warm pool, snapshot) | `agent-sandbox`, `agent-substrate` | agents | GCS (snapshot) + PostgreSQL riêng của Substrate | — |
| Observability | kube-prometheus-stack (Prometheus, Grafana, Alertmanager) + PushGateway | `monitoring` | platform | PD 30 GB (Prometheus) | — |
| | Elasticsearch + Kibana (ECK), Fluent Bit (DaemonSet mọi node) | `logging` | platform | PD 30 GB (Elasticsearch) | — |
| | Jaeger (lưu vào Elasticsearch ở trên) + OpenTelemetry Collector | `tracing` | platform | — | — |

### 5.2 Trên VM `edai-ops` (Ansible + Docker Compose)

| Service | Vì sao để trên VM |
|---|---|
| Jenkins | Cần Docker daemon để build image (trên GKE phải dùng Kaniko hoặc Docker-in-Docker); lịch sử CI không mất khi xóa cluster |
| Vault | Cluster lấy secret từ Vault lúc khởi động, nên Vault không nên nằm trong chính cluster đó; secret dùng chung cho cả Jenkins và GKE |
| Langfuse | Lưu system prompt cho agent (rubric CI/CD); bản v3 cần thêm PostgreSQL, ClickHouse, Redis, S3, nặng nếu nhét vào cluster |

Cả ba vẫn còn khi tắt hoặc xóa cluster để tiết kiệm. Rubric cũng yêu cầu dùng Ansible deploy service lên VM. Máy *(đề xuất)*: `e2-standard-8`,
đĩa 200 GB pd-balanced. Không mở ra Internet: vào UI bằng IAP tunnel; GKE gọi tới qua IP nội bộ trong VPC.

### 5.3 Service cần GPU

Chỉ có **vLLM** (custom model). Embedding cho RAG dùng model nhỏ chạy CPU trong task Airflow; XGBoost (training, KServe) chạy CPU.
L4 có 24 GB VRAM nên model ≤ 8B tham số ở bf16 vừa đủ cho weights và KV cache *(đề xuất giới hạn)*. Nếu "custom model" cần fine-tune
(LoRA), job fine-tune chạy trên cùng pool `gpu`, không chạy cùng lúc với benchmark.
A/B test hai phiên bản LLM vẫn dùng **một** L4 *(đề xuất)*: vLLM nạp một base model kèm hai LoRA adapter (hai "phiên bản"), agentgateway
chia traffic giữa hai tên model. Nếu cần hai model khác hẳn nhau thì chạy hai model nhỏ, mỗi bản dùng khoảng một nửa VRAM.

## 6. Node pool: cái gì chạy chung node

| Pool | Máy *(đề xuất)* | Số node | Taint / runtime | Chạy gì | Lý do tách |
|---|---|---|---|---|---|
| `platform` | e2-standard-8 (8 vCPU, 32 GB) | 2–3 | không | Mọi service stateful, controller, observability, task Airflow, KFP, training | PD là tài nguyên theo zone; gom stateful vào một pool cố định để không bị autoscale đẩy đi |
| `serving` | e2-standard-4 (4 vCPU, 16 GB) | 1–4 | `workload=serving:NoSchedule` | Web API/MCP, KServe predictor, agentgateway, kagent, NGINX, Feast server | Autoscale theo tải (KEDA/HPA) để demo scale-out mà không đụng service stateful |
| `agents` | e2-standard-4 | 1–3 | gVisor (GKE Sandbox tự thêm taint `sandbox.gke.io/runtime=gvisor`) | Pod agent, Agent Sandbox, Agent Substrate | Cô lập code agent; GKE Sandbox không chạy được trên node pool mặc định |
| `gpu` | g2-standard-8 (1 x L4 24 GB) | 0–1 | GKE tự thêm taint `nvidia.com/gpu` | Chỉ vLLM | Đắt nhất; tối thiểu 0 node để không tốn tiền khi không dùng; GKE cài driver NVIDIA qua cấu hình node pool |

**Ước lượng RAM** cho pool `platform` (con số dự kiến, phải đo lại sau lần deploy đầu):

| Nhóm | RAM dự kiến (GB) |
|---|---:|
| Dữ liệu: PostgreSQL, Kafka, MinIO, Redis | ~4,5 |
| Airflow cùng các task đang chạy | ~5 |
| DataHub cùng OpenSearch | ~5 |
| MLflow, KFP | ~3,5 |
| Istio, Knative, KServe | ~3 |
| Observability | ~9 |
| Controller | ~1 |
| **Tổng** | **~31** |

Hai node e2-standard-8 (khoảng 57 GB allocatable) đủ chỗ, có thể tự tăng lên 3 node.

**Không chạy chung:** agent không chạy trên `platform` (agent chạy code do LLM sinh ra). vLLM không chạy trên `serving` (cần GPU). Pod trong namespace `agents` không gắn
sidecar Istio *(đề xuất)*, vì tài liệu cũ của GKE ghi GKE Sandbox không dùng được cùng Istio. Kênh agent ↔ agent và agent ↔ MCP được bảo vệ bằng
agentgateway (MCP/A2A gateway) và NetworkPolicy thay cho mTLS của mesh.

## 7. Persistent storage

- StorageClass mặc định `standard-rwo` (pd-balanced). Các PVC quan trọng (PostgreSQL, MinIO, Kafka) đặt `reclaimPolicy: Retain`.
- PD gắn với một zone, nên cluster là **zonal** (một zone) *(đề xuất)*. Cluster zonal cũng rẻ hơn regional.
- **Có PD:** PostgreSQL, Kafka, MinIO, OpenSearch (DataHub), DB của KFP, Prometheus, Elasticsearch, cache model vLLM.
- **Không PD:**
  - Redis: dựng lại bằng chạy materialize.
  - Grafana: dashboard lưu dạng ConfigMap trong repo.
  - Jaeger: ghi vào Elasticsearch.
  - Airflow: log ghi ra MinIO.
  - Web API, agent, MCP, gateway, KServe predictor: stateless.
- **GCS:** state Terraform (bucket tạo ở bước bootstrap) và snapshot của Agent Substrate (Workload Identity, không dùng key).
- **Đĩa VM:** dữ liệu Jenkins, Vault, Langfuse.

## 8. Networking, DNS, HTTPS

- **VPC** `edai-vpc` gồm:
  - subnet `gke` có secondary range cho pod/service (VPC-native);
  - subnet `ops` cho VM.
- **GKE:**
  - node private (không IP public), ra Internet qua Cloud NAT;
  - control plane public nhưng chỉ cho IP của bạn và VM gọi (authorized networks);
  - Dataplane V2 để NetworkPolicy có hiệu lực (Agent Substrate cũng cần).
- **Firewall cho VM:**
  - SSH chỉ từ dải IAP (35.235.240.0/20);
  - Vault 8200 và Langfuse 3000 chỉ từ dải pod của GKE;
  - Jenkins không mở ra ngoài.
- **Ingress:**
  - IP tĩnh khu vực gắn vào Service LoadBalancer của NGINX Ingress Controller;
  - mọi UI có basic auth;
  - `api.` có thêm rate limit.
- **DNS:** Cloud DNS quản lý zone của domain; một bản ghi wildcard `*.edai.<domain>` trỏ về IP tĩnh (Terraform). Nhờ wildcard nên không cần external-dns.
- **HTTPS:** cert-manager + Let's Encrypt (HTTP-01 qua NGINX). Thử bằng issuer staging trước để khỏi chạm giới hạn cấp chứng chỉ.
- **Nội bộ:**
  - Service ClusterIP;
  - NetworkPolicy deny-all trong `agents`, chỉ mở tới agentgateway, DNS và Langfuse;
  - agent gọi MCP server và agent khác **qua agentgateway**, không gọi thẳng (rubric MCP/A2A gateway).

## 9. Vai trò của Docker, Compose, Helm, Terraform, Ansible

| Công cụ | Dùng cho |
|---|---|
| Docker | Dockerfile multi-stage cho từng service (như edai-1); Jenkins build trên VM rồi đẩy lên Artifact Registry `asia-southeast1-docker.pkg.dev/<project>/edai` |
| Docker Compose | Stack edai-1 local (giữ nguyên); Jenkins/Vault/Langfuse trên VM (Ansible đẩy file compose và chạy) |
| Helm | Chart bên thứ ba ghim phiên bản, values trong `infra/helm/values/<service>.yaml`; chart tự viết trong `helm/` (Web API/MCP, agent, drift API); deploy bằng `helm upgrade --install --atomic` để tự rollback |
| kustomize | Kubeflow Pipelines standalone (dự án phát hành dạng kustomize) |
| Terraform | Mọi tài nguyên GCP (mục 10) |
| Ansible | Cấu hình VM: Docker, Vault (init, unseal, KV, Kubernetes auth), Jenkins, Langfuse |

Quyền: node GKE kéo image bằng service account có quyền đọc Artifact Registry. VM dùng service account riêng (ghi Artifact Registry,
`container.developer` để deploy), nên Jenkins không giữ key JSON nào. Secret ứng dụng nằm trong Vault, vào cluster qua External Secrets Operator.

## 10. Cấu trúc Terraform và Ansible

```text
infra/terraform/
  bootstrap/   bucket GCS cho state (chạy 1 lần, state local)
  network/     VPC, subnet, Cloud NAT, firewall
  registry/    Artifact Registry
  iam/         service account (node, VM, Workload Identity cho Substrate/ESO)
  gke/         cluster Standard + 4 node pool
  vm/          VM edai-ops, đĩa, IP nội bộ
  dns/         IP tĩnh, Cloud DNS zone, bản ghi wildcard
  storage/     bucket snapshot Agent Substrate
  budget/      cảnh báo ngân sách (billing budget)
infra/ansible/
  inventory/hosts.yml        (một VM, IP nội bộ cố định 10.10.16.10, SSH qua IAP)
  playbooks/ops.yml
  roles/common, docker, vault, jenkins, langfuse
infra/k8s/                   manifest tự viết: base/ (namespace, StorageClass, ClusterIssuer, Vault store), ingress/, llm/
infra/helm/                  install.sh (thứ tự cài, phiên bản chart ghim) + values/ của chart bên thứ ba
helm/llm-server/             chart vLLM tự viết
```

Code: [infra/terraform/](../infra/terraform/) (chạy bằng `tf.sh <thư mục> <lệnh>`), [infra/ansible/](../infra/ansible/),
[infra/k8s/](../infra/k8s/), [infra/helm/install.sh](../infra/helm/install.sh). Phần LLM platform: [edai2_llm_platform.md](edai2_llm_platform.md).

Mỗi thư mục Terraform là một root module, state riêng (prefix khác nhau trong cùng bucket). Thư mục sau đọc output của thư mục trước qua
`terraform_remote_state`.

## 11. Phụ thuộc và thứ tự dựng

| Bước | Dựng gì | Cần có trước |
|---|---|---|
| 0 | Project GCP, billing, quota L4, domain | — |
| 1 | `bootstrap` → `network` → `registry`, `iam`, `storage`, `budget` → `gke`, `vm` → `dns` | 0 |
| 2 | Ansible: common → docker → vault → jenkins → langfuse | VM, firewall |
| 3 | External Secrets (+ kết nối Vault) → cert-manager → NGINX Ingress → kube-prometheus-stack (CRD ServiceMonitor) → KEDA → Istio → Knative → KServe | GKE, Vault |
| 4 | PostgreSQL, Kafka, MinIO, Redis → Airflow, DataHub, Feast, MLflow, KFP | 3 (secret, StorageClass) |
| 5 | Elasticsearch → Kibana, Fluent Bit, Jaeger, OpenTelemetry Collector | 3 |
| 6 | vLLM (pool gpu) → agentgateway (route LLM) → kagent + `ModelConfig` → agent registry | 3, 5 (metrics, trace) |
| 7 | Web API/MCP server, model KServe, Agent Sandbox/Substrate, 3 agent, route MCP và A2A trên agentgateway | 4, 6 |
| 8 | Pipeline Jenkins (CI/CD RAG pipeline, MCP + agent, coordinator, stream jobs) | 2, 7 |

## 12. Giữ chi phí trong tầm kiểm soát

- Pool `gpu` tối thiểu 0 node; scale vLLM về 0 replica khi không demo.
- Buổi tối: scale các node pool về 0 (PD vẫn giữ), **không** `terraform destroy` cluster, để không mất dữ liệu PostgreSQL/MinIO.
- Cảnh báo ngân sách bằng Terraform (`budget/`) ngay từ bước 1.
- Không ghi con số chi phí vào tài liệu khi chưa xem hóa đơn thật.

## 13. Bằng chứng rubric thuộc phần hạ tầng

| Tiêu chí | Bằng chứng |
|---|---|
| IaC Terraform (GKE, cloud services) | Ảnh `terraform apply` từng thư mục + link `infra/terraform/` |
| Ansible lên VM | Ảnh `ansible-playbook` chạy xong + link `infra/ansible/roles/` |
| NGINX Ingress cho Grafana, Kibana, Jaeger, UI test agent, UI registry | Link các file Ingress/Policy + ảnh mở từng UI qua domain |
| Basic auth + rate limit; domain + HTTPS cho Web API | Ảnh hộp đăng nhập, mã 429 khi vượt rate limit, chứng chỉ hợp lệ trên `api.` |
| Vault | Ảnh secret trong Vault, ExternalSecret đồng bộ, Jenkins đọc credential từ Vault |
| Warm-up / agent fleet | Ảnh warm pool của Agent Substrate phục vụ nhiều agent với ít node |

## 14. Rủi ro và điểm chưa kiểm chứng

- **Link hướng dẫn trong rubric bị mất** khi trích workbook sang `rubric_raw.txt`: "theo hướng dẫn này", "theo tutorial này", "sử dụng cái này", "see here".
  Việc chọn vLLM, kagent `ModelConfig`, agent registry, KEDA/HPA và Agent Substrate trong thiết kế này là suy ra từ nội dung rubric, chưa đối chiếu với hướng dẫn gốc.
- **Quota L4 và máy trống** ở `asia-southeast1` chưa kiểm tra trên project.
- **gVisor:**
  - tương thích với kagent agent và sidecar chưa thử;
  - thông tin "GKE Sandbox không dùng cùng Istio" lấy từ tài liệu cũ.
- **Agent Substrate:** Google ghi mới dành cho workload không phải production; installer có thể tự dựng runtime gVisor riêng, nên phải đọc hướng dẫn cài trước khi chốt pool `agents`.
- **Ước lượng RAM** ở mục 6 chưa đo.
- **Đổi `DockerOperator` sang `KubernetesPodOperator`:** đây là thay đổi code DAG, ảnh hưởng mã định danh code của DP2/DP3 nếu chạm tới các file được hash.

## 15. Cần người dùng quyết định

1. **Domain** cho DNS/HTTPS (mua domain riêng và trỏ nameserver về Cloud DNS, hay dùng domain/subdomain có sẵn).
2. **Project GCP:** đã có billing chưa, quota L4 xin được chưa, ngân sách tối đa mỗi tháng để đặt cảnh báo.
3. **Link hướng dẫn gốc** của các mục rubric ở mục 14 (nếu có), để chốt đúng công cụ.

## 16. Để lại cho người triển khai

Phiên bản chart, kích thước PVC và số replica chính xác; tên model cụ thể (trong giới hạn ≤ 8B); chi tiết policy của agentgateway;
cấu trúc dashboard Grafana. Các phần này thuộc kế hoạch triển khai, không ảnh hưởng bố cục hạ tầng.

## Nguồn tham khảo

- [Ingress NGINX Retirement: What You Need to Know (Kubernetes, 11/2025)](https://kubernetes.io/blog/2025/11/11/ingress-nginx-retirement/)
- [Ingress NGINX: Statement from the Kubernetes Steering and Security Response Committees (01/2026)](https://www.kubernetes.io/blog/2026/01/29/ingress-nginx-statement/)
- [GKE Sandbox](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/sandbox-pods)
- [About Agent Substrate](https://docs.cloud.google.com/kubernetes-engine/ai-ml/about-agent-substrate) · [Install Agent Substrate on GKE](https://docs.cloud.google.com/kubernetes-engine/ai-ml/install-overview-substrate?hl=en)
- [Enable Agent Sandbox on GKE](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/how-install-agent-sandbox) · [kubernetes-sigs/agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox)
- [GPU regions and zones (GCP)](https://cloud.google.com/compute/docs/gpus/gpu-regions-zones)
- [kagent: BYO agentgateway](https://kagent.dev/docs/kagent/supported-providers/byo-agentgateway/) · [agentgateway + kagent](https://agentgateway.dev/docs/kubernetes/latest/integrations/agent-runtimes/kagent/)
