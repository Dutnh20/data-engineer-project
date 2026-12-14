# Hạ tầng EDAI-2

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T03: chốt version, kiểm tương thích | Xong ngày 2026-12-11 | Mục 1–3: số liệu lấy trực tiếp từ registry (Artifact Hub, PyPI, GitHub Releases, OCI `helm show chart`, Hugging Face, Jenkins plugins), tài liệu chính thức và mã nguồn Feast 0.69.0 |
| T01: truy cập GCP, quota 2 × L4, domain | Chờ người dùng | Mục 4: các bước cần làm |
| T04–T10 (Terraform, Ansible, Vault, nền cluster) | Chưa chạy | — |

Kế hoạch đầy đủ nằm ở [docs/plan/](../plan/00-executive-summary.md). File này sẽ được bổ sung phần Terraform, Ansible và Vault (R44, R45, R54) khi T04–T06 chạy xong.

## 1. Version đã chốt

Mọi version dưới đây đã được kiểm là tồn tại vào ngày 2026-12-11. Cột "Nguồn" cho biết lấy từ đâu.

**Nền cluster** (đã có trong `infra/helm/install.sh`)

| Thành phần | Version | Nguồn |
|---|---|---|
| Gateway API CRDs | v1.7.0 | Đã kiểm trước đó; khớp `GATEWAY_API_VERSION` trong `guides/env.sh` của llm-d v1.1.0 |
| External Secrets | 2.15.0 | OCI chart, đã kiểm trước đó |
| cert-manager | v1.21.3 | OCI chart; KServe cần ≥ v1.17.0 |
| kube-prometheus-stack | 95.0.0 | OCI chart |
| PushGateway | 3.11.2 | OCI chart |
| F5 NGINX Ingress | chart 2.9.2 | OCI chart |
| KEDA | chart 2.21.1 | Artifact Hub `kedacore/keda`, GitHub v2.21.1 |

**Logs và traces**

| Thành phần | Version | Nguồn |
|---|---|---|
| ECK operator | chart 3.6.0 | Artifact Hub `elastic/eck-operator`, GitHub v3.6.0 |
| Elasticsearch / Kibana | 9.5.7 | Docker Hub; ECK sẽ từ chối ngay lúc apply nếu không hỗ trợ (kiểm ở T09) |
| Fluent Bit | chart 0.59.0 (app 5.2.1) | Artifact Hub `fluent/fluent-bit` |
| OpenTelemetry Collector | chart 0.184.3 (app 0.166.0) | Artifact Hub `opentelemetry-helm/opentelemetry-collector` |
| Jaeger v2 | chart 4.21.0 (app 2.23.0) | Artifact Hub `jaegertracing/jaeger` |

**Dữ liệu**

| Thành phần | Version | Nguồn |
|---|---|---|
| CloudNativePG | chart 0.30.0 (operator 1.31.0) | Artifact Hub |
| Strimzi (KRaft) | 1.3.1 | Artifact Hub |
| Airflow (chart chính thức) | chart 1.22.0, Airflow 3.2.2 | Artifact Hub; xem quyết định D4 |
| DataHub | chart 1.1.16 (v1.10.0) + `datahub-prerequisites` 0.3.1 | `helm search repo datahub/` |
| Feast | 0.69.0 (Python ≥ 3.11); chart `feast-charts/feast-feature-server` 0.69.0 | PyPI, GitHub, `helm search repo feast-charts/` |

**ML**

| Thành phần | Version | Nguồn |
|---|---|---|
| MLflow | chart `community-charts/mlflow` 1.11.7 (server 3.16.0); client `mlflow` 3.18.1 | Artifact Hub, PyPI |
| Kubeflow Pipelines | 2.18.3 (kustomize `cluster-scoped-resources` + `env/dev`); SDK `kfp` 2.18.3 | GitHub, tài liệu cài đặt KFP |
| KServe | v0.21.0: OCI `oci://ghcr.io/kserve/charts/kserve-crd`, `kserve-resources`, `kserve-runtime-configs`; Python `kserve` 0.21.0 (Python < 3.14) | Tài liệu cài đặt KServe, PyPI |
| scikit-learn | 1.10.0 (Python ≥ 3.12) | PyPI |

**LLM**

| Thành phần | Version | Nguồn |
|---|---|---|
| llm-d | **v1.1.0** (thay `release-1.0`): GAIE v1.6.2, chart `oci://ghcr.io/llm-d/charts/llm-d-router-standalone` v1.1.0, EPP image v1.1.0 | GitHub release 2026-12-07, `guides/env.sh` tại tag v1.1.0, `helm show chart` |
| vLLM | **v0.34.0** (bản llm-d v1.1.0 đã test, trong `recipes/.../gpu-vllm/release`); v0.35.0 là bản mới nhất | llm-d recipe, GitHub vLLM |
| Model gốc | `Qwen/Qwen3-4B-Instruct-2507`, giấy phép Apache-2.0 | Hugging Face API |
| agentgateway | v1.8.1 (bản mới nhất) | GitHub, đã kiểm CRD trước đó |

**Agent**

| Thành phần | Version | Nguồn |
|---|---|---|
| kagent | CRDs + controller 1.0.1 (`oci://ghcr.io/kagent-dev/kagent/helm/kagent-crds`, `.../kagent`) | `helm show chart`, GitHub v1.0.1 |
| Agent Substrate | 1.0.0: `oci://ghcr.io/kagent-dev/substrate/helm/` gồm `substrate-crds`, `substrate-podcert`, `substrate-atelet`, `substrate` (namespace `ate-system`) | Tài liệu cài đặt kagent 1.x |
| agentregistry | chart + `arctl` 0.5.0 | `helm show chart`, GitHub release 2026-12-08 |
| Embedding | `intfloat/multilingual-e5-small`, giấy phép MIT | Hugging Face API |

**CI/CD, test, novel ideas**

| Thành phần | Version |
|---|---|
| Jenkins plugin `hashicorp-vault-plugin` | 384.vda_86ec66c537 (cần Jenkins core ≥ 2.479.3) |
| Chaos Mesh | chart 2.8.9 |
| Python cho service | 3.12: thỏa Feast (≥ 3.11), scikit-learn (≥ 3.12), KServe (< 3.14) |
| fastapi / pydantic / uvicorn / httpx | 0.167.0 / 2.14.4 / 0.56.0 / 0.29.0 |
| mcp (Python SDK) | 2.3.0 |
| prometheus-fastapi-instrumentator / prometheus-client | 8.1.1 / 0.26.0 |
| opentelemetry-sdk / instrumentation-fastapi, -httpx | 1.46.1 / 0.67b1 |
| pytest / pytest-cov / pytest-asyncio / respx | 9.2.0 / 7.1.0 / 1.5.0 / 0.23.1 |
| hypothesis / hypothesis-crosshair / crosshair-tool | 6.171.0 / 0.0.33 / 0.0.117 |
| mutmut / locust / ruff | 3.10.0 / 2.48.0 / 0.17.7 |
| ragas / langfuse / sentence-transformers | 0.4.4 / 5.3.0 / 6.3.0 |
| apache-airflow-providers-cncf-kubernetes / acryl-datahub / psycopg | 12.0.0 / 1.9.0.4 / 3.3.10 |

## 2. Phát hiện và quyết định thay đổi so với kế hoạch

| ID | Phát hiện | Quyết định |
|---|---|---|
| D1 | llm-d đã ra v1.1.0. Bản này dùng Gateway API v1.7.0, đúng bản cluster đang cài | Chốt llm-d v1.1.0 và vLLM v0.34.0 như recipe của llm-d. Overlay mặc định dùng `nvidia.com/gpu: 2` cho Qwen3-32B, nên phải đổi về 1 GPU + model 4B (rủi ro K-11). Overlay đã có sẵn `--enable-auto-tool-choice --tool-call-parser=hermes`, giúp giảm rủi ro K-12 |
| D2 | kagent 1.x cần Kubernetes **≥ 1.37**, vì Substrate dùng API `PodCertificateRequest` và `ClusterTrustBundle`. Tài liệu cũng ghi CI của kagent đang test trên 1.35 | Giữ kagent 1.x. Version GKE theo từng channel phải kiểm bằng `gcloud` ở T01, vì không đọc được trang tài liệu GKE (K-01) |
| D3 | kagent 1.x cần PostgreSQL ≥ 15 do mình cung cấp (chart không tự cài), có pgvector cho agent memory. Kết nối qua Secret `kagent-postgres-owner` / `-readwrite` (namespace `kagent`) và `substrate-postgres-owner` / `-readwrite` (namespace `ate-system`), dùng `sslmode=verify-full` | Dùng chung cluster CloudNativePG (T12) với database riêng. Các Secret lấy từ Vault `edai/kagent-db` qua ESO |
| D4 | EDAI-1 chạy Airflow 2.10.5. Chart chính thức 1.22.0 mặc định là Airflow 3.2.2 | Trên GKE dùng Airflow 3.2.2 và chuyển DAG sang Airflow 3 trong T14 (effort tăng từ 2 lên 3 ngày). Stack Compose local vẫn giữ 2.10.5 |
| D5 | Feast 0.69.0: Dask offline store đọc và ghi Parquet trên S3 qua `FileSource(s3_endpoint_override=...)`, xem `feast/infra/offline_stores/dask.py`. PostgreSQL offline store **không** hỗ trợ `offline_write_batch` | Offline store dùng `type: dask` + MinIO. Phương án dự phòng cũ trong K-04 (PostgreSQL offline store) bị bỏ vì sẽ hỏng push `ONLINE_AND_OFFLINE` (R12). Dự phòng mới là DuckDB offline store (có `offline_write_batch`) |
| D6 | Vector search của Feast vẫn ghi "Alpha/experimental". Postgres online store đã có `retrieve_online_documents_v2` trong mã nguồn. Cấu hình là `vector_enabled: true`, `vector_length` và `Field(vector_index=True, vector_search_metric="COSINE")` | Giữ thiết kế. Spike local 1 000 chunk ở T17 trước khi viết `rag-mcp` (K-05) |
| D7 | Agent trong kagent 1.x được expose qua A2A tại controller, cổng 8083, `POST /agents/{namespace}/{name}`, header `A2A-Version: 1.0`, mặc định **không xác thực**. Agent không có kiểu tool nào để gọi một agent A2A từ xa, chỉ có `mcp` và `subAgent` | Dùng phương án `a2a-delegate` (MCP tool tự viết) làm đường chính cho coordinator (K-03). Backend A2A của agentgateway trỏ vào `kagent-controller:8083` và định tuyến theo path từng agent. NetworkPolicy chỉ cho agentgateway gọi vào cổng 8083 |
| D8 | WorkerPool có `/scale` subresource; tài liệu kagent nói HPA dùng được | KEDA ScaledObject trỏ thẳng vào WorkerPool. Hạ K-07 xuống khả năng thấp; vẫn chạy spike ở T48 |
| D9 | agentregistry 0.5.0 vẫn ghi: "Agentregistry supports kagent v0.10.x. kagent v1.0.0 and newer are incompatible." Publish (`arctl apply`, `ar.dev/v1alpha1` `Agent` / `MCPServer`) tách khỏi bước deploy. UI/API không có cấu hình xác thực trong tài liệu | Giữ cách dùng registry làm catalog (K-02). UI chỉ mở qua NGINX có basic auth. MCPServer phải có image đã push trước khi `arctl apply` |
| D10 | Tên metric của agentgateway trong tài liệu khớp với dashboard `edai-llm`. Có thêm `agentgateway_mcp_requests_total{server,resource,method,outcome}`. Metrics ở cổng 15020 `/metrics`; tracing cấu hình bằng `AgentgatewayPolicy.spec.frontend.tracing`. Tài liệu không nói việc chia trọng số giữa hai backend A2A | Dùng `agentgateway_mcp_requests_total{method="tools/call"}` để đối chiếu R51. Chia trọng số A2A vẫn là `TO VERIFY` ở T62, dự phòng là chia traffic trong Job eval (K-13) |
| D11 | KServe 0.21 đổi tên chế độ "RawDeployment" thành **"Standard"** (`kserve.controller.deploymentMode=Standard`), không cần Istio và Knative | Dùng chế độ Standard. Cài bằng 3 chart OCI ở mục 1 |
| D12 | KFP 2.18 mặc định dùng SeaweedFS (không phải MinIO) cho object store và MySQL cho metadata | Giữ object store và DB đi kèm KFP cho artifact của chính KFP. MLflow vẫn lưu artifact trên MinIO |

## 3. Chưa kiểm được và cách xử lý

| Mục | Lý do | Kiểm ở |
|---|---|---|
| Version Kubernetes của từng channel GKE (Rapid/Regular có 1.37 chưa) | Không đọc được trang tài liệu GKE trong phiên này | T01, bằng `gcloud container get-server-config` |
| Zone có L4 trong `asia-southeast1` (Terraform đang dùng `asia-southeast1-b`) | Như trên | T01, bằng `gcloud compute accelerator-types list` |
| KEDA điều khiển WorkerPool | Mới có tài liệu HPA | Spike T48 |
| Chia trọng số A2A ở agentgateway | Tài liệu không nói | Spike T62 |
| Elasticsearch 9.5.7 với ECK 3.6.0 | Chưa đọc bảng hỗ trợ | Lúc apply ở T09 |
| Giao diện xác thực UI agentregistry | Tài liệu không nói | T50 (đã có basic auth ở NGINX) |

## 4. T01: truy cập GCP (cần người dùng làm)

Không cần cài gcloud lên Windows: chạy bằng image chính thức `gcr.io/google.com/cloudsdktool/google-cloud-cli:stable`.
Thông tin đăng nhập lưu trong Docker volume `gcloud-config`, không nằm trong repo.

1. Tạo (hoặc chọn) một project và gắn billing account trong Google Cloud Console.
2. Đăng nhập, chạy trong PowerShell. Lệnh in ra một URL; mở URL, đăng nhập rồi dán mã trả về:

   ```powershell
   docker volume create gcloud-config
   docker run -it --rm -v gcloud-config:/root/.config/gcloud gcr.io/google.com/cloudsdktool/google-cloud-cli:stable gcloud auth login --no-launch-browser
   docker run -it --rm -v gcloud-config:/root/.config/gcloud gcr.io/google.com/cloudsdktool/google-cloud-cli:stable gcloud auth application-default login --no-launch-browser
   ```

3. Xin quota trong Console: IAM & Admin → Quotas & System Limits, chọn region `asia-southeast1`:
   - quota GPU NVIDIA L4 = **2**;
   - quota GPU toàn cục (all regions) ≥ 2.

   Phần lý do ghi là đồ án môn học: phục vụ LLM inference và benchmark.
4. Chọn domain. Sau khi Terraform module `dns` chạy (T04), trỏ NS của domain về Cloud DNS.
5. Chép `infra/terraform/common.tfvars.example` thành `common.tfvars` (file này đã có trong `.gitignore`) rồi điền `project_id`, `billing_account`, `dns_domain`, `alert_email`, `authorized_cidrs`.

Sau bước 2, các lệnh kiểm tra sau chạy được (chỉ đọc). Phần T01 còn lại và các mục còn treo ở mục 3 sẽ được kiểm bằng chúng:

```bash
gcloud config set project <PROJECT_ID>
gcloud container get-server-config --zone asia-southeast1-b --format="yaml(channels)"
gcloud compute accelerator-types list --filter="name=nvidia-l4 AND zone~asia-southeast1"
gcloud compute regions describe asia-southeast1 --format="table(quotas.metric,quotas.limit)" | grep -i -E "L4|GPUS"
```
