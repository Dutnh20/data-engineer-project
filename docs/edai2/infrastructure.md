# Hạ tầng EDAI-2

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T03: chốt version, kiểm tương thích | Xong ngày 2026-12-11 | Mục 1–3: số liệu lấy trực tiếp từ registry (Artifact Hub, PyPI, GitHub Releases, OCI `helm show chart`, Hugging Face, Jenkins plugins), tài liệu chính thức và mã nguồn Feast 0.69.0 |
| T01: truy cập GCP, quota 2 × L4, domain | Xong bằng AWS (thay GCP) và domain DuckDNS | Mục 6: domain công khai |
| T07: nền cluster trên k3d local | Xong ngày 2026-12-16 | Mục 5, [evidence/cluster_base_local_v1.txt](evidence/cluster_base_local_v1.txt) |
| T08 + T42: HTTPS qua NGINX trên local (Grafana basic auth + rate limit, Web API có API key) | Xong ngày 2026-12-20 | Mục 6, [evidence/ingress_https_v1.txt](evidence/ingress_https_v1.txt) |
| T04: Terraform trên AWS (EKS 1.37, 2 node, VM ops) | Xong ngày 2026-12-22 | Mục 7, [evidence/aws_terraform_v1.txt](evidence/aws_terraform_v1.txt) |
| T05 + T06: Ansible cho VM ops (Vault auto-unseal KMS, Jenkins, Langfuse), Vault nối với ESO trên EKS | Xong ngày 2026-12-22 | Mục 7, [evidence/aws_ops_vm_v1.txt](evidence/aws_ops_vm_v1.txt), ảnh [Jenkins](evidence/aws_jenkins_v1.png), [Vault](evidence/aws_vault_v1.png), [Langfuse](evidence/aws_langfuse_v1.png) |
| T08–T10 trên cloud (DNS/TLS, logs, traces) | Chưa chạy | EKS đã gỡ để không tốn tiền; đã chạy trên local |

Kế hoạch đầy đủ nằm ở [docs/plan/](../plan/00-executive-summary.md). Phần cloud chạy trên AWS (gói Free, region ap-southeast-2) thay cho GCP, xem mục 7.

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
| MLflow | chart `community-charts/mlflow` 1.11.7 (server 3.16.0); client `mlflow-skinny` 3.16.0 + `skops` 0.16.0 (T24: khớp server thay vì 3.18.1) | Artifact Hub, PyPI |
| Kubeflow Pipelines | 2.18.3 (kustomize `cluster-scoped-resources` + `env/platform-agnostic`, xem D13); SDK `kfp` 2.18.3 | GitHub, tài liệu cài đặt KFP |
| KServe | v0.21.0: OCI `oci://ghcr.io/kserve/charts/kserve-crd`, `kserve-resources` (T26: không cài `kserve-runtime-configs`, vì mặc định chart này không tạo gì và predictor là container riêng, không dùng ServingRuntime); Python `kserve` 0.21.0 (Python < 3.14) | Tài liệu cài đặt KServe, PyPI, `helm template` |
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
| D13 | (T23, 2026-12-16) Overlay `env/dev` của KFP 2.18.3 dùng image tag `:master` và có `proxy-agent` (inverse proxy chỉ chạy trên GCP). `env/platform-agnostic` cùng ref cố định mọi image ở `2.18.3` và bỏ proxy-agent | Dùng `env/platform-agnostic` |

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

## 5. T07: nền cluster trên k3d local

Cluster local là k3d + k3s 1.37 (gVisor, GPU qua CDI; `infra/local/cluster.sh up`). Một lệnh cài lớp nền:

```bash
k3d cluster start edai            # nếu cluster đang dừng
bash infra/local/cluster.sh base  # Vault + install.sh base, chạy lại nhiều lần được (sau mỗi lần start để unseal Vault)
```

`cluster.sh base` làm hai việc:

1. **Vault trong cluster** (chart `hashicorp/vault` 0.35.0, Vault 2.2.2, namespace `vault`), thay VM ops của cloud
   (T05). Cấu hình giống role Ansible `vault`: KV v2 ở `secret/`, policy `external-secrets` (cùng file
   `infra/ansible/roles/vault/files/external-secrets.hcl`), Kubernetes auth với role `external-secrets`.
   - Init bằng 1 key share. Root token và unseal key lưu ở `~/.edai/vault-local-init.json`, ngoài repo. Script đưa
     token vào pod qua stdin, nên không bao giờ nằm trên dòng lệnh hay trong output.
   - Mật khẩu admin Grafana được sinh ngẫu nhiên ngay trong pod Vault (`secret/edai/grafana`), chỉ sinh lần đầu.
     Muốn xem thì đọc secret `monitoring/grafana-admin`.
2. **`infra/helm/install.sh base`** chạy trong container `edai/local-tools` (helm, kubectl, envsubst), với
   `EDAI_TARGET=local`:

| Bước | Cloud | Local |
|---|---|---|
| StorageClass `standard-rwo-retain` | `infra/k8s/base/storageclass.yaml` | `infra/local/k8s/storageclass.yaml` (local-path, Retain) |
| ClusterSecretStore `vault` | `VAULT_SERVER=http://<ops_private_ip>:8200` | `http://vault.vault.svc:8200` |
| ClusterIssuer | Let's Encrypt staging/prod (HTTP-01) | CA tự ký `edai-local-ca` (chưa có domain; không gửi email lên Let's Encrypt) |
| kube-prometheus-stack | values chung | thêm `infra/local/values/kube-prometheus-stack.yaml`: tắt scrape etcd/scheduler/controller-manager/kube-proxy (k3s không mở), retention 3 ngày, PVC 5 Gi |
| NGINX Ingress | IP tĩnh, node pool `serving` | 1 replica (`infra/local/values/nginx-ingress.yaml`); node k3d được gắn nhãn `pool=serving` vì chart có JSON schema, không xóa được nodeSelector bằng `null`; IP do servicelb của k3s cấp |

Release nào có file `infra/local/values/<release>.yaml` thì được thêm file đó sau values chung. `install.sh` không tham số
vẫn chạy đủ các bước như trước. Thêm `base`, `ml`, `llm` hoặc `routes` để chạy từng phần (`ml` là MLflow, KFP và
KServe, xem [ml_platform.md](ml_platform.md)).

**Kết quả nghiệm thu** ([evidence/cluster_base_local_v1.txt](evidence/cluster_base_local_v1.txt)):

| Tiêu chí T07 | Kết quả |
|---|---|
| Mọi release `deployed` | vault 0.35.0, external-secrets 2.15.0, cert-manager v1.21.3, kube-prometheus-stack 95.0.0, prometheus-pushgateway 3.11.2, nginx-ingress 2.9.2 (controller 5.8.2); các release kagent/Substrate của T44 vẫn `deployed` |
| ClusterSecretStore `vault` | `Ready=True` (`Valid`) |
| ExternalSecret | `monitoring/grafana-admin` `SecretSynced`, có đủ key `admin-user`, `admin-password` |
| ClusterIssuer | `selfsigned`, `edai-local-ca` đều Ready |
| Pod | Mọi pod trong `vault`, `external-secrets`, `cert-manager`, `monitoring`, `ingress` đều Ready |
| Prometheus | 16 job, mọi target `up`, gồm apiserver, kubelet, node-exporter, kube-state-metrics, cert-manager, ESO, PushGateway |
| Grafana dùng secret từ Vault | Đăng nhập bằng secret đã đồng bộ trả 200, mật khẩu sai trả 401. Kiểm từ pod curl tạm lấy secret qua `secretKeyRef`, mật khẩu không ra khỏi cluster |
| NGINX | Service LoadBalancer `172.24.0.3:80/443`; `GET /` trả 404 vì chưa có route (route Grafana và TLS thuộc T08) |

Hai lỗi gặp khi chạy và cách sửa:
- Python trên Windows in token kèm `\r`, Vault báo "non-printable characters": `json_field` bỏ `\r`.
- `kagent install` (T44) đã cài Gateway API v1.7.0 bằng Helm release `gateway-api-crd`. Apply đè bằng server-side
  apply thì tranh field với Helm. Nay `install.sh` chỉ apply khi cluster chưa có đúng bản v1.7.0.
- Chart NGINX có JSON schema nên từ chối `nodeSelector: null`: gắn nhãn `pool=serving` cho node k3d thay vì xóa key.

**Chưa làm hoặc để task sau:**
- Prometheus chưa scrape NGINX: chart mới mở cổng metrics, chưa tạo ServiceMonitor. Làm cùng dashboard ở T58.
- Cổng 443 của NGINX, domain local, TLS, basic auth và rate limit: xong ở T08 (mục 6).
- Bản cloud: `infra/k8s/base/storageclass.yaml` vẫn là StorageClass của GKE. Khi apply EKS (T04) phải đổi sang
  `ebs.csi.aws.com` gp3.

## 6. T08 + T42: HTTPS qua NGINX trên local (R37, R42, R43)

```bash
bash infra/local/cluster.sh routes   # chạy lại được; cluster tạo trước T08 sẽ được thêm cổng 443 (k3d cluster edit)
```

`cluster.sh routes` làm các bước sau:
1. Map `127.0.0.1:443` vào loadbalancer của k3d. Chỉ nghe trên máy này, không mở ra mạng LAN. `cluster.sh up` đã có
   sẵn cổng này cho cluster tạo mới.
2. Sinh một lần vào Vault, không in ra:
   - `secret/edai/ingress`: user `admin`, mật khẩu ngẫu nhiên, dòng htpasswd SHA-512;
   - `secret/edai/web-api-keys`: key của client `web-client`.
3. Chạy `install.sh routes` với `EDAI_DOMAIN=edai.localhost`. Trình duyệt và curl tự trỏ `*.localhost` về máy mình,
   nên không cần sửa file hosts hay dùng DNS bên ngoài.
4. Chờ chứng chỉ Ready, rồi xuất chứng chỉ CA (công khai) ra `~/.edai/edai-local-ca.crt`.

| Route | Bảo vệ | Đích |
|---|---|---|
| `https://grafana.edai.localhost` | Basic auth (Policy `ingress/basic-auth`, htpasswd từ Vault) + `ui-rate-limit` 20 r/s, burst 400 theo IP; sau đó vẫn phải đăng nhập Grafana | `kube-prometheus-stack-grafana` |
| `https://api.edai.localhost/v1/` | API key trong header `X-API-Key` (Policy `mcp/api-key`, Secret kiểu `nginx.org/apikey` từ Vault). Chỉ mở `/v1/`: `/mcp`, `/metrics`, `/healthz`, `/docs` trả 404 | REST của `feature-mcp` (Web API của R43) |
| `https://llm.edai.localhost` | `rate-limit` 10 r/s; API key do agentgateway kiểm | LLM gateway, chưa có backend cho tới T29 |

Chứng chỉ do cert-manager cấp qua `tls.cert-manager` của VirtualServer. Local dùng `edai-local-ca`, cloud dùng
Let's Encrypt. Route `api.` không giới hạn theo IP, vì Locust (T41) chạy từ một máy.

**Kết quả nghiệm thu** ([loadtest/ingress_check.sh](../../loadtest/ingress_check.sh); evidence:
[evidence/ingress_https_v1.txt](evidence/ingress_https_v1.txt)):

| Tiêu chí | Kết quả |
|---|---|
| Chứng chỉ hợp lệ | `issuer=CN=edai-local-ca`, SAN đúng host, `openssl -verify_return_error` qua; không có CA thì curl báo `SEC_E_UNTRUSTED_ROOT` |
| Grafana không có / sai mật khẩu (R37, R42) | 401 / 401; đúng mật khẩu: `/api/health` 200 |
| Grafana chịu burst (R42) | 700 request song song: 424 qua (200), 276 bị 429 (burst 400; đo lại 2026-12-21) |
| Web API (R43) | Không key 401, sai key 403, đúng key 200; id không hợp lệ 422 (Pydantic) |
| Không lộ endpoint nội bộ | `/mcp`, `/metrics`, `/healthz`, `/docs` qua `api.` đều 404 |

**Mở trên trình duyệt:** import `~/.edai/edai-local-ca.crt` vào "Trusted Root Certification Authorities" của user
Windows (certmgr.msc). Việc này là quyết định của người dùng: CA đó ký được chứng chỉ cho mọi tên miền. Không import
thì trình duyệt báo chứng chỉ không tin cậy, nhưng vẫn vào được nếu bấm bỏ qua. Mật khẩu basic auth nằm ở Vault
`secret/edai/ingress`.

**Domain công khai (T01).** `bash infra/local/cluster.sh domain edaidu.duckdns.org` tạo thêm một bản của mọi route trên
`*.edaidu.duckdns.org`, dùng chung một chứng chỉ wildcard của Let's Encrypt; route `*.edai.localhost` giữ nguyên. Chứng chỉ xin
bằng DNS-01 qua API của DuckDNS, nên không phải mở cổng nào ra internet. Token nằm ở `~/.edai/secrets/duckdns_token`, khóa riêng
và chứng chỉ ở `~/.edai/acme-letsencrypt/`, đều ngoài repo. Kết quả: [evidence/public_domain_v1.txt](evidence/public_domain_v1.txt).
- DNS trỏ về `127.0.0.1`: ai cũng phân giải được tên, nhưng chỉ máy chạy cluster mở được dịch vụ. Lên cloud thì đổi bản ghi A.
- Không tự gia hạn: chạy lại lệnh trên khi chứng chỉ gần hết hạn (90 ngày).

**Giới hạn:**
- Ở local, NGINX thấy IP của loadbalancer k3d thay vì IP client thật, nên mọi client dùng chung một bucket rate limit.
  Trên cloud cần `externalTrafficPolicy: Local` hoặc PROXY protocol để giữ IP client.
- Chỉ map cổng 443: chuyển hướng HTTP sang HTTPS chỉ có tác dụng trên cloud.
- Curl của Git Bash dùng Schannel, phải thêm `--ssl-no-revoke` vì CA local không có CRL. Chuỗi chứng chỉ vẫn được
  xác minh.
- Kibana, Jaeger, kagent UI và registry UI (R38–R41) có route cùng basic auth: `kibana.`, `jaeger.`, `agents.`, `registry.<domain>`.
- Bản cloud cần domain thật (T01) và Let's Encrypt (`CLUSTER_ISSUER=letsencrypt-*`).

## 7. T04–T06: AWS (R44, R45, R54)

Cloud chạy trên tài khoản AWS gói Free, region `ap-southeast-2`. GPU và vLLM vẫn ở máy local, nên EKS chỉ có một node group
`platform` (2 × m7i-flex.large). Terraform và Ansible đều chạy trong Docker, máy Windows không cần cài.

```bash
# Terraform: state trên S3, khoá bằng file .tflock. Thứ tự dựng:
infra/aws/tf.sh bootstrap apply    # bucket state, chạy một lần
for m in budget network iam registry storage eks vm; do infra/aws/tf.sh $m apply; done
# Ansible (image edai/ansible:14.7.0): khoá SSH ~/.ssh/edai_aws, secret sinh ra nằm ở ~/.edai/secrets, ngoài repo
EDAI_OPS_HOST=<ops_public_ip> infra/ansible/run.sh -i inventory/aws.yml playbooks/ops.yml \
  -e gke_host=<endpoint của eks> -e gke_ca_cert=<ca_certificate của eks, base64>
```

| Kiểm tra | Kết quả |
|---|---|
| Apply eks + vm | 13 + 1 resource, khoảng 12 phút (control plane EKS mất 8 phút 41 giây) |
| Plan lại cả 7 module | `No changes`, exit 0 |
| `kubectl get nodes` | 2 node Ready, v1.37.4-eks; mọi pod `kube-system` Running (VPC CNI, CoreDNS, EBS CSI, Pod Identity) |
| Ansible | `failed=0`; chạy lại lần 3 chỉ 1 task `changed` |
| Vault | `Seal Type awskms`; restart container thì Vault tự mở, không cần nhập key |
| Jenkins, Langfuse | `/login` 200, `/api/public/health` OK; đăng nhập UI qua SSH tunnel (ảnh) |
| Vault ↔ EKS | ESO trên EKS đăng nhập Vault của VM bằng Kubernetes auth; `ClusterSecretStore vault` Valid, `ExternalSecret grafana-admin` SecretSynced |
| `vault kv list secret/edai` | `grafana`, `langfuse`. Các path khác chỉ được tạo khi dịch vụ dùng chúng được deploy lên EKS |

Hai lỗi gặp khi chạy và cách sửa:
- Vault không đọc được cấu hình: thư mục `config` là `root:root 0750`, mà Vault chạy bằng uid 100, gid 1000. Nay thư mục
  thuộc nhóm 1000 nên Vault đọc được nhưng không sửa được cấu hình của chính nó.
- VM không gọi được EKS API qua endpoint private (timeout): security group do EKS tạo chỉ nhận traffic từ chính nó. Đã
  thêm rule mở cổng 443 từ security group của VM (`api_from_ops` trong `infra/aws/eks`), dùng cho Jenkins và cho Vault TokenReview.

**Vào UI trên VM:** từ ngoài chỉ có cổng 22 mở, cho IP trong `authorized_cidrs`; trong VPC mở thêm 8200 (Vault) và 3000
(Langfuse) cho pod EKS. Các UI là HTTP nên vào qua SSH tunnel:
`ssh -i ~/.ssh/edai_aws -L 18080:10.10.0.10:8080 -L 18200:10.10.0.10:8200 -L 3000:10.10.0.10:3000 ubuntu@<ops_public_ip>`,
rồi mở `http://localhost:18080`, `:18200`, `:3000`. Langfuse cần đúng cổng 3000 vì `NEXTAUTH_URL` là `localhost:3000`.
Mật khẩu admin nằm ở `~/.edai/secrets/` (Jenkins: `jenkins-admin`, Langfuse: `langfuse-langfuse_admin_password`, user
`admin@edai.local`). Root token Vault nằm ở `~/.edai/secrets/vault-init.json`.

**Chi phí và gỡ:** EKS 0,10 USD/giờ, mỗi m7i-flex.large 0,1197 USD/giờ, IPv4 public 0,005 USD/giờ mỗi địa chỉ, cộng EBS gp3.
Tổng khoảng 0,49 USD/giờ, tức khoảng 11,7 USD/ngày, trừ vào 100 USD tín dụng. Không có NAT Gateway hay load balancer.
Chụp bằng chứng xong thì gỡ theo thứ tự `vm` → `eks` (`infra/aws/tf.sh <module> destroy`), giữ network/iam/registry/storage/budget
vì gần như không tốn tiền. Đã gỡ `vm` và `eks` lúc 22:52 ngày 2026-12-22, sau khoảng 1,5 giờ chạy (khoảng 0,7 USD).

**Giới hạn:**
- Jenkins trên cloud lấy code từ GitHub, mặc định nhánh `main`. Job `base-check` chỉ chạy xanh sau khi các commit T52 đã được push
  và `EDAI_GIT_BRANCH` trỏ đúng nhánh.
- `infra/k8s/base/storageclass.yaml` vẫn là StorageClass của GKE. Trên EKS, add-on EBS CSI đã tạo StorageClass gp3 mặc định.
- ESO trên EKS được cài tắt `serviceMonitor` vì EKS chưa có kube-prometheus-stack. Phần còn lại của `install.sh base` (NGINX cần
  load balancer, tốn tiền) chưa cài lên EKS.
