# Hướng dẫn chạy dự án từ đầu đến cuối

Tài liệu này đi theo đúng thứ tự phụ thuộc: chuẩn bị máy → EDAI-1 (sinh dữ liệu, pipeline Bronze/Silver/Gold, streaming,
DataHub) → EDAI-2 trên cluster k3d (feature store, RAG, ML, MCP, LLM, agent, observability, CI/CD) → kiểm tra → tạm dừng
và bật lại. Mỗi bước có lệnh, cách kiểm và tài liệu chi tiết để đọc thêm.

- EDAI-1 chạy trong **PowerShell**; EDAI-2 chạy trong **Git Bash** (các script `.sh`).
- Lần đầu dựng toàn bộ mất khoảng một ngày, phần lớn là tải image, build và train. Bật lại các lần sau mất khoảng 10 phút.
- Máy 16 GB RAM **không chạy được mọi thứ cùng lúc**: bật từng phần theo mục 6.

## 0. Chuẩn bị máy

| Cần có | Ghi chú |
|---|---|
| Windows 11, Docker Desktop (WSL2, Linux containers) | Bật Docker khi làm, tắt khi xong (mục 5) |
| Git for Windows (có Git Bash), VS Code | |
| `k3d`, `kubectl` | Cho cluster EDAI-2 |
| Python 3 trên Windows | `cluster.sh` dùng để đọc file JSON |
| Driver NVIDIA (GPU 8 GB) | Cho vLLM; không có GPU thì bỏ mục 2.5 |
| Ổ đĩa | Bộ nhỏ cần vài GB; bộ 100 GB cần hơn 100 GB; disk Docker của EDAI-2 khoảng 145 GB |

Giới hạn RAM và swap của VM Docker đặt trong `%USERPROFILE%\.wslconfig`:

```ini
[wsl2]
memory=12GB
processors=16
swap=16GB
swapFile=C:\\wsl\\swap.vhdx
```

Trong thư mục repo:

```powershell
cd D:\edai-synthetic-generator
if (!(Test-Path .env)) { Copy-Item .env.example .env }   # mật khẩu demo; đổi trước khi dùng thật
```

Secret của EDAI-2 không nằm trong repo: khóa Vault ở `%USERPROFILE%\.edai\vault-local-init.json` (do `cluster.sh base` tạo),
các secret khác trong Vault; khóa AWS ở `%USERPROFILE%\.aws` (profile `edai`). Không commit, không gửi các file này cho ai.

## 1. EDAI-1: dữ liệu và pipeline (PowerShell)

### 1.1 Sinh bộ nhỏ và kiểm tra

```powershell
docker compose build generator
docker compose run --rm generator offline --config configs/smoke.json --out /data/smoke
docker compose run --rm generator validate --out /data/smoke --checksums
```

Kết quả validator phải có `"passed": true` (2 000 khách, 12 000 đơn). Chi tiết: [README](../README.md) mục
"Chạy lần đầu trên Windows bằng Docker".

### 1.2 Đưa dữ liệu lên MinIO (nguồn)

```powershell
docker compose up -d minio
docker compose run --rm generator upload --out /data/smoke --prefix synthetic/smoke
```

Mở <http://localhost:9011> (tài khoản trong `.env`), bucket `source-department` có `synthetic/smoke/...` và `_READY.json`.

Sinh lại cùng cấu hình bằng phiên bản `pyarrow` khác thì nội dung bảng giống nhau nhưng file Parquet khác từng byte. Upload vào prefix cũ sẽ bị
từ chối: chọn `--prefix` mới và đổi Variable `edai_source_prefix` theo.

### 1.3 Chuỗi DP1 → DP2 → DP3 bằng Airflow

```powershell
docker compose -f compose.yaml -f compose.spark.yaml build spark-job
docker compose -f compose.yaml -f compose.airflow.yaml build airflow
docker compose -f compose.yaml -f compose.airflow.yaml up -d --force-recreate minio airflow
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp1_ingest_bronze
```

Mở <http://localhost:8085>. DP1 xong sẽ tự kích hoạt DP2 (Silver, Gold) rồi DP3 (bảng feature `feat_customer_orders_90d`).
Mỗi DAG có bước validate; DAG xanh là đạt. Chi tiết: [pipeline_01_bronze.md](pipeline_01_bronze.md),
[pipeline_02_silver.md](pipeline_02_silver.md), [pipeline_03_gold.md](pipeline_03_gold.md),
[pipeline_04_airflow.md](pipeline_04_airflow.md).

### 1.4 Streaming qua Kafka

```powershell
docker compose up -d --wait kafka
docker compose run --rm generator plan-stream --out /data/smoke --orders 2000
docker compose run --rm generator produce --out /data/smoke --speed 60 --fresh-topics
docker compose run --rm generator consume --out /data/smoke --limit 100 --timeout 30
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp4_stream_kafka   # Kafka -> Silver, khử trùng event_id
```

Chi tiết và cách thử độ trễ thật: [pipeline_05_stream.md](pipeline_05_stream.md), [run_windows.md](run_windows.md).

### 1.5 DataHub (lineage, ownership)

```powershell
docker compose -f compose.datahub.yaml up -d --wait
```

Mở <http://localhost:9002>. Cách đẩy lineage và assertion: [data_governance.md](data_governance.md).

### 1.6 Bộ dữ liệu cho ML và bộ 100 GB

Model ML (mục 2.3) cần lịch sử dài hơn bộ nhỏ: profile `ml_history` (20 000 khách, 200 000 đơn trong khoảng một năm).

```powershell
docker compose run --rm generator offline --config configs/ml_history.json --out /data/ml_history
docker compose run --rm generator validate --out /data/ml_history
docker compose run --rm generator upload --out /data/ml_history --prefix synthetic/ml_history
```

Trên UI Airflow, dùng "Trigger DAG w/ config" cho `edai_dp1_ingest_bronze` với config dưới đây. DP1 tự chạy DP2 rồi DP3 và
chuyển tiếp cả cấu hình snapshot (36 mốc, cách nhau 7 ngày):

```json
{"source_prefix":"synthetic/ml_history","bronze_version":"ml_v1","silver_version":"ml_v1","gold_version":"ml_gold_v1",
 "feat_version":"ml_feat_v1","feat_snapshots":"36","feat_snapshot_step_days":"7"}
```

Bộ 100 GB chỉ cần cho tiêu chí dung lượng của EDAI-1, không cần cho EDAI-2: [README](../README.md) mục
"Sinh đủ 100GB và tiếp tục khi bị dừng" và [large_data.md](large_data.md).

## 2. EDAI-2 trên cluster k3d (Git Bash)

Mọi bước nằm trong [infra/local/cluster.sh](../infra/local/cluster.sh); helm và các CLI khác chạy trong image
`edai/local-tools:dev`, nên máy không cần cài helm. Mỗi lệnh chạy lại nhiều lần được.

### 2.1 Nền: cluster, Vault, ingress, monitoring

```bash
docker compose -p edai-synthetic -f compose.yaml -f compose.feast.yaml up -d minio feast-pg   # MinIO, PostgreSQL/pgvector
bash infra/local/cluster.sh up      # cluster k3d "edai" (k3s 1.37, GPU)
bash infra/local/cluster.sh base    # Vault (tự khởi tạo), External Secrets, cert-manager + CA local, Prometheus/Grafana, NGINX
bash infra/local/cluster.sh link    # Service minio.data và postgres.data trỏ ra hai container Compose
```

Kiểm: `kubectl --context k3d-edai get pods -A` không còn pod lỗi. Chi tiết: [edai2/infrastructure.md](edai2/infrastructure.md).

### 2.2 Feature store và RAG pipeline

```bash
docker build -t edai/feature-repo:dev feature_repo
docker build -t edai/rag-tasks:dev -f pipelines/rag/Dockerfile pipelines
docker compose -p edai-synthetic -f compose.yaml -f compose.airflow.yaml --profile airflow up -d airflow
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_rag_pipeline        # văn bản -> chunk -> embedding -> Feast
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_feast_materialize   # bản feature của mục 1.3 -> online store
```

Kiểm: DAG xanh trên <http://localhost:8085>; bước `validate` của RAG in `golden_recall_at_5`. Chi tiết:
[edai2/rag_pipeline.md](edai2/rag_pipeline.md), [edai2/feature_store.md](edai2/feature_store.md).

### 2.3 ML: MLflow, Kubeflow Pipelines, KServe

```bash
bash infra/local/cluster.sh ml      # MLflow, KFP, KServe (chế độ Standard)
bash infra/local/cluster.sh train   # pipeline KFP 6 bước: load -> split -> train -> evaluate -> MLflow -> cổng promotion
bash infra/local/cluster.sh serve   # model mang alias production -> image edai/purchase-model:<version> -> InferenceService
```

Xem UI: `kubectl --context k3d-edai -n kubeflow port-forward svc/ml-pipeline-ui 8080:80` (<http://127.0.0.1:8080>) và
`kubectl --context k3d-edai -n ml port-forward svc/mlflow 5000:80` (<http://127.0.0.1:5000>). Chi tiết:
[edai2/ml_platform.md](edai2/ml_platform.md).

### 2.4 MCP server, Web API và HTTPS

```bash
bash infra/local/cluster.sh mcp      # feature-mcp, rag-mcp, ml-mcp, a2a-delegate + MCP gateway
bash infra/local/cluster.sh routes   # NGINX: HTTPS cho Grafana, Kibana, Jaeger, UI agent, registry, Web API (*.edai.localhost)
```

Kiểm HTTPS, basic auth, API key và rate limit. Script cần hai giá trị trong Vault (cách đọc ở mục 3); `read -s` không hiện
chữ khi gõ và không lưu vào lịch sử lệnh:

```bash
read -rsp 'basic auth (user:password): ' EDAI_BASIC_AUTH; echo; export EDAI_BASIC_AUTH
read -rsp 'API key: ' EDAI_API_KEY; echo; export EDAI_API_KEY
bash loadtest/ingress_check.sh       # chỉ in mã HTTP, không in mật khẩu
```

Chi tiết: [edai2/mcp_services.md](edai2/mcp_services.md), [edai2/security.md](edai2/security.md).

### 2.5 LLM: llm-d + vLLM, LoRA, benchmark, A/B

```bash
bash infra/local/cluster.sh llm         # router llm-d + vLLM (Qwen3-4B FP8) + LLM gateway; trước đó tắt KFP và MCP cho đủ RAM
bash loadtest/llm_router_check.sh
bash infra/local/cluster.sh lora        # train LoRA v1/v2, nạp vào vLLM
bash infra/local/cluster.sh llm-bench   # khoảng 30 phút: cấu hình tối ưu so với cấu hình gốc
bash infra/local/cluster.sh llm-ab      # A/B hai bản LoRA, kết quả lên Grafana
```

Chi tiết: [edai2/llm_platform.md](edai2/llm_platform.md).

### 2.6 Agent: kagent, KEDA, A2A, agentregistry

```bash
bash infra/local/cluster.sh kagent          # kagent 1.x + Agent Substrate (sandbox gVisor)
bash infra/local/cluster.sh sandbox-check   # 8 kiểm tra egress của sandbox
bash infra/local/cluster.sh agents          # WorkerPool, KEDA, ba agent, A2A gateway
bash infra/local/cluster.sh registry        # agentregistry + đăng ba agent
bash infra/local/cluster.sh golden data-agent
bash infra/local/cluster.sh golden ml-rag-agent
bash infra/local/cluster.sh golden coordinator
bash infra/local/cluster.sh a2a-check       # 9 kiểm tra quyền gọi agent, không cần LLM
bash infra/local/cluster.sh scale-check wp-specialists   # KEDA 2 -> 4 -> 2 worker
bash infra/local/cluster.sh fleet-check     # 20 phiên chat, đo warm-up
```

Chi tiết: [edai2/agent_platform.md](edai2/agent_platform.md).

### 2.7 Observability

```bash
bash infra/local/cluster.sh observability   # Elasticsearch, Kibana, Fluent Bit, OTel Collector, Jaeger (khoảng 2,5 GB RAM)
bash infra/local/cluster.sh obs-check       # log mọi namespace, quyền tối thiểu, span thử
bash infra/local/cluster.sh trace-check     # một câu hỏi = một trace; từ trace ID tìm ra log
bash infra/local/cluster.sh ab              # A/B hai cấu hình model của data-agent
```

Chi tiết: [edai2/observability.md](edai2/observability.md).

### 2.8 CI/CD: Jenkins, Langfuse

```bash
bash infra/local/cluster.sh jenkins    # Jenkins + registry localhost:5000; UI http://localhost:8088 (mật khẩu admin trong Vault)
bash infra/local/cluster.sh langfuse   # prompt của agent (label production)
bash infra/local/cluster.sh stream     # Kafka + feast-server cho job streaming
```

Jenkins tự quét commit mỗi 2 phút và chỉ chạy job có đường dẫn bị commit đụng tới; cũng có thể bấm **Build Now**. Các job:
`rag-pipeline`, `data-agent`, `ml-rag-agent`, `coordinator`, `stream-features`, `ml-model`, `drift-api`, `dp1`, `dp2`, `dp3`, `unit-tests`,
`base-check`. Chi tiết: [edai2/cicd.md](edai2/cicd.md), [final/cicd.md](final/cicd.md).

### 2.9 Hai ý tưởng mới

```bash
bash infra/local/cluster.sh rag-eval   # cổng Ragas: faithfulness, context recall trên 50 câu golden
bash infra/local/cluster.sh chaos      # Chaos Mesh: kill pod và trễ mạng, đo fallback và SLA
```

Chi tiết: [edai2/novel-ideas.md](edai2/novel-ideas.md).

### 2.10 Sheet final: drift, train lại, A/B

Cần xong mục 2.3, 2.4 và KEDA ở mục 2.6. Dữ liệu có drift: `configs/ml_drift.json`, sinh và chạy DP1 → DP3 như mục 1.6 ([data_drift.md](final/data_drift.md)).

```bash
bash infra/local/cluster.sh mesh    # Istio ambient: chỉ ml-mcp gọi được model; chia request cho hai version
bash infra/local/cluster.sh mcp     # cài lại ml-mcp để nó vào mesh
bash infra/local/cluster.sh drift   # Knative Eventing + Web API drift-api, kèm phân phối tham chiếu của model production
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_drift   # đo drift của bản feature mới nhất, có drift thì train lại
```

Chi tiết: [web_api.md](final/web_api.md), [drift_retrain.md](final/drift_retrain.md), [mesh_ab.md](final/mesh_ab.md), [cicd.md](final/cicd.md).

## 3. Mở giao diện

Các địa chỉ HTTPS dùng CA tự ký của cluster: nhập file `%USERPROFILE%\.edai\edai-local-ca.crt` vào "Trusted Root
Certification Authorities" của Windows để trình duyệt tin. Tài khoản basic auth và API key nằm trong Vault
(`secret/edai/ingress`, `secret/edai/web-api-keys`).

| Giao diện | Địa chỉ |
|---|---|
| Grafana | <https://grafana.edai.localhost> |
| Kibana | <https://kibana.edai.localhost> |
| Jaeger | <https://jaeger.edai.localhost> |
| UI thử agent (kagent) | <https://agents.edai.localhost> |
| agentregistry | <https://registry.edai.localhost> |
| Web API (cần API key) | <https://api.edai.localhost> |
| Airflow | <http://localhost:8085> |
| MinIO | <http://localhost:9011> |
| DataHub | <http://localhost:9002> |
| Jenkins | <http://localhost:8088> |

Đọc một secret từ Vault. Root token đi qua stdin, không nằm trên dòng lệnh và không ghi vào pod; đổi
`secret/edai/ingress` thành đường dẫn cần đọc (mật khẩu Jenkins: `secret/edai/jenkins/admin`):

```bash
python -c "import json,os; print(json.load(open(os.path.expanduser('~/.edai/vault-local-init.json')))['root_token'])" \
  | tr -d '\r' | kubectl --context k3d-edai -n vault exec -i vault-0 -- \
  sh -c 'read -r VAULT_TOKEN && export VAULT_TOKEN && vault kv get secret/edai/ingress'
```

**Domain công khai (tùy chọn).** Có chứng chỉ Let's Encrypt nên trình duyệt tin ngay, không phải cài CA. Tạo subdomain ở
<https://www.duckdns.org> với IP `127.0.0.1`, lưu token vào `~/.edai/secrets/duckdns_token`, rồi chạy (mỗi 90 ngày chạy lại một lần):

```bash
bash infra/local/cluster.sh domain edaidu.duckdns.org   # thêm https://<tên>.edaidu.duckdns.org cho mọi giao diện ở trên
```

## 4. Bảng lệnh kiểm

| Phần | Lệnh | Đạt khi |
|---|---|---|
| Dữ liệu EDAI-1 | `docker compose run --rm generator validate --out /data/smoke --checksums` | `"passed": true` |
| Test Python | `python -m pytest` trong image của từng service (xem tài liệu từng phần) | Coverage ≥ 90 % ở MCP server |
| HTTPS, auth | `bash loadtest/ingress_check.sh` | 401 khi thiếu key, 200 khi có |
| LLM | `bash loadtest/llm_router_check.sh` | `/v1/models` và 3 lần chat đều HTTP 200 |
| Agent | `bash infra/local/cluster.sh golden <agent>` | `N/N conversations passed` |
| Hai Web API | `VAULT_INIT=~/.edai/vault-local-init.json bash loadtest/web_api_check.sh` | Mọi dòng `ok` |
| Quyền gọi model | `bash loadtest/mesh_check.sh` | 6/6 |
| Quyền A2A | `bash infra/local/cluster.sh a2a-check` | 9/9 |
| Log, trace | `bash infra/local/cluster.sh obs-check` / `trace-check` | exit 0 |
| Tài liệu | `python scripts/check_docs.py` | `OK: docstring, link và ảnh đều đạt` |

Bằng chứng của các lần chạy đã làm nằm trong [docs/edai2/evidence/](edai2/evidence/); bảng truy vết rubric:
[plan/16-requirement-traceability-matrix.md](plan/16-requirement-traceability-matrix.md).

## 5. Tạm dừng và bật lại

**Tạm dừng** (giải phóng RAM, không mất dữ liệu):

```bash
k3d cluster stop edai
docker compose -p edai-synthetic stop
docker compose -p edai-ci stop
docker compose -p edai-langfuse stop
```

Sau đó thoát Docker Desktop và chạy `wsl --shutdown` trong PowerShell.

**Bật lại:**

```bash
# 1. Mở Docker Desktop, chờ chạy xong
docker compose -p edai-synthetic start minio feast-pg
k3d cluster start edai            # nếu treo khi node đã Ready thì đóng lệnh này, cluster vẫn chạy
bash infra/local/cluster.sh base  # Vault khóa lại sau mỗi lần dừng; lệnh này mở khóa (chạy lại phần còn lại cũng không sao)
docker compose -p edai-ci start   # Jenkins + registry
bash infra/local/cluster.sh link
docker start edai-synthetic-airflow-1
kubectl --context k3d-edai get pods -A | grep -v -E 'Running|Completed'   # pod Unknown: xóa để chúng tạo lại
```

## 6. RAM và ổ đĩa trên máy 16 GB

- Không bật cùng lúc log (Elasticsearch, Kibana), monitoring, ba agent và LLM. Trước khi chạy agent, tắt log và monitoring
  (lệnh ở [edai2/observability.md](edai2/observability.md) mục 5); trước khi train hoặc chạy CI ML, tắt vLLM
  (`kubectl --context k3d-edai -n llm scale deploy/llm-server --replicas=0`).
- Phần final: không bật Kubeflow cùng lúc với Knative, KEDA và Prometheus. Train xong thì tắt namespace `kubeflow` và `kubeflow-system`, rồi mới
  bật `knative-eventing` và `keda`. Bật chúng đúng lúc đang A/B thì request quá giờ và cổng A/B sẽ từ chối model mới.
- Không để `kserve-controller-manager` về 0: thiếu nó thì pod predictor không tạo lại được.
- Dấu hiệu máy thiếu RAM: MCP tool timeout, `kubectl` báo "TLS handshake timeout", test trượt lung tung. Khi đó kết quả không
  phản ánh code; đóng bớt ứng dụng rồi chạy lại.
- Pod được dùng swap nhờ [90-swap.conf](../infra/local/k3s-node/90-swap.conf) trong image node (kubelet `LimitedSwap`), trừ Vault và các pod
  critical. Đo cùng một cụm, đủ mọi dịch vụ, sau khi vLLM sẵn sàng: đọc lại đĩa 89 -> 14 MB/s, RAM còn trống 2,5 -> 4,0 GB.
  Cụm tạo trước ngày 02/01/2027 chưa có file này. Thêm một lần, file giữ nguyên qua các lần tắt bật:

  ```bash
  bash infra/local/cluster.sh base          # Vault thành pod critical
  kubectl --context k3d-edai -n vault delete pod vault-0
  MSYS_NO_PATHCONV=1 docker cp infra/local/k3s-node/90-swap.conf \
    k3d-edai-server-0:/var/lib/rancher/k3s/agent/etc/kubelet.conf.d/90-swap.conf
  k3d cluster stop edai && k3d cluster start edai
  bash infra/local/cluster.sh base          # mở khóa Vault
  ```

- Disk Docker (`docker_data.vhdx`) chỉ lớn lên. Xóa image cũ xong phải compact mới lấy lại chỗ trên ổ: thoát Docker,
  `wsl --shutdown`, rồi chạy `diskpart` với quyền admin:
  `select vdisk file="<đường dẫn docker_data.vhdx>"`, `attach vdisk readonly`, `compact vdisk`, `detach vdisk`.
- Commit đụng tới nhiều thư mục sẽ làm Jenkins build nhiều image; kiểm chỗ trống trước hoặc tạm dừng Jenkins.

## 7. AWS (tùy chọn, có tốn tiền)

Terraform chạy trong Docker qua [infra/aws/tf.sh](../infra/aws/tf.sh), khóa lấy từ profile `edai`:

```bash
cd infra/aws
./tf.sh bootstrap apply   # bucket state, rồi lần lượt: budget -> network -> iam, registry, storage -> eks -> vm
./tf.sh eks plan          # luôn xem plan và chi phí trước khi apply
```

EKS và VM tính tiền theo giờ: chỉ dựng khi cần chụp bằng chứng, xong thì gỡ theo thứ tự vm → eks → storage, registry, iam →
network (giữ bootstrap và budget). Chi tiết: [edai2/infrastructure.md](edai2/infrastructure.md).

## 8. Sự cố thường gặp

| Hiện tượng | Cách xử lý |
|---|---|
| Pod báo lỗi lấy secret, Vault `sealed: true` | Chạy `bash infra/local/cluster.sh base` để mở khóa |
| Pod `Unknown` sau khi bật lại | Xóa pod đó (`kubectl delete pod --force --grace-period=0`) |
| MCP server không tới được MinIO hoặc Postgres | Container Compose đổi IP: `bash infra/local/cluster.sh link` |
| MinIO báo `XMinioStorageFull` | Ổ D: gần đầy: xóa image cũ rồi compact disk Docker (mục 6) |
| Golden check trượt vì timeout | Thiếu RAM: tắt log, monitoring, các ứng dụng khác rồi chạy lại |
| Chỉ câu hỏi RAG đầu tiên sau khi bật cụm trượt | `rag-mcp` chưa nóng, quá hạn 2 giây: chạy lại |
| `helm.exe` hoặc `python.exe` trong `.venv` bị Windows chặn | Dùng các lệnh qua `cluster.sh` (helm chạy trong container) |
