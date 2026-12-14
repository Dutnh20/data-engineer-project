# EDAI-2 phần B: LLM Inference Platform

Phần này dựng nền tảng phục vụ LLM cho agent trên GKE, theo hạ tầng ở [edai2_infrastructure_design.md](edai2_infrastructure_design.md):

- model server vLLM trên một GPU L4;
- một custom model (LoRA text-to-SQL, hai phiên bản);
- agentgateway làm cổng duy nhất tới LLM;
- một cấu hình model toàn cục cho agent;
- benchmark, telemetry và A/B test giữa hai phiên bản.

**Trạng thái:** code và manifest đã viết xong và kiểm tra cục bộ (mục 11). **Chưa chạy trên GKE thật**, nên chưa có số benchmark và chưa có kết quả A/B.

## 1. Tóm tắt theo rubric

| Tiêu chí rubric | Cách làm | Code |
|---|---|---|
| Deploy LLM inference platform | vLLM v0.35.0, OpenAI-compatible, pool `gpu` (1 x L4) | [helm/llm-server/](../helm/llm-server/) |
| Setup a custom LLM model | Fine-tune LoRA tiếng Việt → SQL trên schema gold; v1 (rank 8, 1 epoch), v2 (rank 16, 3 epoch) | [llm/sql_dataset.py](../llm/sql_dataset.py), [llm/train_lora.py](../llm/train_lora.py), [jobs/train-lora.yaml](../infra/k8s/llm/jobs/train-lora.yaml) |
| Agent gateway + security & policy | agentgateway v1.8.1: API key theo client, rate limit request/token, chặn PII, ẩn model nội bộ | [infra/k8s/llm/agentgateway.yaml](../infra/k8s/llm/agentgateway.yaml) |
| Benchmark và tối ưu | `vllm bench serve`: so sánh cấu hình baseline và optimized, gọi thẳng vLLM và gọi qua gateway | [jobs/bench.yaml](../infra/k8s/llm/jobs/bench.yaml), [values-baseline.yaml](../helm/llm-server/values-baseline.yaml), [llm/bench_summary.py](../llm/bench_summary.py) |
| Global model config | kagent `ModelConfig` `edai-default` trỏ tới gateway, model `edai-chat` | [infra/k8s/llm/kagent-modelconfig.yaml](../infra/k8s/llm/kagent-modelconfig.yaml) |
| LLM telemetry | Metric của gateway và vLLM, dashboard Grafana | [llm-telemetry-dashboard.json](../infra/k8s/llm/llm-telemetry-dashboard.json) |
| A/B test các phiên bản LLM | Virtual model `edai-sql` chia 50/50; Job chấm điểm bằng cách chạy SQL thật | [llm/ab_eval.py](../llm/ab_eval.py), [jobs/ab-eval.yaml](../infra/k8s/llm/jobs/ab-eval.yaml) |

## 2. Thành phần và nơi chạy

| Thành phần | Namespace | Node pool | Lưu trữ | GPU |
|---|---|---|---|---|
| vLLM (`llm-server`) | `llm` | `gpu` | PVC 100 Gi `standard-rwo-retain`: cache model HF, không tải lại khi scale từ 0 | 1 x L4 |
| Job train LoRA | `llm` | `gpu`, chạy khi vLLM đã tắt | Dùng chung PVC cache; adapter lưu ở MinIO `s3://llm/adapters/` | 1 x L4 |
| Job benchmark, Job A/B eval | `llm` | `gpu`, chạy cạnh vLLM vì image ~10 GB đã có sẵn trên node | — | không |
| agentgateway controller | `agentgateway-system` | `platform` | — | không |
| agentgateway proxy (2 replica) | `agentgateway-system` | `serving` | — | không |
| kagent `ModelConfig` | `kagent` | — | — | — |
| PushGateway, Prometheus, Grafana | `monitoring` | `platform` | PVC Prometheus 30 Gi | không |

Chỉ có một GPU, nên train và serve không chạy cùng lúc. Hai phiên bản của A/B là hai LoRA adapter trên **cùng** base model trong **một** process vLLM.
Nhờ vậy A/B không cần thêm GPU.

## 3. Luồng request từ Agent đến LLM

```text
Agent (pod ns agents, kagent)                          Client ngoài cluster
  │ (1) ModelConfig edai-default:                         │ (0) https://llm.<domain>
  │     model=edai-chat, baseUrl=gateway,                 ▼
  │     key = Secret kagent-llm-key (từ Vault)          NGINX Ingress: TLS (cert-manager), rate limit 10 r/s theo IP
  ▼                                                       │
agentgateway proxy  POST /v1/chat/completions  Authorization: Bearer <key>  ◄──┘
  (2) Xác thực API key (Strict). Key không hợp lệ → 401. Metadata của key cho biết client (kagent, abeval, bench).
  (3) Rate limit theo client: 600 request/phút và 300.000 token/phút. Vượt → 429.
  (4) Chọn AgentgatewayModel theo trường "model":
        edai-chat → base model
        edai-sql  → virtual model, chọn theo trọng số 50/50: edai-sql-v1 hoặc edai-sql-v2
        edai-sql-v1 / edai-sql-v2 để Internal, client không gọi thẳng được
  (5) Prompt guard regex trên system prompt, messages và tool output:
        thẻ tín dụng, email, số điện thoại, số di động Việt Nam, số CCCD 12 chữ số → 451, request không tới vLLM
  (6) Transformation đổi "model" sang tên vLLM phục vụ: edai-base / edai-sql-v1 / edai-sql-v2
  ▼
Service llm-server.llm:8000
  NetworkPolicy: chỉ nhận từ agentgateway-system, monitoring, và pod cùng namespace (Job)
  (7) vLLM: base Qwen3-4B-Instruct-2507, LoRA chọn theo tên model; prefix cache dùng lại phần prompt chung
      Response có "model" (phiên bản đã trả lời) và "usage" (token input/output)
  ▼
agentgateway
  (8) Ghi metric: token in/out, TTFT, thời gian cả request, status (gắn nhãn client và model trả lời)
      Gửi trace OTLP tới otel-collector.tracing:4317
  ▼
Agent nhận response. Nếu có tool call: agent chạy tool rồi gửi vòng mới.
Output của tool lại đi qua bước (5), nên PII lấy được từ tool cũng bị chặn trước khi tới LLM.
```

Tại sao agent không gọi thẳng vLLM:

- **Một chỗ để đổi model.** Agent chỉ biết `edai-chat`. Đổi base model hoặc chuyển sang adapter khác thì sửa ở gateway, không sửa từng agent.
- **Một chỗ để áp policy.** Auth, quota, chặn PII và đo token nằm ở cùng một nơi.
- **Không vòng qua được.** NetworkPolicy của vLLM chặn mọi namespace khác, kể cả `agents`.

## 4. Model server (vLLM)

Values ở [helm/llm-server/values.yaml](../helm/llm-server/values.yaml); template ở [templates/](../helm/llm-server/templates/).

- **Model:** `Qwen/Qwen3-4B-Instruct-2507`.
  - Giấy phép Apache-2.0, không cần token Hugging Face.
  - Bản bf16 khoảng 8 GB, nên L4 24 GB còn khoảng 12 GB cho KV cache và LoRA.
  - Có tool calling (`--tool-call-parser hermes`), cần cho agent.
- **Custom model:** `--enable-lora` nạp hai adapter `edai-sql-v1`, `edai-sql-v2`.
  - Init container tải adapter từ MinIO bằng `mc mirror`, rồi kiểm tra có `adapter_config.json`.
  - Thiếu adapter thì pod không khởi động. Như vậy không có chuyện serve thiếu phiên bản mà không ai biết.
- **Deployment `Recreate`:** chỉ có một GPU. Rolling update sẽ treo vì pod mới không có GPU.
- **Probe `/health`:**
  - `startupProbe` cho tới 20 phút, đủ cho lần đầu tải model và scale node GPU từ 0;
  - readiness và liveness dùng cùng endpoint.
- **PodMonitor** scrape `/metrics`. ExternalSecret `llm-s3` lấy key MinIO từ Vault `secret/edai/llm-s3`.

## 5. Custom LLM model: LoRA text-to-SQL

- **Bài toán.** Câu hỏi tiếng Việt về dữ liệu bán hàng được dịch thành một câu SQL PostgreSQL chạy trên 5 bảng gold (`fact_orders`, `fact_order_items`, `dim_customer`, `dim_product`, `dim_date`). Đây là việc agent phân tích dữ liệu cần làm.
- **Dữ liệu** ([llm/sql_dataset.py](../llm/sql_dataset.py)): 18 mẫu câu hỏi. Mỗi mẫu có vài cách hỏi và nhiều bộ tham số (thành phố, tháng, quý, danh mục, top N...).
  - Tập eval là các bộ tham số **không có** trong train, và mẫu nào cũng có mặt ở cả hai tập. Vì vậy điểm eval đo được khả năng tổng quát hóa.
  - Kết quả: 264 mẫu train, 33 mẫu eval. Cả 165 câu SQL chuẩn khác nhau đều đã chạy thử được trên warehouse.
- **Train** ([llm/train_lora.py](../llm/train_lora.py)):
  - LoRA trên các projection attention và MLP;
  - loss chỉ tính trên câu SQL; system prompt và câu hỏi bị mask `-100`;
  - lưu kèm `train_meta.json` (tham số, loss, sha256 dữ liệu train), rồi đẩy lên MinIO.
- **Hai phiên bản cho A/B:** v1 có rank 8 và 1 epoch, v2 có rank 16 và 3 epoch. Cùng dữ liệu, nên A/B trả lời câu hỏi: v2 tốn hơn thì có đúng hơn không.

## 6. Agent gateway: security và policy

File: [infra/k8s/llm/agentgateway.yaml](../infra/k8s/llm/agentgateway.yaml).

| Policy | Cấu hình | Lý do |
|---|---|---|
| Xác thực | `apiKeyAuthentication: Strict`. Key lấy từ Vault `secret/edai/llm-api-keys`, mỗi client một key kèm metadata `client` | Biết request của ai; thu hồi từng client mà không ảnh hưởng client khác |
| Rate limit | 600 request/phút và 300.000 token/phút **cho mỗi client** (key CEL `apiKey.client`) | Một agent chạy vòng lặp lỗi không chiếm hết GPU của agent khác |
| Chặn PII | `promptGuard` regex, action `Reject`, mã 451, quét system prompt, messages và tool output | Dữ liệu cá nhân không đi vào LLM; mã 451 riêng để đếm tần suất bị chặn |
| Ẩn model nội bộ | `edai-sql-v1`/`v2` để `visibility: Internal`, client chỉ gọi `edai-sql` | Client không tự chọn nhánh, A/B mới không lệch |
| Đường vào | Proxy là `ClusterIP`; từ ngoài chỉ qua NGINX `llm.<domain>` (TLS + rate limit theo IP) | Một lớp bảo vệ trước gateway, chứng chỉ tự gia hạn |
| Telemetry | Nhãn `client` trên mọi metric; trace OTLP tới OpenTelemetry Collector | Đo token và độ trễ theo từng agent |

## 7. Global model configuration

File: [infra/k8s/llm/kagent-modelconfig.yaml](../infra/k8s/llm/kagent-modelconfig.yaml).

- `ModelConfig` **`edai-default`** (namespace `kagent`) dùng provider `OpenAI`, model `edai-chat`, `baseUrl` là `http://agentgateway-proxy.agentgateway-system.svc.cluster.local/v1`. Cấu hình này nối agent với inference platform qua gateway, không trỏ thẳng vào vLLM.
- **API key:** Secret `kagent-llm-key`, do ExternalSecret lấy từ đường dẫn `kagent.key` của Vault `secret/edai/llm-api-keys`. Đây là cùng nguồn mà gateway dùng để kiểm tra key, nên không có chỗ nào khác giữ key.
- **`allowedNamespaces`:** selector `edai.dev/agents=true`. Namespace `agents` đã gắn nhãn này trong [namespaces.yaml](../infra/k8s/base/namespaces.yaml). Mọi Agent ở đó trỏ `modelConfig: {name: edai-default, namespace: kagent}`.
- `temperature` 0.2 và `maxTokens` 1024 dùng chung cho mọi agent. Agent nào cần khác thì tạo `ModelConfig` riêng; rubric A/B cho agent sẽ dùng cách này.

## 8. LLM benchmark

**Cách đo:** `vllm bench serve`, dataset random.

- Mỗi request có prefix chung 1024 token, giống system prompt chứa schema, cộng 256 token input riêng và 128 token output (`--ignore-eos`).
- Số request đồng thời: 1, 4, 16, 64.
- Gọi thẳng vLLM để đo model server. Gọi qua gateway ở mức 1 và 16 để đo overhead của auth, prompt guard và đếm token; mức này giữ dưới rate limit.

| Cấu hình | Tham số | Kỳ vọng |
|---|---|---|
| baseline ([values-baseline.yaml](../helm/llm-server/values-baseline.yaml)) | không prefix caching, `max-num-batched-tokens=2048`, `max-num-seqs=32` | Mốc so sánh |
| optimized ([values.yaml](../helm/llm-server/values.yaml)) | prefix caching, KV cache fp8, `max-num-batched-tokens=8192`, `max-num-seqs=128` | TTFT thấp hơn khi prompt có phần chung; throughput cao hơn khi nhiều request đồng thời |

Chạy:

```bash
# optimized (cấu hình mặc định)
BENCH_CONFIG=optimized LLM_IMAGE=<registry>/edai-llm:<tag> \
  envsubst '${LLM_IMAGE} ${BENCH_CONFIG}' < infra/k8s/llm/jobs/bench.yaml | kubectl apply -f -
kubectl -n llm wait --for=condition=complete job/llm-bench-optimized --timeout=2h

# baseline
helm upgrade llm-server helm/llm-server -n llm -f helm/llm-server/values-baseline.yaml --wait --timeout 30m
BENCH_CONFIG=baseline LLM_IMAGE=<registry>/edai-llm:<tag> \
  envsubst '${LLM_IMAGE} ${BENCH_CONFIG}' < infra/k8s/llm/jobs/bench.yaml | kubectl apply -f -
kubectl -n llm wait --for=condition=complete job/llm-bench-baseline --timeout=2h
helm upgrade llm-server helm/llm-server -n llm --wait --timeout 30m   # trả lại optimized

# Gom kết quả thành bảng
(kubectl -n llm logs job/llm-bench-baseline; kubectl -n llm logs job/llm-bench-optimized) |
  python -m llm.bench_summary > docs/llm_benchmark_result.md
```

**Kết quả:** chưa có. Bảng sẽ nằm ở `docs/llm_benchmark_result.md` sau khi chạy trên GKE, với các cột: req/s, token ra/s, TTFT trung bình và p99, TPOT, E2E.
Kết luận tối ưu chỉ viết khi đã có số đo.

## 9. LLM telemetry

Dashboard **EDAI LLM telemetry** ([llm-telemetry-dashboard.json](../infra/k8s/llm/llm-telemetry-dashboard.json)) được [install.sh](../infra/helm/install.sh) nạp thành ConfigMap có nhãn `grafana_dashboard=1`. Chart agentgateway cài thêm dashboard có sẵn của nó (`monitoring.enabled`).

| Metric rubric yêu cầu | Nguồn | PromQL (rút gọn) |
|---|---|---|
| Token input, output, total mỗi request | agentgateway | `rate(agentgateway_gen_ai_client_token_usage_sum[5m]) / rate(..._count[5m])` theo `gen_ai_token_type`, `client`; total = tổng hai loại / số request |
| Tổng thời gian một lần sinh | agentgateway, vLLM | `histogram_quantile(0.95, ... agentgateway_gen_ai_server_request_duration_bucket)` |
| TTFT | agentgateway, vLLM | `histogram_quantile(0.95, ... agentgateway_gen_ai_server_time_to_first_token_bucket)` |
| Tần suất prompt bị chặn vì PII | agentgateway | `rate(agentgateway_requests_total{status="451"}) / rate(agentgateway_requests_total)`, kèm `agentgateway_guardrail_checks_total` |
| Thêm: tình trạng model server | vLLM | `vllm:kv_cache_usage_perc`, `vllm:num_requests_running/waiting`, tỷ lệ hit prefix cache |
| Thêm: kết quả A/B | PushGateway | `edai_llm_ab_accuracy`, `edai_llm_ab_sql_error_rate`, `edai_llm_ab_latency_p95_seconds` theo `variant` |

## 10. A/B test các phiên bản LLM

1. **Chia traffic tại gateway.** Client gọi `edai-sql`; virtual model chọn `edai-sql-v1` hoặc `edai-sql-v2` theo trọng số 50/50. Client không đổi gì và không tự chọn được nhánh.
2. **Biết nhánh nào trả lời.** vLLM trả tên adapter trong trường `model`, và gateway gắn nó vào nhãn `gen_ai_response_model`. Panel "A/B: request/s theo phiên bản" cho thấy tỷ lệ chia thật.
3. **Chấm điểm** ([llm/ab_eval.py](../llm/ab_eval.py), Job [ab-eval.yaml](../infra/k8s/llm/jobs/ab-eval.yaml)):
   - Mỗi câu eval được gửi 4 lần.
   - SQL trả về chạy trên warehouse bằng kết nối **read-only** có timeout 5 giây, và chỉ nhận một câu `SELECT`/`WITH`.
   - Kết quả so với kết quả của SQL chuẩn, không phân biệt thứ tự dòng.
   - Tính theo từng phiên bản: độ đúng, tỷ lệ lỗi SQL, độ trễ trung bình và p95, token output. Kết quả đẩy lên PushGateway rồi hiện ở hàng "A/B eval" của dashboard.
   - Câu mà SQL chuẩn trả về rỗng hoặc toàn 0/NULL thì không tính độ đúng, vì không phân biệt được đúng sai.
4. **Promote hoặc rollback.** Sửa `weight` trong `AgentgatewayModel` `edai-sql` (50/50 → 90/10 → 0/100) rồi `kubectl apply`; về sau Jenkins sẽ làm bước này.
   Phiên bản cũ vẫn được nạp trong vLLM, nên rollback chỉ là đổi trọng số lại.

Điểm A/B có ý nghĩa khi warehouse có dữ liệu trải đủ 12 tháng 2025 (bộ `ml_history`). Bộ smoke hiện tại chỉ có ngày 2025-01-01, nên phần lớn câu theo tháng hoặc quý sẽ bị loại khỏi phần chấm.

## 11. Chạy từ đầu

Điều kiện: phần A đã dựng xong (Terraform, Ansible, Vault). MinIO và warehouse đã chạy ở namespace `data` (bước 4 trong [mục 11 của thiết kế hạ tầng](edai2_infrastructure_design.md)).

```bash
# 1. Image cho các Job (train, bench, eval)
docker build -f llm/Dockerfile -t asia-southeast1-docker.pkg.dev/<project>/edai/edai-llm:<tag> .
docker push asia-southeast1-docker.pkg.dev/<project>/edai/edai-llm:<tag>

# 2. Secret trong Vault. Lệnh cụ thể nằm trong comment "vault kv put" của từng file:
#    edai/grafana, edai/ingress, edai/llm-s3, edai/llm-api-keys, edai/warehouse-reader

# 3. Nền cluster và LLM platform
EDAI_DOMAIN=edai.<domain> ACME_EMAIL=<email> INGRESS_IP=<ip từ terraform dns/> CLUSTER_ISSUER=letsencrypt-staging \
  infra/helm/install.sh

# 4. Custom model: các lệnh ở đầu infra/k8s/llm/jobs/train-lora.yaml (tắt vLLM, train, bật lại)
# 5. Benchmark (mục 8) và A/B (mục 10)
```

Kiểm tra policy của gateway bằng tay (key của client `bench`):

```bash
GW=https://llm.edai.<domain>/v1/chat/completions
curl -s -o /dev/null -w '%{http_code}\n' $GW -d '{"model":"edai-chat","messages":[{"role":"user","content":"hi"}]}'                       # 401
curl -s -H "Authorization: Bearer $KEY" $GW -H 'Content-Type: application/json' \
  -d '{"model":"edai-chat","messages":[{"role":"user","content":"Gọi cho tôi số 0912345678"}]}' -w '%{http_code}\n'               # 451
curl -s -H "Authorization: Bearer $KEY" $GW -H 'Content-Type: application/json' \
  -d '{"model":"edai-sql","messages":[{"role":"user","content":"Có bao nhiêu đơn bị hủy?"}]}' | jq .model                         # edai-sql-v1 hoặc v2
```

## 12. Đã kiểm chứng và chưa kiểm chứng

**Đã chạy cục bộ:**

- `python -m unittest tests.test_llm`: 9 test cho các phần sau.
  - Dataset tất định và eval không trùng train.
  - Tách SQL và chỉ nhận một câu SELECT.
  - Chuẩn hóa kết quả, chấm điểm theo phiên bản, percentile.
  - Mask loss chỉ trên câu trả lời.
  - Dòng RESULT và bảng benchmark.
  - Dashboard là JSON hợp lệ.
- Mọi câu SQL chuẩn của dataset chạy được trên warehouse local.
- `helm lint` và `helm template` chart `llm-server`.
- Server-side dry-run mọi manifest trong `infra/k8s/` và chart đã render, trên k3s v1.34 có đủ CRD:
  - Gateway API v1.7.0;
  - agentgateway v1.8.1;
  - kagent-crds 1.0.1;
  - External Secrets 2.15.0;
  - cert-manager v1.21.3;
  - Prometheus Operator (kube-prometheus-stack 95.0.0);
  - F5 NGINX 2.9.2.

  Server kiểm tra từng trường theo schema của CRD.
- `bash -n` cho script trong mọi Job và init container.
- Phiên bản các chart trong `install.sh` đã kiểm tra là tồn tại trên registry.

**Chưa kiểm chứng (cần GKE có L4):**

- vLLM khởi động với LoRA và KV fp8 trên L4.
- Train LoRA trong giới hạn bộ nhớ của Job.
- Tên metric agentgateway ở dạng histogram (`_sum`/`_count`/`_bucket`): suy ra từ tài liệu agentgateway, chưa thấy trên `/metrics` thật.
- `vllm bench serve` chạy trong image trên node GPU.
- Prompt guard bắt đúng các regex tiếng Việt.

## 13. Rủi ro

- **Một GPU.**
  - Train làm gián đoạn phục vụ.
  - Benchmark chạy cùng node với vLLM, nên client benchmark tranh CPU với server. Số đo đủ để so sánh hai cấu hình, nhưng không phải con số tuyệt đối.
- **kagent 1.0** cần Agent Substrate, PostgreSQL ngoài và Kubernetes ≥ 1.37 cho controller. `install.sh` mới cài CRD và `ModelConfig`; controller và Agent thuộc bước 7 của kế hoạch hạ tầng.
- **Trace:** gửi tới `otel-collector.tracing`, collector này thuộc bước 5 (observability). Chưa có collector thì gateway chỉ ghi log lỗi export, request vẫn chạy bình thường.
- **Key MinIO:** ghép vào URL `MC_HOST`, nên phải là chuỗi không có `@`, `/`, `:`. Khi tạo key cho `secret/edai/llm-s3`, chỉ dùng chữ và số.
