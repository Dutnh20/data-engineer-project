# Nền tảng LLM (EDAI-2, R03–R07)

Thiết kế gốc (cloud, L4): [docs/edai2_llm_platform.md](../edai2_llm_platform.md). File này ghi những gì đã chạy thật.

## 1. llm-d router + vLLM trên GPU local (T27, R03)

```mermaid
flowchart LR
  client[Client trong cluster] -->|"1. /v1/chat/completions"| envoy[Envoy<br/>llm-d-router-epp]
  envoy -->|"2. hỏi pod nào"| epp[EPP<br/>prefix cache + tải]
  envoy -->|"3. chuyển request"| vllm[vLLM v0.34.0<br/>Qwen3-4B FP8]
```

```bash
bash infra/local/cluster.sh llm           # router (chart llm-d-router-standalone v1.1.0) + helm/llm-server
bash loadtest/llm_router_check.sh         # /v1/models và 3 lần chat qua router
```

Kết quả ([llm_router_v1.txt](evidence/llm_router_v1.txt)):
- `/v1/models` trả 200; 3 lần chat trả 200 trong 0,31–0,75 s, trả lời đúng.
- Model gọi được tool (`finish_reason: tool_calls`) khi system prompt yêu cầu gọi tool trước, như prompt của các agent.
- VRAM dùng 6,6/8 GB.

**Cấu hình cho GPU 8 GB** ([infra/local/values/llm-server.yaml](../../infra/local/values/llm-server.yaml)). Windows giữ khoảng
1 GiB VRAM cho màn hình, nên lúc khởi động chỉ còn 6,88 GiB trống. Model FP8 chiếm 4,32 GiB.

| Lần thử | Kết quả |
|---|---|
| Cấu hình chung: 8192 token/lượt, 128 chuỗi | vLLM dừng: không còn block nào cho KV cache (CUDA graph 0,74 GiB) |
| 2048 token/lượt, 16 chuỗi | CUDA graph còn 0,10 GiB nhưng KV cache 0,21 GiB, chưa đủ 0,56 GiB cho một chuỗi 8192 |
| Thêm `--kv-cache-memory=1073741824` | Chạy: KV cache 14 528 token, 1,77 chuỗi 8192 cùng lúc |

**Giới hạn khi chạy local:**
- GPU chỉ đủ cho một model. Khi `llm-server` chạy thì Ollama (model của agent cho tới T34) không còn chỗ trên GPU.
- Tắt `llm-server` khi không dùng: `kubectl -n llm scale deploy/llm-server --replicas=0`.
- Lần đầu tải model (4,8 GB) mất 14 phút. Model nằm trong PVC `llm-server-model-cache` (giữ lại khi gỡ release), nên các lần sau
  chỉ mất khoảng 1 phút.
- Driver NVIDIA phải từ 580 trở lên: image vLLM build cho CUDA 13. Driver 560 báo "NVIDIA driver too old".

## 2. LLM gateway (T29, R05)

Mọi client gọi LLM qua `http://agentgateway-proxy.agentgateway-system.svc.cluster.local/v1`, model `edai-chat`. Gateway
([infra/k8s/llm/agentgateway.yaml](../../infra/k8s/llm/agentgateway.yaml)) chuyển tiếp tới router llm-d, không gọi thẳng pod vLLM.

| Kiểm tra | Kết quả |
|---|---|
| Có khoá API | 200 |
| Không có khoá, khoá sai | 401 |
| Prompt có email hoặc số điện thoại Việt Nam | 451, chặn ở gateway trước khi tới model |
| 1500 request trong 1 phút | 1197 qua, 303 bị 429 |

Bằng chứng: [llm_gateway_v1.txt](evidence/llm_gateway_v1.txt). Chạy lại: `bash loadtest/llm_gateway_check.sh`.

- Mỗi client (`kagent`, `abeval`, `bench`) có một khoá riêng, do `cluster.sh llm` sinh một lần vào Vault `secret/edai/llm-api-keys`.
- Giới hạn tính theo client và theo từng replica proxy: 600 request và 300 000 token mỗi phút. Có 2 replica nên trong một phút
  qua được khoảng 1200 request.
- `edai-sql-v1`, `edai-sql-v2` trỏ tới hai LoRA adapter của T30 (mục 5, 6).
- Secret `llm-clients` cho Job benchmark và A/B lấy từ Vault `secret/edai/llm-api-keys` và `secret/edai/warehouse-reader` (mục 7, 8).

## 3. ModelConfig chung cho mọi agent (T34, R07)

Ba agent (`data-agent`, `ml-rag-agent`, `coordinator`) dùng ModelConfig `edai-default`
([kagent-modelconfig.yaml](../../infra/k8s/llm/kagent-modelconfig.yaml)): model `edai-chat` qua LLM gateway, với khoá của client
`kagent`. Agent không biết vLLM ở đâu. Muốn đổi model cho mọi agent thì sửa `AgentgatewayModel edai-chat`.

- Câu hỏi mẫu qua vLLM: data-agent 5/5, ml-rag-agent 4/4, coordinator 3/3. Mỗi câu nhanh hơn khi dùng Ollama (data-agent 2–7,5 s,
  trước đây 6–10 s).
- Metric của gateway có nhãn `client="kagent"`: số request và số token vào/ra.
- Bằng chứng: [llm_modelconfig_v1.txt](evidence/llm_modelconfig_v1.txt).

**Hai lỗi đã gặp:**

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| Agent không Ready: "denied by allowedNamespaces" | ModelConfig chỉ cho namespace có nhãn `edai.dev/agents=true`; agent nằm ở `kagent` | Gắn nhãn cho namespace `kagent` trong [namespaces.yaml](../../infra/k8s/base/namespaces.yaml) |
| Câu hỏi về khách hàng bị 451 | Builtin `PhoneNumber` coi mọi dãy 8–9 chữ số là số điện thoại, nên chặn cả số tiền VND trong output tool | Bỏ builtin này, giữ regex số di động Việt Nam; thêm ca kiểm "số tiền VND phải qua" |

`temperature` đặt 0, giống cấu hình đã kiểm với Ollama. Nhánh B của thử nghiệm A/B (`data-agent-b`, ModelConfig `edai-variant-b`)
vẫn dùng Ollama.

## 4. Telemetry LLM (T32, R50)

Dashboard Grafana `edai-llm` ([llm-telemetry-dashboard.json](../../infra/k8s/llm/llm-telemetry-dashboard.json)) gồm hai nhóm:

- **Gateway:** request/s theo mã trả về (451, 429), token/s, token trung bình mỗi request theo client, TTFT p95, thời gian
  request p95, tỷ lệ bị chặn PII.
- **vLLM:** KV cache đã dùng, request đang chạy và đang chờ, tỷ lệ trúng prefix cache, token/s.

Cả 13 metric dashboard dùng đều có trong `/metrics` đang chạy. 15/18 truy vấn trả dữ liệu
([llm_telemetry_v1.txt](evidence/llm_telemetry_v1.txt), [ảnh](evidence/llm_dashboard_v1.png)). Ba truy vấn còn lại
(`edai_llm_ab_*`) do Job A/B đẩy lên PushGateway, nên có số sau T33.

TTFT chỉ đo được trên request stream (agent luôn stream), còn prefix cache chỉ có tác dụng với prompt dài từ 16 token trở lên.
Vì vậy `llm_gateway_check.sh` gửi thêm 2 lần gọi stream có chung một system prompt dài.

## 5. LoRA text-to-SQL v1/v2 (T30, R04)

```bash
bash infra/local/cluster.sh lora   # tắt vLLM, chạy Job train, đẩy adapter lên MinIO, bật lại vLLM (cả khi Job lỗi)
```

Hai phiên bản học trên cùng dữ liệu nhưng khác dung lượng, để A/B (T33) cho biết phần dung lượng thêm có đáng không:
- `edai-sql-v1`: rank 8, 1 epoch.
- `edai-sql-v2`: rank 16, 3 epoch.

Dữ liệu sinh từ [llm/sql_dataset.py](../../llm/sql_dataset.py): 18 mẫu câu hỏi tiếng Việt → SQL trên warehouse gold. Có
264 mẫu train và 33 mẫu eval; tập eval là các tổ hợp tham số không có trong tập train. Loss chỉ tính trên câu SQL.

| | v1 | v2 |
|---|---|---|
| Tham số train | 16,5 triệu (0,41 %) | 33,0 triệu (0,81 %) |
| Loss đầu → cuối | 1,51 → 0,098 | 1,32 → 0,00045 |
| Thời gian | 232 s | 696 s |
| Trên MinIO | `s3://llm/adapters/edai-sql-v1/` (63 MiB) | `s3://llm/adapters/edai-sql-v2/` (126 MiB) |

Bằng chứng: [evidence/llm_lora_train_v1.txt](evidence/llm_lora_train_v1.txt). Mỗi adapter có `train_meta.json` lưu loss
theo bước và sha256 của file train, nên biết adapter học từ dữ liệu nào.

**Khác bản cloud (L4 24 GB) vì GPU local chỉ 8 GB:**
- QLoRA: base `Qwen3-4B-Instruct-2507` bf16 nạp ở dạng NF4 4-bit (`--load-in-4bit`).
- Mỗi bước 1 mẫu, tích lũy gradient 16 bước. Batch hiệu dụng vẫn là 16, nhưng logits của 4 mẫu (vocab 151.936) không
  vừa VRAM.
- Job dùng thẳng image vLLM node đã có, cài `peft` và `bitsandbytes` lúc chạy, code lấy từ ConfigMap `llm-code`. Build
  [llm/Dockerfile](../../llm/Dockerfile) phải kéo image vLLM (khoảng 20 GB) về Docker của máy, mà disk D: không đủ.
- Adapter học trên base bf16 nhưng phục vụ trên bản FP8 (T28): cùng kiến trúc và cùng tên module nên vLLM nạp được. Sai
  khác nhỏ do lượng tử hoá được đo ở A/B.

Loss v2 gần 0 sau 3 epoch, có thể là học thuộc các mẫu câu. Tập eval gồm tổ hợp tham số chưa thấy sẽ cho biết mức tổng
quát hoá.

## 6. vLLM phục vụ hai adapter (T28, R04)

```bash
tools bash infra/helm/install.sh llm-serve   # hoặc cluster.sh llm; values local không còn tắt lora
bash loadtest/llm_lora_check.sh              # /v1/models qua router + 6 câu eval cho base, v1, v2
```

Chart [helm/llm-server](../../helm/llm-server) có init container `fetch-adapters`. Init container này `mc mirror` từng
adapter từ `s3://llm/adapters/<tên>/` bằng khoá `llm-s3`; khoá được ESO lấy từ Vault `secret/edai/llm-s3`. Sau đó vLLM
chạy với `--enable-lora --max-lora-rank=16 --max-loras=2` và `--lora-modules edai-sql-v1=… edai-sql-v2=…`. Tên adapter
cũng chính là tên model client gửi lên.

| Kiểm tra | Kết quả |
|---|---|
| `/v1/models` qua router llm-d | `edai-base`, `edai-sql-v1`, `edai-sql-v2` |
| VRAM | Model + bộ đệm LoRA 4,46 GiB, KV cache 1 GiB, CUDA graph 0,25 GiB; tổng 7,25/8 GB. Không phải giảm KV cache |
| 6 câu eval (tổ hợp tham số chưa có khi train), số câu khớp nguyên văn SQL mẫu | base 1/6, v1 4/6, v2 6/6 |

Bằng chứng: [evidence/llm_lora_serve_v1.txt](evidence/llm_lora_serve_v1.txt). Base model sai theo cách giống nhau ở
nhiều câu: lọc `status = 'completed'` thay vì `is_completed`, và lấy thành phố của khách (`dim_customer.city`) thay vì
thành phố giao hàng. Hai adapter học được đúng quy ước trong system prompt. Khớp nguyên văn là thước đo khắt khe: hai câu
v1 "sai" chỉ thừa một JOIN hoặc đổi thứ tự điều kiện. Độ chính xác khi chạy thật trên warehouse đo ở A/B (T33).

**Khác roadmap:** roadmap định gộp cấu hình vLLM vào overlay của llm-d và bỏ `helm/llm-server`. Từ T27, llm-d chạy chart
router standalone (EPP + Envoy) và chỉ cần biết pod vLLM qua label, nên giữ chart riêng cho vLLM. Chart này đã có đủ cache
PVC, adapter, cờ LoRA, probe và PodMonitor, không cần chuyển sang overlay.

## 7. A/B hai phiên bản LLM (T33, R53)

```bash
bash infra/local/cluster.sh llm-ab   # warehouse + role reader, Job llm-ab-eval, kết quả lên PushGateway
```

Client chỉ gọi model ảo `edai-sql`. Gateway chia 50/50 sang `edai-sql-v1` và `edai-sql-v2`, và trường `model` của
response cho biết nhánh nào đã trả lời. [llm/ab_eval.py](../../llm/ab_eval.py) gửi 33 câu eval × 4 vòng, rồi chạy từng
câu SQL do model sinh trên warehouse `edai_dw`:
- Kết nối read-only, timeout 5 s, role `reader` chỉ có quyền SELECT.
- Mật khẩu của `reader` sinh một lần vào Vault `secret/edai/warehouse-reader`.
- Kết quả được so với đáp án mẫu, không phân biệt thứ tự dòng.

| | edai-sql-v1 (r8, 1 epoch) | edai-sql-v2 (r16, 3 epoch) |
|---|---|---|
| Request gateway chia cho | 57 | 75 |
| Câu được chấm | 25 | 35 |
| Đúng khi chạy SQL thật | 80 % | 100 % |
| Lỗi SQL | 0 % | 0 % |
| Thời gian p95 / trung bình | 1,86 s / 1,36 s | 1,88 s / 1,43 s |
| Token trả lời trung bình | 54,3 | 55,6 |

Kết quả lên PushGateway (`edai_llm_ab_*{variant}`) và hiện ở nhóm "A/B eval" của dashboard `edai-llm`. Dashboard giờ đủ 18/18
truy vấn có dữ liệu. Bằng chứng: [evidence/llm_ab_v1.txt](evidence/llm_ab_v1.txt) và [ảnh](evidence/llm_dashboard_ab_v1.png).

**Quyết định: chọn v2.** v2 đúng hơn mà không chậm hơn hay tốn thêm token. Phần dung lượng thêm (rank 16, adapter 126 MiB)
chỉ tốn lúc train. Muốn promote thì đổi trọng số của `edai-sql` trong
[infra/k8s/llm/agentgateway.yaml](../../infra/k8s/llm/agentgateway.yaml) thành v1 0, v2 100; client không phải đổi gì. Repo
vẫn giữ 50/50 để chạy lại được thí nghiệm.

**Giới hạn:**
- Warehouse local chỉ có 12.000 đơn của ngày 2025-01-01, nên chỉ chấm các câu có đáp án mẫu khác rỗng hoặc 0 (60/132).
  Nên chạy lại trên warehouse đầy đủ trước khi bỏ hẳn v1.
- Trọng số là ngẫu nhiên theo từng request: 57/75 thay vì 66/66, vẫn nằm trong dao động bình thường.

## 8. Benchmark và tối ưu vLLM (T31, R06)

```bash
bash infra/local/cluster.sh llm-bench   # ~30 phút: đo cấu hình tối ưu, đổi sang cấu hình gốc, đo lại, trả về tối ưu
```

[Job benchmark](../../infra/local/k8s/bench.yaml) chạy `vllm bench serve` với 1, 4 và 16 request đồng thời. Job gọi thẳng vLLM và
gọi qua LLM gateway. Mỗi request gồm prefix chung 1024 token (giống system prompt chứa schema) cộng 256 token riêng, và trả
về 128 token. Hai cấu hình cùng 1 GiB KV cache, chỉ khác hai tối ưu:

| | Tối ưu ([llm-server.yaml](../../infra/local/values/llm-server.yaml)) | Gốc ([llm-server-baseline.yaml](../../infra/local/values/llm-server-baseline.yaml)) |
|---|---|---|
| Prefix caching | bật | tắt |
| KV cache | fp8, chứa 14.563 token | bf16, chứa 7.281 token |
| 16 đồng thời: token ra/s | **400** | 102 |
| 16 đồng thời: TTFT trung bình | **1,26 s** | 14,9 s |
| 4 đồng thời: token ra/s | **155** | 100 |
| 1 request: TTFT | **164 ms** | 533 ms |

Ở mức 16 đồng thời, cấu hình tối ưu cho throughput gấp 3,9 lần và TTFT thấp hơn 12 lần. Cấu hình gốc đầy KV cache từ khoảng 5
request, nên các request còn lại phải xếp hàng. Gateway không làm chậm: 394 so với 400 token/s. Cấu hình tối ưu đo hai lần,
hai kết quả chênh nhau dưới 1 %. Bằng chứng: [evidence/llm_bench_v1.txt](evidence/llm_bench_v1.txt).

**Lệch so với kế hoạch.** Kế hoạch so 1 với 2 replica sau router llm-d. Máy chỉ có 1 GPU, nên đo một replica với hai bộ tham số.
Bản cho cloud vẫn ở [infra/k8s/llm/jobs/bench.yaml](../../infra/k8s/llm/jobs/bench.yaml).

**Lưu ý khi chạy lại:**
- Tạm dừng monitoring, MCP server và tracing trước khi đo. Ở lần đo đầu, máy đọc lại trang từ đĩa 703 MB/s, nên kết quả bị huỷ.
  Lần đo dùng được có trung vị 14 MB/s.
- Cấu hình gốc phải hạ `max-model-len` xuống 4096. Lý do: 1 GiB KV bf16 không chứa nổi 8192 token, nên vLLM không khởi động.
