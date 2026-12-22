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
- `edai-sql-v1`, `edai-sql-v2` trỏ tới LoRA adapter chưa có (T30).
- Secret `llm-clients` cho Job benchmark và A/B chưa đồng bộ được, vì Vault thiếu `secret/edai/warehouse-reader` (cần ở T31, T33).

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
