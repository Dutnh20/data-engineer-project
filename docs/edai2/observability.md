# Observability EDAI-2 (T09, T10, T58–T62)

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T58: dashboard Web API và MCP server (R46) | Xong ngày 2026-12-21 (k3d local) | Mục 1, [evidence/dashboards_v1.txt](evidence/dashboards_v1.txt) |
| T59: dashboard tài nguyên tính toán theo namespace (R47) | Xong ngày 2026-12-21 (k3d local) | Mục 2, [evidence/dashboards_v1.txt](evidence/dashboards_v1.txt) |
| T09: log mọi namespace trong Kibana (R38, R48) | Xong ngày 2026-12-21 (k3d local) | Mục 3, [evidence/observability_v1.txt](evidence/observability_v1.txt), [ảnh Kibana](evidence/kibana_ui_v1.png) |
| T10: trace trong Jaeger (R39, R49) | Xong ngày 2026-12-21 (k3d local) | Mục 4, [evidence/observability_v1.txt](evidence/observability_v1.txt), [ảnh Jaeger](evidence/jaeger_trace_v1.png) |
| T60: từ trace ID tìm ra log | Xong ngày 2026-12-21 (k3d local) | Mục 5, [evidence/observability_v1.txt](evidence/observability_v1.txt) |
| T61: dashboard agent (R51) | Xong ngày 2026-12-21 (k3d local) | Mục 6, [evidence/agent_telemetry_v1.txt](evidence/agent_telemetry_v1.txt), [ảnh](evidence/agent_dashboard_v1.png) |
| T62: A/B agent (R52) | Xong ngày 2026-12-21 (k3d local) | Mục 7, [evidence/agent_ab_v1.txt](evidence/agent_ab_v1.txt), [ảnh](evidence/agent_ab_dashboard_v1.png) |

```bash
bash infra/local/cluster.sh base   # monitoring + dashboard compute
bash infra/local/cluster.sh mcp    # MCP server + dashboard Web API
bash infra/local/cluster.sh observability   # Elasticsearch, Kibana, Fluent Bit, OTel Collector, Jaeger
bash infra/local/cluster.sh obs-check       # log mọi namespace, quyền tối thiểu, span thử (~5 giây)
bash infra/local/cluster.sh trace-check     # một câu hỏi = một trace, trace ID -> log (~45 giây, cần LLM)
bash infra/local/cluster.sh ab              # A/B hai nhánh của data-agent (~3-5 phút, cần LLM)
# Grafana: https://grafana.edai.localhost (basic auth của NGINX, rồi đăng nhập Grafana), tìm "EDAI"
```

**Cách nạp dashboard.** Dashboard là file JSON trong [infra/k8s/monitoring/](../../infra/k8s/monitoring/). Hàm
`dashboard` trong [infra/helm/install.sh](../../infra/helm/install.sh) tạo ConfigMap ở namespace `monitoring` với nhãn
`grafana_dashboard=1`. Sidecar của Grafana (kube-prometheus-stack 95.0.0) tự nạp, không cần bấm import. Datasource
uid `prometheus`.

**Kiểm tra.** [scripts/dashboard_check.py](../../scripts/dashboard_check.py) chạy từng truy vấn của mọi panel trên
Prometheus (`$__range` thay bằng 15m). Kết quả trả exit 1 nếu có truy vấn rỗng. Lệnh dưới đây cần
`kubectl -n monitoring port-forward svc/kube-prometheus-stack-prometheus 9090:9090`:

```bash
python scripts/dashboard_check.py http://127.0.0.1:9090 infra/k8s/monitoring/edai-web-api-dashboard.json \
  infra/k8s/monitoring/edai-compute-dashboard.json
```

## 1. T58: Web API và MCP server (R46)

Nguồn: cả 3 MCP server dùng `prometheus-fastapi-instrumentator` qua
[services/common/edai_service/app.py](../../services/common/edai_service/app.py) (bỏ `/healthz`, `/readyz`, `/metrics`).
Prometheus scrape qua PodMonitor do chart [helm/mcp-server](../../helm/mcp-server/) tạo. Dashboard `edai-web-api` lọc `namespace="mcp"`.

| Panel | Metric |
|---|---|
| Request/s theo service và endpoint | `rate(http_requests_total[1m])` theo `job, handler` |
| Tổng request trong khoảng thời gian | `increase(http_requests_total[$__range])` |
| Tỉ lệ lỗi 5xx và 4xx | `status="5xx"` (hoặc 4xx) / tổng. Viết `(lỗi or tổng * 0) / tổng` để hiện 0 khi chưa có lỗi |
| Độ trễ p50 / p95 / p99 | `histogram_quantile` trên `http_request_duration_highr_seconds_bucket` theo `job` |
| Lời gọi MCP tool/s | `edai_mcp_tool_calls_total` theo `tool, caller, status` |
| Lỗi và fallback của tool | `edai_mcp_tool_errors_total` theo `tool, error_type` |

**Giới hạn độ trễ.** Instrumentator có hai histogram. `http_request_duration_seconds` có nhãn `handler` nhưng chỉ có
bucket 0,1 / 0,5 / 1 s, nên mọi request nhanh đều bị nội suy thành khoảng 50 ms. `http_request_duration_highr_seconds`
có bucket nhỏ nhất 10 ms nhưng không có nhãn `handler`. Dashboard dùng bản highr, theo `job`. Dưới 10 ms con số vẫn là
nội suy; số chính xác lấy từ báo cáo Locust ([locust_sla.html](evidence/locust_sla.html)).

Kết quả 2026-12-21: Locust 90 s qua HTTPS (2 582 request, 0 lỗi) và `loadtest/rollout_probe.py` 120 s (4 020 lời gọi,
0 lỗi). Cả 9 truy vấn đều có dữ liệu.

## 2. T59: tài nguyên tính toán (R47)

Nguồn: cAdvisor (kubelet) và node-exporter có sẵn trong kube-prometheus-stack. Dashboard `edai-compute` cộng theo
namespace; các dashboard có sẵn "Kubernetes / Compute Resources / *" vẫn dùng được để xem theo pod.

| Panel | Metric |
|---|---|
| CPU (core) theo namespace | `rate(container_cpu_usage_seconds_total{container!="", image!=""}[5m])` |
| RAM (working set) | `container_memory_working_set_bytes` |
| Mạng nhận / gửi | `container_network_receive/transmit_bytes_total` (gửi vẽ âm) |
| Ghi đĩa của container | `container_fs_writes_bytes_total` |
| Đĩa của node còn trống | `node_filesystem_avail_bytes`, bỏ tmpfs/overlay/squashfs |
| Node: CPU và RAM đang dùng | node-exporter |

Kết quả 2026-12-21: cả 8 truy vấn đều có dữ liệu (15 namespace).

**Chưa có:** hàng GPU (DCGM exporter). Hàng này thêm ở T32 cùng telemetry LLM, khi vLLM chạy được trên GPU (T27).

## 3. T09: log (R38, R48)

```
stdout của mọi container -> Fluent Bit (DaemonSet) -> Elasticsearch, data stream logs-k8s-edai -> Kibana
```

| Thành phần | Cấu hình |
|---|---|
| ECK 3.6.0, Elasticsearch và Kibana 9.5.8 | [elastic.yaml](../../infra/k8s/observability/elastic.yaml): 1 node, heap 512 MB, chỉ quản namespace `logging` |
| Fluent Bit 5.2.2 | [fluent-bit.yaml](../../infra/helm/values/fluent-bit.yaml): đọc `/var/log/containers`, gắn nhãn Kubernetes |
| Giữ log | ILM `logs-7d`: đổi index sau 1 ngày hoặc 5 GB, xoá sau 7 ngày ([elastic-setup.yaml](../../infra/k8s/observability/elastic-setup.yaml)) |
| Kibana | Data view `logs-k8s-*`, hai tìm kiếm lưu sẵn: "Lỗi theo service" và "Log theo trace_id" |

**Dòng log JSON** được tách vào một field `app` kiểu `flattened`, ví dụ `app.level`, `app.trace_id`. Mỗi ứng dụng đặt tên
field tuỳ ý mà không làm phình mapping hay xung đột kiểu. Dòng gốc vẫn ở `message`.

**Quyền.** Mỗi client một user, mật khẩu sinh ngẫu nhiên vào Vault `secret/edai/elastic`: `fluent-bit` chỉ ghi được
`logs-k8s-*`, `jaeger` chỉ dùng `jaeger-*`, `kibana-viewer` chỉ đọc. NetworkPolicy chặn các namespace khác tới cổng 9200.
Người đã qua basic auth của NGINX vào Kibana bằng `kibana-viewer`.

**Giới hạn tần suất.** Lần mở đầu, Kibana và Grafana tải hơn 200 file tĩnh cùng lúc. Với burst 100 của `ui-rate-limit`, 96
file của Kibana và 37 file của Grafana bị 429 nên trang không lên. Burst nay là 400, tốc độ vẫn 20 request/giây.

## 4. T10: trace (R39, R49)

```
agent, gateway, service -> OTel Collector (4317 gRPC, 4318 HTTP) -> Jaeger -> Elasticsearch (jaeger-*)
                                         \-> metric từ span (traces_*) -> Prometheus
```

| Nguồn trace | Bật ở đâu |
|---|---|
| 4 MCP server | `OTEL_EXPORTER_OTLP_ENDPOINT` trong [helm/mcp-server/values.yaml](../../helm/mcp-server/values.yaml) |
| MCP gateway và A2A gateway | Policy `mcp-frontend` trong [gateway.yaml](../../infra/k8s/mcp/gateway.yaml) |
| kagent controller và agent | `config.telemetry`, `config.runtimeDefaults.telemetry` (`cluster.sh kagent`) |

Collector dùng bản `contrib`, vì bản `k8s` không có exporter Prometheus. Jaeger UI không có xác thực, nên NetworkPolicy chỉ
cho NGINX (có basic auth) tới cổng giao diện.

**Dữ liệu khách không vào trace.** kagent ghi tham số và kết quả của mỗi lời gọi tool vào span. Collector xoá hai thuộc tính
đó (`gcp.vertex.agent.tool_call_args`, `gcp.vertex.agent.tool_response`) trước khi lưu; `trace-check` kiểm lại điều này. Câu
hỏi và câu trả lời của người dùng vốn không có trong span.

**Giới hạn đã biết**
- Jaeger báo "Incomplete" cho trace của agent. Cổng ra của Agent Substrate 1.0.0 (`atenet-egress`) tạo span riêng nhưng chart
  không cho gửi span đó đi, nên các span phía sau mất span cha. Chúng vẫn cùng một trace ID.
- Mọi request đều được lấy mẫu. Khi tải lớn cần giảm `randomSampling` ở gateway.

## 5. T60: từ trace ID tìm ra log

[loadtest/trace_check.sh](../../loadtest/trace_check.sh) hỏi coordinator một câu cần cả hai agent. Kết quả là một trace duy
nhất: 9 service, khoảng 650 span, 24 giây, đủ hai chặng A2A (`/a2a/data-agent`, `/a2a/ml-rag-agent`) và ba tool. Tìm
`app.trace_id` bằng ID đó trong Elasticsearch trả về log của `a2a-delegate`, `feature-mcp`, `ml-mcp` và `rag-mcp`.

Trong Kibana: mở "Log theo trace_id", thêm `and app.trace_id: "<ID trong Jaeger>"`.

**Lỗi thật tìm được nhờ trace.** Câu hỏi đầu tiên sau khi predictor khởi động lại trả "mô hình không khả dụng". Trace chỉ ra
lời gọi KServe vượt hạn 1 giây của `ml-mcp`: dự đoán đầu tiên của mỗi pod mất 369 ms khi node rảnh và lâu hơn khi node bận,
các lần sau 3–7 ms. [predictor.py](../../ml/serving/predictor.py) nay chạy thử một dự đoán trước khi pod báo Ready; lời gọi
đầu còn 180 ms.

**RAM trên máy local.** Stack này cần khoảng 2,5 GB, trong đó Kibana gần 1 GB. Máy 16 GB không chạy nổi log, trace,
monitoring, ba agent và LLM cùng lúc: Windows đẩy RAM của VM ra pagefile, `rag-mcp` hết hạn 2 giây và 3/12 câu golden trượt, lần sau còn mất kết nối tới controller.
Khi tạm dừng log và monitoring, cả 12 câu đạt, mỗi câu 2–7 giây (riêng lần tìm tài liệu đầu tiên 20 giây). Vì vậy ở local
chỉ bật từng phần khi cần:

```bash
kubectl -n logging patch kibana edai --type merge -p '{"spec":{"count":0}}'      # chỉ tắt giao diện; bật lại: count 1
kubectl -n elastic-system scale sts elastic-operator --replicas=0                # tắt cả Elasticsearch: dừng operator trước
kubectl -n logging scale sts edai-es-default --replicas=0                        # bật lại: scale operator về 1
kubectl -n monitoring scale deploy,sts --all --replicas=0                        # bật lại: --replicas=1
```

**Prometheus local bỏ số liệu nội bộ của API server.** Chúng chiếm khoảng một nửa trong 318 nghìn chuỗi (k3s xuất lặp lại qua cổng kubelet) mà
không dashboard nào của dự án dùng ([kube-prometheus-stack.yaml](../../infra/local/values/kube-prometheus-stack.yaml)). Trên cloud vẫn giữ.

**Vault làm nghẽn đĩa.** Vault local từng bị giới hạn 256 MB, bằng đúng mức nó dùng, nên phải đọc lại file chương trình từ đĩa
khoảng 300 MB/giây. Giới hạn nay là 768 MB ([vault.yaml](../../infra/local/values/vault.yaml)).

## 6. T61: hoạt động của agent (R51)

Dashboard [edai-agents](../../infra/k8s/monitoring/edai-agents-dashboard.json), nạp ở stage `agents` của `install.sh`.

| Câu hỏi | Metric |
|---|---|
| Mỗi agent được gọi bao nhiêu lần | `traces_calls_total` của span `invoke_agent*` (OTel Collector tính từ trace) |
| Coordinator giao việc cho ai | `agentgateway_requests_total` theo route `mcp/a2a-*` |
| Mỗi tool được agent nào gọi | `edai_mcp_tool_calls_total` theo `tool, caller`; `caller` do gateway gắn từ API key |
| Tool nào lỗi, lỗi gì | `edai_mcp_tool_calls_total{status="error"}` và `edai_mcp_tool_errors_total` theo `error_type` |
| Trả lời mất bao lâu (p95) | `traces_duration_milliseconds_bucket`, `edai_mcp_tool_duration_seconds_bucket` |
| Đang có bao nhiêu worker | `kube_deployment_status_replicas_ready` của `wp-*` |

Kết quả 2026-12-21: cả 8 truy vấn có dữ liệu. Các đợt `upstream_timeout` trên ảnh là lúc máy local quá tải (mục 5).

**Giới hạn.** p95 của agent tính từ bucket tới 60 giây, nên trên 10 giây chỉ là ước lượng thô. Collector khởi động lại thì
bộ đếm từ span về 0; `increase()` xử lý được, nhưng lời gọi đầu tiên của một chuỗi mới không được tính.

## 7. T62: A/B hai cấu hình model của agent (R52)

Không thay thẳng cấu hình cũ: nhánh mới chạy song song, chỉ nhận traffic khi thử nghiệm.

| Nhánh | Agent | ModelConfig | Khác nhau |
|---|---|---|---|
| A (đang dùng) | `data-agent` | `default-model-config` | temperature 0 |
| B (thử) | [data-agent-b](../../infra/k8s/agents/data-agent-b.yaml) | `edai-variant-b` | temperature 0,7 |

Model, prompt, tool và WorkerPool giống nhau, nên chênh lệch nếu có là do cấu hình model. Hai nhánh dùng cùng một model vì GPU
8 GB không giữ được hai model cùng lúc.

```
coordinator -> /a2a/data-agent (agentgateway, trọng số a:b) -> data-agent hoặc data-agent-b
```

Trọng số nằm ở hai `backendRefs` của route `a2a-data-agent` ([a2a-gateway.yaml](../../infra/k8s/agents/a2a-gateway.yaml)),
bình thường là 100:0. Coordinator không cần biết có thử nghiệm.

**Cách chạy.** `cluster.sh ab` ([agent_ab_check.sh](../../loadtest/agent_ab_check.sh)):
1. Đặt 50:50, gửi 12 câu hỏi thật qua gateway, tra phiên hội thoại để biết nhánh nào trả lời.
2. Cả hai nhánh trả lời cùng [30 câu hỏi có đáp án](../../loadtest/golden/ab-data-agent.tsv) cùng lúc. Chấm tool được gọi và câu trả lời.
3. Đẩy điểm lên Pushgateway (`edai_agent_ab_*`), trả trọng số về 100:0, kể cả khi script lỗi giữa chừng.

**Quy tắc quyết định, đặt trước khi đo.** B chỉ thắng khi đúng nhiều hơn ít nhất 2 câu và p95 không quá 120% của A.

| 2026-12-21 | Nhánh nhận câu hỏi | Đúng tool | Trả lời đúng | p50 | p95 |
|---|---|---|---|---|---|
| A, lần 1 | 6/12 | 30/30 | 30/30 | 3,2 s | 9,9 s |
| B, lần 1 | 6/12 | 30/30 | 30/30 | 3,4 s | 9,4 s |
| A, lần lặp lại | 6/12 | 30/30 | 30/30 | 2,6 s | 6,0 s |
| B, lần lặp lại | 6/12 | 30/30 | 30/30 | 3,0 s | 5,9 s |

**Kết luận: giữ A.** B không trả lời đúng hơn và không nhanh hơn đáng kể.

**Hàng A/B của dashboard** `edai-agents`: số lời gọi tới từng nhánh, tỉ lệ tool lỗi, điểm và p95 trên 30 câu hỏi. p95 của traffic thật nằm
ở panel "Thời gian p95: agent trả lời". Tỉ lệ tool lỗi 5–12% trong ảnh là `not_found` của các câu cố ý hỏi khách không tồn tại.

**Giới hạn**
- Cả hai nhánh đạt điểm tối đa, nên 30 câu này chưa đủ khó để tách hai cấu hình. Muốn đo tiếp cần thêm câu khó hơn.
- Hai nhánh dùng chung một GPU và chạy cùng lúc: p95 so sánh được với nhau, nhưng cao hơn khi chạy riêng.
- Dashboard không có token theo nhánh (cả hai dùng một API key, token chỉ có trong phản hồi A2A) và không có số câu hỏi bị bỏ dở: agent
  mất worker thì không gửi được span. Lỗi đó xem ở log của gateway, `a2a.response.outcome=error`.
- Script tạm dừng scale xuống trong lúc đo. Nếu không, câu hỏi bị bỏ dở do scale ([agent_platform.md](agent_platform.md) mục 3)
  sẽ tính nhầm thành lỗi của một nhánh.
