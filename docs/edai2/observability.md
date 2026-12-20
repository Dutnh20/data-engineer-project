# Observability EDAI-2 (T58–T62)

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T58: dashboard Web API và MCP server (R46) | Xong ngày 2026-12-21 (k3d local) | Mục 1, [evidence/dashboards_v1.txt](evidence/dashboards_v1.txt) |
| T59: dashboard tài nguyên tính toán theo namespace (R47) | Xong ngày 2026-12-21 (k3d local) | Mục 2, [evidence/dashboards_v1.txt](evidence/dashboards_v1.txt) |
| T60–T62: log, trace, telemetry agent | Chưa làm | |

```bash
bash infra/local/cluster.sh base   # monitoring + dashboard compute
bash infra/local/cluster.sh mcp    # MCP server + dashboard Web API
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
