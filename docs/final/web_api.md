# Hai Web API: dự đoán theo mã khách và phát hiện drift (sheet final, F02–F09, F34, F41)

| Mục | Kết quả |
|---|---|
| F02 Web API kéo feature theo ID rồi gọi model | `GET /v1/customers/{id}/purchase-propensity` trên [ml-mcp](../../services/ml-mcp/app/main.py) |
| F05–F07 Web API phát hiện drift theo thời gian thực | [drift-api](../../services/drift-api/app/main.py): đọc mọi lượt dự đoán qua Knative, trả PSI từng feature |
| F08, F09 Tự tăng giảm số pod theo request | Tải 25 request/giây: `ml-mcp` 2 → 3 → 2 pod, `drift-api` 2 → 5 → 2 pod ([autoscale_v1.txt](evidence/autoscale_v1.txt)) |
| F34 Drift API nhận sự kiện qua Knative Eventing | KServe logger → broker `inference` → Trigger → `drift-api` ([drift-events.yaml](../../infra/k8s/ml/drift-events.yaml)) |
| F41 Đăng nhập và giới hạn tốc độ | 9/9 ca đúng, 60 request cùng lúc: 23 được nhận, 37 bị chặn 429 ([web_api_v1.txt](evidence/web_api_v1.txt)) |

F03, F04 (async, Helm, rolling update, tự rollback) dùng chung chart với edai-2: [mcp_services.md](../edai2/mcp_services.md) mục 6.

## 1. Luồng dữ liệu

```mermaid
flowchart LR
  client([Client]) -->|"1. HTTPS, username/password"| nginx[NGINX]
  nginx -->|"2. /v1/customers/7/purchase-propensity"| ml[ml-mcp]
  ml -->|"3. đọc feature của khách 7"| pg[(Feast online store<br/>PostgreSQL)]
  ml -->|"4. feature"| model[KServe<br/>purchase-propensity]
  model -->|"5. sao request và response"| broker[Knative broker]
  broker -->|"6. CloudEvents"| drift[drift-api]
  nginx -->|"7. /v1/drift"| drift
  prom[Prometheus] -->|"8. đọc PSI, số request"| drift
```

Mũi tên chỉ chiều của lời gọi. Bước 5, 6 là bất đồng bộ: broker hoặc `drift-api` hỏng thì bước 1–4 vẫn chạy.

## 2. ml-mcp: feature theo ID rồi dự đoán

```bash
curl -u admin:<mật khẩu> https://api.edai.localhost/v1/customers/7/purchase-propensity
{"customer_id":7,"probability":0.4312593638896942,"model_version":"13","features_as_of":"2025-01-02T00:00:00Z"}
```

| Mã | Khi nào |
|---|---|
| 200 | Có dự đoán. `features_as_of` là thời điểm của feature cũ nhất đã dùng |
| 404 `not_found` | Khách không có feature online. Không đoán bừa từ một dòng rỗng |
| 422 | Mã khách không phải số nguyên dương |
| 502, 503 | Feature store hoặc model lỗi, quá giờ. Câu trả lời nói rõ là không có dự đoán |

REST và MCP tool `ml_predict_purchase` gọi cùng một hàm, nên agent và client REST luôn nhận cùng kết quả. Đường
`/v1/customers/{id}/purchase-propensity/explanation` thêm lý do của dự đoán: [novel_ideas.md](novel_ideas.md) mục 1.

## 3. drift-api: dữ liệu đã đổi so với lúc train chưa

Khách có mua hay không thì 7 ngày sau mới biết, nên không thể chờ nhãn để phát hiện model đang sai dần. `drift-api` so phân phối của dữ liệu
đang vào model với phân phối trên tập test của chính version model đó, bằng PSI ([ml/drift.py](../../ml/drift.py)):

- PSI chia giá trị thành 10 khoảng có số dòng bằng nhau ở dữ liệu gốc, rồi đo tỷ lệ của từng khoảng lệch bao nhiêu. PSI trên 0,2 tính là drift.
- Dữ liệu gốc nằm sẵn trong image. Deploy model mới thì CI build lại image này, nên model và dữ liệu gốc luôn cùng version.
- Dưới 200 dòng thì chưa tính: ít dòng quá thì PSI chỉ là nhiễu.

| Đường | Ai gọi | Trả về |
|---|---|---|
| `GET /v1/drift` | Người, dashboard | Drift của 2 000 lượt dự đoán gần nhất |
| `POST /v1/drift` | Job kiểm một lô dữ liệu | Drift của lô gửi kèm (200–10 000 dòng); không đụng tới cửa sổ trực tiếp |
| `POST /events` | Chỉ Knative trong cluster; NGINX trả 404 | 204. Body hỏng nhận 422, để Knative không gửi lại mãi |

Giới hạn: cửa sổ nằm trong bộ nhớ từng pod, nên mỗi pod thấy phần request của nó và bắt đầu lại từ rỗng khi khởi động lại. Muốn một cửa sổ
chung chính xác thì đưa vào Redis.

## 4. Tự tăng giảm số pod theo request

[KEDA](../../helm/mcp-server/templates/autoscale.yaml) đọc số request/giây của service từ Prometheus và chia cho ngưỡng 10 request/giây mỗi pod. Tối
thiểu 2 pod, tối đa 5. Prometheus không trả lời thì giữ nguyên số pod.

Đo bằng [loadtest/autoscale_check.sh](../../loadtest/autoscale_check.sh), 25 request/giây trong 100 giây. `drift-api` nhận gấp đôi số request của
`ml-mcp`, vì mỗi dự đoán sinh hai sự kiện:

| | Trước tải | Cao nhất | Sau tải |
|---|---|---|---|
| `ml-mcp` | 2 | 3 | 2 |
| `drift-api` | 2 | 5 | 2 |

2 500 request, p50 9 ms, p95 54 ms, 8 lỗi (0,3%). Cả 8 lỗi nằm trong cùng 50 ms, đúng lúc ba pod mới khởi động trên cùng một máy và lời gọi model
chạm giới hạn 1 giây.

## 5. Đăng nhập, giới hạn tốc độ, và những đường không mở

Cấu hình: VirtualServer `api` trong [virtualservers.yaml](../../infra/k8s/ingress/virtualservers.yaml). Mỗi route dùng hai policy của NGINX:
`basic-auth` (mật khẩu ở Vault) và `rate-limit` (10 request/giây mỗi IP). `/events` và `/metrics` không có route nên client bên ngoài nhận 404.

Kiểm lại: `VAULT_INIT=~/.edai/vault-local-init.json bash loadtest/web_api_check.sh`.

## 6. Test

| Loại | drift-api | ml-mcp |
|---|---|---|
| Unit test (fixture, mock, EP/BVA, hypothesis) | 45 đạt, coverage 100% | 75 đạt, coverage 100% |
| Mutation test trên code đã đổi | 95,2% (60/63) | 88,7% (125/141) |
| Test hợp đồng với `/openapi.json` | [novel_ideas.md](novel_ideas.md) mục 2 | như bên trái |
