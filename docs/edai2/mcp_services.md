# MCP server (T35–T38; R16–R18, R22, R28–R31)

## Tóm tắt kết quả

| Service | Tool / REST | Kết quả đã kiểm | Bằng chứng |
|---|---|---|---|
| Khung chung `edai_service` (T35) | `/healthz`, `/readyz`, `/metrics`, `/mcp` (stateless JSON) | 12 test, coverage 98% | [services/common/](../../services/common/) |
| `feature-mcp` (T36) | `feature_get_user_features`, `feature_get_chunk`; REST `/v1/users/{id}/features`, `/v1/chunks/{id}` | 43 test (24 ca EP/BVA), coverage 100%; chạy thật trên Feast: 200/404/422 đúng, Postgres treo → `stale: true` sau 0,51 s, hồi phục ngay | Mục 2 |
| `rag-mcp` (T37) | `rag_search_chunks(query, top_k)` | 27 test (13 ca EP/BVA, 2 property Hypothesis), coverage 100%; 50 câu golden qua MCP thật: recall@5 = recall@1 = 1,0, p50 51 ms, p95 60 ms | [evidence/rag_mcp_golden_v1.json](evidence/rag_mcp_golden_v1.json) |
| `ml-mcp` (T38) | `ml_predict_purchase(customer_id)` | 56 test (37 ca EP/BVA, property Hypothesis + CrossHair), coverage 100%; chạy thật trên Feast với predictor giả theo giao thức KServe V1: input gửi đi trùng giá trị đọc thẳng Feast, model treo/mất → `model_unavailable` sau 1,0 s | [evidence/ml_mcp_live_v1.txt](evidence/ml_mcp_live_v1.txt) |

Helm chart, NetworkPolicy, rolling update (R18 tầng Kubernetes) thuộc T39; MCP gateway thuộc T43.
Tiêu chí "dự đoán qua ml-mcp bằng gọi thẳng KServe" của T38 chỉ kiểm được khi có model thật (T24–T26).

## 1. Khung chung

Mỗi service là `create_app(settings, mcp_server=..., lifespan=...)` của [edai_service](../../services/common/edai_service/app.py):
FastAPI + Pydantic, MCP streamable HTTP ở `/mcp` chế độ stateless (replica nào cũng trả lời được, không cần sticky session),
metric `edai_mcp_tool_calls_total{server,tool,caller,status}`, `edai_mcp_tool_errors_total{tool,error_type}`, `edai_mcp_tool_duration_seconds`,
log JSON có `trace_id`. Lỗi dự kiến là `ToolFailure` có kiểu (`not_found`, `upstream_timeout`, `upstream_5xx`, `model_unavailable`);
chi tiết nội bộ không lộ ra agent. `wait_or_abandon` giới hạn thời gian một lời gọi Feast mà không chờ psycopg hủy truy vấn
(với server treo, việc hủy mất ~10 s, `asyncio.wait_for` sẽ chờ theo).

Image của service dựng trên image dữ liệu để dùng đúng một bản định nghĩa và model:
`edai/feature-repo` → `edai/feature-mcp`, `edai/ml-mcp`; `edai/feature-repo` → `edai/rag-tasks` → `edai/rag-mcp`.

## 2. feature-mcp

- Đọc Feast online bất đồng bộ (`get_online_features_async`), timeout `EDAI_ONLINE_TIMEOUT_S` (0,5 s) qua `wait_or_abandon`.
- Cache last-known-good trong process (LRU, `EDAI_CACHE_SIZE`): store lỗi hoặc treo thì trả bản cũ kèm `stale: true` và tăng
  `edai_mcp_tool_errors_total{error_type="fallback_used"}`; chưa có bản cũ thì lỗi có kiểu (REST 503/502). `EDAI_FALLBACK_ENABLED=false` để chạy thử không bảo vệ (ý tưởng chaos ở docs/plan/11).
- `/readyz` không phụ thuộc store: khi store sập, cache vẫn phục vụ thay vì rút mọi replica khỏi Service.
- `feature_store.yaml` dùng `conn_type: pool`: mặc định `singleton` của Feast giữ một connection, khi connection đó bị đóng thì không mở lại (đã gặp khi thử).

Kiểm thật (Compose local, Postgres + pgvector, MinIO):

| Tình huống | Kết quả |
|---|---|
| Khách có dữ liệu / chunk có | 200, đúng giá trị Parquet nguồn |
| Khách không có / `customer_id=0` | 404 `not_found` / 422 |
| MCP `tools/list`, `tools/call` | 2 tool; kết quả giống REST |
| `docker pause` Postgres, khách đã đọc trước đó | 200 `stale: true` sau 0,51 s |
| `docker pause` Postgres, khách chưa đọc | 503 `upstream_timeout` sau 0,51 s |
| `docker unpause` | 200 `stale: false` sau 7 ms |

## 3. rag-mcp

- Truy vấn được embed bằng [pipelines/rag/embedding.py](../../pipelines/rag/embedding.py), cùng module với pipeline index:
  cùng model, commit `614241f6…`, tiền tố (`query:` lúc hỏi, `passage:` lúc index), chuẩn hóa L2. Kết quả ghi `embedding_model`.
- Model nạp và chạy thử một lần trong lifespan: pod chỉ Ready khi model sẵn sàng (khởi động ~22 s); thiếu feature view thì không lên.
- **Feast không trả kết quả theo thứ tự khoảng cách** (ORDER BY chỉ nằm trong subquery), nên `to_hits` tự sắp xếp
  (score = 1 − cosine distance, hòa thì theo `chunk_id`). Không sắp xếp thì hạng 1 sai với nhiều câu.
- Vector search của Feast và model đều chặn (blocking), nên chạy trong thread có timeout `EDAI_SEARCH_TIMEOUT_S` (2 s).
  Kiểm thật: Postgres treo → `upstream_timeout` sau 2,0 s; unpause → trả lời ngay.
- Không lấy cột `embedding` khi tìm: Feast vẫn xếp hạng bằng vector index, bớt 384 số mỗi kết quả.

## 4. ml-mcp

Luồng: Feast online (feature service `purchase_model_v1`) → KServe `:predict` → `{customer_id, probability, model_version, features_as_of}`.

- **Cùng feature service với lúc huấn luyện** (`purchase_model_v1`, 5 feature của `customer_orders_90d`), không phải
  `agent_customer_context`: feature lúc dự đoán trùng tên và nguồn với lúc train.
- **Hợp đồng với predictor (T26 phải theo)**, giao thức KServe V1:

  ```
  POST {EDAI_KSERVE_URL}/v1/models/{EDAI_MODEL_NAME}:predict
  {"instances": [{"f_customer_total_orders_90d": 23, ..., "f_customer_days_since_last_order": 1}]}
  -> {"predictions": [0.1234], "model_version": "<MLflow version>"}
  ```

  Feature gửi theo **tên**, predictor tự xếp theo `feature_names_in_` của model nên không lệch thứ tự cột.
  `null` = thiếu (predictor đổi thành NaN); NaN/inf từ store cũng gửi thành `null` vì JSON không chứa được.
- Response được kiểm chặt (Pydantic strict): đúng 1 xác suất trong [0, 1], `model_version` không rỗng. Sai bất kỳ điểm nào,
  HTTP lỗi, timeout `EDAI_KSERVE_TIMEOUT_S` (1 s) hay không kết nối được thì trả `model_unavailable`, **không bao giờ tự đoán** xác suất;
  mô tả tool cũng dặn agent nói "chưa có dự đoán".
- Khách không có feature (hoặc mọi feature hết hạn) → `not_found`, không gọi model. Store treo/lỗi → `upstream_timeout`/`upstream_5xx`, không có cache:
  dự đoán từ feature cũ dễ gây hiểu sai hơn là báo lỗi.
- `/readyz` không phụ thuộc KServe: model sập thì pod vẫn Ready để trả lỗi có kiểu. Thiếu feature service thì không khởi động.
- `features_as_of` = thời điểm cũ nhất của các feature thật sự dùng (Feast `include_event_timestamps`), để agent biết dữ liệu mới đến đâu.
- Test (R28–R31): KServe giả bằng `respx`; 16 ca EP/BVA cho response của model, 9 ca cho `customer_id`, 12 ca cho settings;
  property-based cho bộ dựng input: idempotent (`to_instance(to_instance(x)) == to_instance(x)`), không phụ thuộc thứ tự key,
  luôn đủ 5 feature đúng thứ tự, luôn là JSON hợp lệ. Cùng property chạy với backend CrossHair (`hypothesis-crosshair`, ~23 s).

Kiểm thật (Postgres tạm + MinIO, predictor giả theo hợp đồng trên; [log](evidence/ml_mcp_live_v1.txt)):

| Tình huống | Kết quả |
|---|---|
| Khách 2 | Có xác suất, `features_as_of` 2025-01-02; input predictor nhận **trùng từng giá trị** với đọc thẳng `purchase_model_v1`, đúng thứ tự, có `traceparent` |
| Khách không có / `customer_id=0` | `not_found` (9 ms) / lỗi validation |
| Predictor treo (`docker pause`) / bị xoá | `model_unavailable` sau 1 019 / 1 015 ms |
| Postgres treo | `upstream_timeout` sau 512 ms; `/readyz` vẫn 200 |

## 5. Build, test, chạy

```bash
docker build -t edai/feature-repo:dev feature_repo
docker build -t edai/rag-tasks:dev -f pipelines/rag/Dockerfile pipelines
docker build -t edai/feature-mcp:dev -f services/feature-mcp/Dockerfile services
docker build -t edai/rag-mcp:dev -f services/rag-mcp/Dockerfile services
docker build -t edai/ml-mcp:dev -f services/ml-mcp/Dockerfile services

# Test một service (ví dụ rag-mcp): source mount vào image, coverage ≥ 90% là điều kiện qua
docker run --rm -v "$PWD/services/rag-mcp:/svc:ro" -w /svc -e PYTHONPATH=/svc:/app:/repo -e COVERAGE_FILE=/tmp/.coverage \
  --entrypoint sh edai/rag-mcp:dev -c 'pip install -q --user pytest==9.2.0 pytest-cov==7.1.0 pytest-asyncio==1.5.0 hypothesis==6.173.3 && python -m pytest -q'

# ml-mcp: thêm respx và CrossHair (danh sách đủ ở extra "test" của services/ml-mcp/pyproject.toml)
docker run --rm -v "$PWD/services/ml-mcp:/svc:ro" -w /svc -e PYTHONPATH=/svc -e COVERAGE_FILE=/tmp/.coverage --entrypoint sh edai/ml-mcp:dev \
  -c 'pip install -q --user pytest==9.2.0 pytest-cov==7.1.0 pytest-asyncio==1.5.0 respx==0.23.1 hypothesis==6.173.3 hypothesis-crosshair==0.0.33 crosshair-tool==0.0.118 && python -m pytest -q'

# Nghiệm thu rag-mcp: service đang chạy trong mạng Compose (tên edai-rag-mcp), cần .env cho MinIO
docker run --rm --network edai-synthetic_default --env-file .env -v "$PWD/services/rag-mcp/tests:/t:ro" --entrypoint sh edai/rag-mcp:dev \
  -c 'export AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD"; python /t/golden_check.py http://edai-rag-mcp:8080/mcp s3://rag-raw/v1/golden_qa.jsonl'
```

Biến môi trường của Feast: `FEAST_PG_HOST`, `FEAST_PG_USER`, `FEAST_PG_PASSWORD`, `FEAST_PG_SSLMODE`, `FEAST_S3_ENDPOINT`
(trên cluster lấy từ Vault qua ExternalSecret, không ghi trong image).
