# MCP server (T35–T43; R16–R18, R22, R23, R28–R32)

## Tóm tắt kết quả

| Service | Tool / REST | Kết quả đã kiểm | Bằng chứng |
|---|---|---|---|
| Khung chung `edai_service` (T35) | `/healthz`, `/readyz`, `/metrics`, `/mcp` (stateless JSON) | 21 test, coverage 100%, mutation 98,0% (T40) | [services/common/](../../services/common/) |
| `feature-mcp` (T36) | `feature_get_user_features`, `feature_get_chunk`; REST `/v1/users/{id}/features`, `/v1/chunks/{id}` | 46 test (24 ca EP/BVA), coverage 100%, mutation 97,4%; chạy thật trên Feast: 200/404/422 đúng, Postgres treo → `stale: true` sau 0,51 s, hồi phục ngay | Mục 2 |
| `rag-mcp` (T37) | `rag_search_chunks(query, top_k)` | 27 test (13 ca EP/BVA, 2 property Hypothesis), coverage 100%, mutation 98,8%; 50 câu golden qua MCP thật: recall@5 = recall@1 = 1,0, p50 51 ms, p95 60 ms | [evidence/rag_mcp_golden_v1.json](evidence/rag_mcp_golden_v1.json) |
| `ml-mcp` (T38) | `ml_predict_purchase(customer_id)` | 58 test (37 ca EP/BVA, property Hypothesis + CrossHair), coverage 100%, mutation 83,5%; chạy thật trên Feast với predictor giả theo giao thức KServe V1: input gửi đi trùng giá trị đọc thẳng Feast, model treo/mất → `model_unavailable` sau 1,0 s; trên cluster gọi KServe thật: `model_version "6"` (T39) | [evidence/ml_mcp_live_v1.txt](evidence/ml_mcp_live_v1.txt), [evidence/mcp_helm_rollout_v1.txt](evidence/mcp_helm_rollout_v1.txt) |

Helm chart, NetworkPolicy, rolling update (R18 tầng Kubernetes): mục 6 (T39). Mutation test (R30): mục 7 (T40). MCP
gateway (R23): mục 8 (T43). Load test Web API với SLA (R32): mục 9 (T41).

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
  Lời gọi đầu tiên sau ít nhất 30 s không có request, khi customer chưa có trong cache, được chờ tới
  `EDAI_COLD_READ_TIMEOUT_S` (2 s). Mỗi quãng nghỉ chỉ một lời gọi được chờ lâu, nên kho sập cũng không dồn hàng đợi.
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

## 6. T39: deploy lên Kubernetes bằng Helm, rolling update, tự rollback (R18)

```bash
bash infra/local/cluster.sh mcp                      # role feast_reader + Vault, build 3 image, helm upgrade --atomic
bash infra/local/cluster.sh mcp --set replicas=1     # tham số thêm đi thẳng vào mọi `helm upgrade`
```

Một chart [helm/mcp-server](../../helm/mcp-server/) cho cả 3 service, mỗi service là một release trong namespace `mcp`
với file values riêng ([values/](../../helm/mcp-server/values/)). Kế hoạch ban đầu ghi 3 chart, nhưng 3 chart đó sẽ
giống nhau gần như từng dòng. Các phần trong chart:

| Phần | Làm gì |
|---|---|
| Deployment | `RollingUpdate` `maxSurge: 1`, `maxUnavailable: 0`, `minReadySeconds: 5`: pod mới phải Ready rồi pod cũ mới bị gỡ. `preStop` chờ 5 s để Service gỡ endpoint trước khi pod nhận SIGTERM. Probe: `startupProbe` và `readinessProbe` ở `/readyz`, `livenessProbe` ở `/healthz` |
| Tự rollback ("auto fallback") | `helm upgrade --atomic --wait`: pod mới không Ready trong thời hạn thì Helm quay về revision trước. Vì `maxUnavailable: 0`, pod cũ phục vụ suốt quá trình đó |
| PodDisruptionBudget | `maxUnavailable: 1`: drain node không gỡ hết replica cùng lúc |
| NetworkPolicy | Chỉ `agentgateway-system` (T43), `ingress` (REST của feature-mcp, T42) và `monitoring` vào được cổng 8080; agent không gọi thẳng |
| ExternalSecret | `<release>-feast` từ Vault `edai/feast-reader`: role Postgres `feast_reader` chỉ có quyền SELECT trên database `feast` |
| PodMonitor | Prometheus lấy `/metrics` (metric tool call của `edai_service`) |

Tag image do `cluster.sh mcp` gắn theo nội dung image (`sha-<12 ký tự đầu của image ID>`): build lại mà image đổi thì
có tag mới và một lần rolling update; image không đổi thì `helm upgrade` không làm gì với pod.

Ba lỗi lộ ra khi deploy thật và cách sửa:

| Lỗi | Nguyên nhân | Sửa |
|---|---|---|
| Pod `CreateContainerConfigError` | Image khai báo `USER feast` bằng tên, nên kubelet không xác minh được `runAsNonRoot` | Chart đặt `runAsUser`/`runAsGroup: 10001` (uid của `feast`). `--atomic` đã tự gỡ bản cài lỗi |
| Sau hơn 60 s không có request, lời gọi đầu mất 0,3–0,8 s và trả 503 nếu customer chưa có trong cache | Registry Feast mặc định `cache_mode: sync`: request đầu sau TTL 60 s tự refresh registry (0,2–0,4 s sau quãng nghỉ, khi ấm thì 10 ms), cộng với lần đọc online đầu tiên vượt timeout 0,5 s | `cache_mode: thread` trong [feature_store.yaml](../../feature_repo/feature_store.yaml): registry refresh ở thread nền |
| Rolling update: pod mới trả 503 ở request đầu (2/6 988 lời gọi) | Lần đọc đầu trên kết nối mới mất khoảng 0,4 s, và pod mới chưa có cache last-known-good | `feature-mcp` và `ml-mcp` đọc thử một lần trong lifespan trước khi Ready (best effort, tối đa 10 s, lỗi thì bỏ qua) |

Giới hạn của `cache_mode: thread`: nếu một lần refresh nền lỗi (Postgres sập), timer của Feast dừng hẳn. Registry khi đó giữ
bản cuối cùng (đọc feature vẫn chạy), nhưng thay đổi từ `feast apply` chỉ có hiệu lực sau khi pod restart.

**Kết quả nghiệm thu** ([evidence/mcp_helm_rollout_v1.txt](evidence/mcp_helm_rollout_v1.txt)). Probe
[loadtest/rollout_probe.py](../../loadtest/rollout_probe.py) chạy trong namespace `monitoring`, mỗi vòng gọi REST của
feature-mcp, `rag_search_chunks` và `ml_predict_purchase`:

| Tiêu chí R18 | Kết quả |
|---|---|
| 3 MCP server deploy bằng Helm | 3 release `deployed` trong namespace `mcp`; ExternalSecret đã sync; Prometheus scrape cả 4 pod (`up = 1`) |
| Rolling update không gián đoạn | Đổi cấu hình feature-mcp (2 replica) trong lúc probe chạy 120 s. Lượt 3: 3 777 lời gọi, feature-mcp 0 lỗi, 1 timeout ở ml-mcp (không bị roll). Lượt 4: 3 885 lời gọi, 0 lỗi, p95 36,9 ms. Đối chứng không rollout: 3 915 lời gọi, 0 lỗi |
| Tự rollback | `--set image.tag=sha-doesnotexist --atomic --timeout 90s`: Helm báo `has been rolled back due to atomic being set`; history có revision 10 `failed` và 11 `Rollback to 9`. 2 pod cũ phục vụ suốt quá trình: 4 887 lời gọi, 0 lỗi |
| Cô lập mạng | Từ `monitoring` → 200; từ `kubeflow`, `default` → bị chặn |
| Quyền Feast tối thiểu | `feast_reader`: SELECT được; CREATE TABLE và DELETE bị từ chối |
| ml-mcp → KServe (tiêu chí còn lại của T38) | `ml_predict_purchase(7)` → `probability 0,4995`, `model_version "6"` |

**Chưa làm hoặc để task sau:**
- Local chạy rag-mcp và ml-mcp 1 replica (`--set replicas=1`), feature-mcp 2 replica: RAM của VM không đủ cho 2 replica
  mỗi service. Khi test, VM swap ~11 600 trang/s và gây timeout cho cả service không bị roll. Phải tạm scale KFP về 0 mới đo
  được. Timeout lẻ của ml-mcp lúc rollout (1/1 259 lời gọi ở lượt 3) nhiều khả năng do mọi thứ chạy trên một node local; chưa
  chứng minh được trên cụm nhiều node.
- Network policy controller của k3s chặn nhầm pod mới trong vài giây đầu (xem evidence). Đáng lưu ý khi agentgateway (T43)
  scale out.
- MCP gateway (T43, mục 8) là bên gọi duy nhất được phép, ngoài `ingress` và `monitoring`.

## 7. T40: mutation test trên code đã đổi (R30)

```bash
bash scripts/mutation_changed.sh main 80     # BASE mặc định origin/main; điểm <= MIN ở project nào thì exit 1
```

[scripts/mutation_changed.sh](../../scripts/mutation_changed.sh) lấy các module nguồn (không tính test) khác với
`git merge-base BASE HEAD`, rồi chạy mutmut 3.10.0 chỉ cho các module đó trong image của từng service. Image cần có Linux
vì mutmut không chạy trên Windows. Điểm = killed / mutant đã kiểm. Cấu hình nằm ở `[tool.mutmut]` trong
`pyproject.toml` của mỗi project, với các lựa chọn sau:
- **Đột biến cả package** (`source_paths = ["app/"]`), lọc module bằng glob tên mutant: nếu chỉ đột biến `app/main.py`
  thì `mutants/app` thiếu `__init__.py`, và Python import bản `app` đã cài trong image thay cho bản đột biến.
- **`addopts` bỏ coverage**: mutmut chỉ chạy các test phủ từng mutant, nên ngưỡng coverage 90% của cả bộ test sẽ làm
  hỏng lượt chạy đó.

| Project | Lần 1 (test T35–T38) | Sau khi thêm test |
|---|---|---|
| common (`edai_service`) | 63,0% (160 / 94) | 98,0% (249 / 5) |
| feature-mcp | 79,8% (91 / 23) | 97,4% (111 / 3) |
| rag-mcp | 98,8% (79 / 1) | 98,8% |
| ml-mcp | 83,5% (71 / 14) | 83,5% |

**Vì sao common thấp.** mutmut fork mỗi lượt chạy mutant từ process đã chạy test sạch. Tracer provider OTel, httpx
instrumentation, root logger và REGISTRY Prometheus đã được cài sẵn ở đó, nên mutant bỏ qua bước cài đặt vẫn qua test
nhờ state còn sót lại. [test_wiring.py](../../services/common/tests/test_wiring.py) reset state trước mỗi test rồi kiểm
cái mỗi hàm tự cài đặt:
- log JSON ra stdout, đúng field và múi giờ UTC;
- resource và endpoint OTLP của tracer;
- `/healthz` không sinh span;
- MCP stateless trả JSON khi không có session;
- tool nhận đúng request context;
- lỗi trễ của `wait_or_abandon` không bị báo "never retrieved".

feature-mcp có thêm assert cho log cảnh báo khi fallback, nội dung `detail` của 503/404 và fallback của
`feature_get_chunk`. 8 mutant còn sống của common và feature-mcp đều tương đương với code gốc, chẳng hạn
`include_in_schema=None` mà FastAPI coi như `False`; danh sách và lý do ở
[evidence/mutation_v1.txt](evidence/mutation_v1.txt).

**Chưa làm:** chạy script trong Jenkins cho PR (T44–T47, stage 4 của docs/plan/09). Chưa phân tích từng mutant còn sống
của ml-mcp và rag-mcp, vì cả hai đã trên ngưỡng.

## 8. T43: MCP gateway (R23)

```bash
bash infra/local/cluster.sh mcp --set replicas=1   # cuối bước: tạo key agent trong Vault (một lần), rồi install.sh mcp
```

Agent không gọi thẳng 3 MCP server. Chúng gọi một route MCP duy nhất trên agentgateway v1.8.1:
`http://agentgateway-mcp.agentgateway-system.svc.cluster.local/mcp`. Cấu hình nằm ở
[infra/k8s/mcp/gateway.yaml](../../infra/k8s/mcp/gateway.yaml).

| Thành phần | Thiết kế |
|---|---|
| Proxy | `Gateway agentgateway-mcp`, 2 replica trên pool `serving`, ClusterIP (chỉ trong cluster). Controller dùng chung với gateway LLM (T29); `install.sh` có stage `mcp` |
| Gộp server | `AgentgatewayBackend edai-mcp` có 3 target `feature`, `rag`, `ml` (StreamableHTTP). `prefixMode: Never` giữ nguyên tên tool (`feature_*`, `rag_*`, `ml_*` vốn đã không trùng). `failureMode: FailOpen`: một server chết thì `tools/list` vẫn trả tool của hai server còn lại. `sessionRouting: Stateless` khớp với server stateless |
| Danh tính agent | Mỗi agent (`data-agent`, `ml-rag-agent`, `coordinator`) có một API key. `cluster.sh` sinh key một lần vào Vault `secret/edai/mcp-agent-keys` và không in ra. ExternalSecret đồng bộ key vào Secret `mcp-agent-keys`, kèm metadata `agent` |
| Xác thực | `AgentgatewayPolicy mcp-auth` trên HTTPRoute: `apiKeyAuthentication` chế độ `Strict`. Không có key hoặc sai key thì nhận 401 |
| Header caller | Cùng policy: gateway ghi đè `x-edai-caller` bằng `apiKey.agent`. Label `caller` trong metric `edai_mcp_tool_calls_total` vì vậy lấy từ key, client không tự khai được |
| Rate limit | `rateLimit.local`: 600 request/phút cho mỗi agent (key `apiKey.agent`), vượt thì 429 |
| Phân quyền tool | `AgentgatewayPolicy mcp-tools` trên backend: biểu thức CEL theo `apiKey.agent` và `mcp.tool.name`. `data-agent` dùng `feature_*` và `rag_*`. `ml-rag-agent` dùng `feature_get_user_features`, `ml_predict_purchase`, `rag_search_chunks`. `coordinator` chỉ dùng `a2a_delegate` để giao việc qua A2A (T47) |
| Chặn đường tắt | NetworkPolicy của chart (T39) chỉ nhận traffic vào cổng 8080 từ `agentgateway-system`, `ingress`, `monitoring` |

**Nghiệm thu** ([loadtest/mcp_gateway_check.py](../../loadtest/mcp_gateway_check.py) chạy trong pod ở namespace `mcp`
bằng MCP SDK client như một agent thật; evidence: [evidence/mcp_gateway_v1.txt](evidence/mcp_gateway_v1.txt)):

| Tiêu chí | Kết quả |
|---|---|
| Không key / sai key | 401 / 401 |
| Gọi thẳng `feature-mcp` từ namespace `mcp` | Bị chặn (ConnectError) |
| `data-agent` | `tools/list` chỉ có 3 tool được phép; gọi được cả 3; `ml_predict_purchase` bị từ chối |
| `ml-rag-agent` | `tools/list` có `feature_get_user_features`, `ml_predict_purchase`, `rag_search_chunks`; gọi được cả 3; `feature_get_chunk` bị từ chối |
| `coordinator` | Lúc nghiệm thu T43: `tools/list` rỗng, cả 4 tool bị từ chối. Từ T47: chỉ có `a2a_delegate` ([agent_platform.md](agent_platform.md), mục 5) |
| Giả header `x-edai-caller: ml-rag-agent` bằng key của `data-agent` | Prometheus chỉ ghi `caller="data-agent"` |
| 3 000 request liên tiếp của `coordinator` trong 4,6 s | 1 092 qua (405, vì là GET), 1 908 bị 429 |
| Metric gateway | `agentgateway_mcp_requests_total{method="tools/call"}`: lời gọi bị từ chối có `outcome="gateway_error"`, dùng được cho dashboard agent (T61) |

**Khác với tiêu chí trong roadmap.** Roadmap ghi "denied tool returns 403". Thực tế agentgateway phân quyền ở tầng MCP,
không phải tầng HTTP. Tool bị cấm không xuất hiện trong `tools/list`, còn `tools/call` nhận HTTP 200 kèm lỗi JSON-RPC
`unknown resource`, như thể tool không tồn tại. Kết quả bảo mật tương đương: agent không biết tool đó có tồn tại hay không.

**Giới hạn:**
- Rate limit local được tính riêng ở từng replica proxy, theo kiểu token bucket nạp lại 10 request/s. Với 2 replica, một
  agent qua được khoảng 1 200 request ngay lập tức, sau đó khoảng 20 request/s. Lượt đo đầu với 650 request
  `initialize` (chậm vì gateway gọi tới cả 3 server) không chạm ngưỡng. Muốn có giới hạn chung cho cả cụm thì cần
  `rateLimit.global` với một rate-limit service; ngoài phạm vi local.
- Key là bí mật dùng chung, chưa phải JWT có hạn dùng. Muốn đổi key thì xoá `secret/edai/mcp-agent-keys` rồi chạy lại
  `cluster.sh mcp`. Agent ở T45 đọc key từ Secret `mcp-agent-keys`.
- Chưa có TLS giữa agent và gateway: traffic chỉ đi trong cluster. Ingress HTTPS thuộc T42.

## 9. T41: load test Web API, báo cáo HTML theo SLA (R32)

Chạy từ máy dev qua route công khai `https://api.edai.localhost` (NGINX, TLS, API key, T42). Đây là "local testing"
theo rubric. Locust bị Windows Application Control chặn file `locust.exe`, nên gọi bằng `python -m locust`:

```bash
pip install -r loadtest/requirements.txt          # locust==2.48.0
EDAI_API_KEY=<Vault secret/edai/web-api-keys, web-client> python -m locust -f loadtest/locustfile.py --headless \
  -u 50 -r 5 -t 3m --host https://api.edai.localhost --html docs/edai2/evidence/locust_sla.html
```

[loadtest/locustfile.py](../../loadtest/locustfile.py):
- Mỗi user nghỉ 0,5–1,5 s giữa hai request.
- Tỉ lệ request: 3 `/v1/users/{id}/features` (id ngẫu nhiên 1–2 000, đều có feature online) cho mỗi 1 `/v1/chunks/{id}`
  (444 chunk của corpus v1, danh sách ở [loadtest/chunk_ids.txt](../../loadtest/chunk_ids.txt)).
- SLA: p95 ≤ 300 ms và tỉ lệ lỗi ≤ 1%. Locust in kết quả SLA khi kết thúc và trả exit code 1 nếu trượt.

**Kết quả** (feature-mcp 2 replica, KFP đã scale về 0 theo giới hạn RAM local; báo cáo:
[evidence/locust_sla.html](evidence/locust_sla.html)):

| Endpoint | Request | Lỗi | Trung vị | p95 | p99 | Max | req/s |
|---|---|---|---|---|---|---|---|
| `/v1/users/{id}/features` | 6 629 | 0 | 4 ms | 6 ms | 9 ms | 28 ms | 36,9 |
| `/v1/chunks/{id}` | 2 105 | 0 | 4 ms | 6 ms | 10 ms | 39 ms | 11,7 |
| Tổng | 8 734 | 0 (0,00%) | 4 ms | 6 ms | 9 ms | 39 ms | 48,6 |

SLA đạt (`SLA p95 6 ms (target <= 300), failures 0.00% (target <= 1%) ... MET`). Smoke test 5 user trong 15 s
trước đó: p95 25 ms, do kết nối và cache còn nguội.

**Giới hạn:**
- 48,6 req/s là tải do 50 user có thời gian nghỉ tạo ra, chưa phải công suất tối đa của service. Chưa chạy bài stress
  không nghỉ để tìm điểm gãy.
- Tất cả chạy trên một máy: Locust, NGINX, feature-mcp và Postgres dùng chung CPU. Con số trên cloud sẽ khác.
- Lượt chạy trong lúc rolling update (R18) đã đo bằng `loadtest/rollout_probe.py` ở T39 (mục 6), không lặp lại bằng
  Locust.
