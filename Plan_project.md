# Bắt đầu ở đây: chạy toàn bộ project từ đầu

Đồ án dữ liệu thương mại điện tử. Python sinh dữ liệu nguồn rồi chạy qua các bước sau:

```text
generator ──► MinIO (source-department) ──► DP1 Bronze ──► DP2 Silver/Gold ──► DP3 feature table      (Airflow điều phối)
    └──────► Kafka ──► Flink (baseline vs tối ưu)  và  DP4 Spark Streaming ──► Silver
Gold ──► PostgreSQL warehouse (indexing)
Task validate ──► DataHub (catalog, lineage, assertions)
```

Mọi thứ chạy trong Docker, nên không cần cài Python, Spark hay Java trên Windows. Các lệnh dưới đây chạy trong
**Windows PowerShell**, tại thư mục project (đã chạy thử từng lệnh). Lần đầu chạy hết khoảng 30–45 phút, phần lớn là thời gian
build image. Đã chạy rồi và muốn chạy lại thì xem thêm mục [Chạy lại](#chạy-lại-khi-đã-có-dữ-liệu).

## Bước 0. Chuẩn bị

- Docker Desktop đang chạy, cấp ít nhất 6 GB RAM (Settings → Resources) và còn khoảng 15 GB đĩa trống.
- Lần build đầu cần Internet để tải image, jar Spark/Flink và package Kafka cho Spark.

```powershell
cd D:\edai-synthetic-generator
docker version
if (-not (Test-Path .env)) { Copy-Item .env.example .env }   # đã có .env thì giữ nguyên, chỉ thêm dòng còn thiếu
notepad .env
```

Trong `.env` cần kiểm tra:

| Biến | Ghi chú |
|---|---|
| `HOST_OUTPUT_DIR` | Đường dẫn thật tới thư mục `output`, dùng dấu `/`, ví dụ `D:/edai-synthetic-generator/output`. Sai thì task Airflow không thấy dữ liệu |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | Tài khoản Airflow UI. Mỗi lần container Airflow khởi động, mật khẩu được đặt lại theo `.env` |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | Tài khoản MinIO. Đổi được bất cứ lúc nào, sau đó chạy lại `up -d` cho MinIO và Airflow |
| `WAREHOUSE_PASSWORD` | Chỉ có tác dụng lần đầu tạo volume PostgreSQL |

Thiếu `.env` hoặc thiếu biến thì lệnh compose của Airflow báo `required variable ... is missing a value`.
`.env` chứa mật khẩu nên không commit (đã có trong `.gitignore`). Compose tự đọc `.env` mỗi lần chạy.

### RAM: không để các stack chạy chồng lên nhau

Máy ảo Docker trên Windows mặc định dùng tối đa một nửa RAM của máy (khoảng 8 GB với máy 16 GB). Mỗi bước bật thêm
container và **container không tự tắt khi sang bước sau**. Nếu cứ thế làm tiếp từ bước 4 đến bước 9, tổng RAM vượt 8 GB:
máy ảo treo, `docker ps` báo lỗi 500, lệnh đang chạy (Flink, test Spark...) đứng im.

| Stack | RAM (đo với bộ smoke) | Cần ở bước |
|---|---|---|
| MinIO + Kafka | ~0,8 GB | 2 → 9 (luôn bật) |
| Airflow | ~1–1,5 GB, cộng ~1,3 GB cho mỗi task Spark đang chạy | 4, 5, 8 |
| Flink | ~2,5 GB, cộng ~0,5 GB mỗi lần `sql-client` | 6 |
| Warehouse PostgreSQL | ~0,1–0,3 GB | 7 |
| DataHub | ~3,7–4 GB | 8 |
| Test Spark / job Spark chạy tay | ~1,3 GB | 7, kiểm thử |

Vì vậy, **đầu mỗi bước 6, 7, 8 và phần kiểm thử, chạy lệnh dừng mọi container EDAI trừ MinIO và Kafka** (dữ liệu giữ nguyên):

```powershell
docker ps --format "{{.Names}}" | Where-Object { $_ -like "edai-*" -and $_ -notmatch "^edai-synthetic-(minio|kafka)-" } | ForEach-Object { docker stop $_ }
```

Airflow, DataHub và warehouse có `restart: unless-stopped`: đang chạy lúc Docker Desktop tắt thì sẽ tự bật lại khi Docker
khởi động, còn đã `docker stop` thì không. Xem đang chạy gì và tốn bao nhiêu RAM: `docker stats --no-stream`.

## Bước 1. Build các image

```powershell
docker compose build generator
docker compose -f compose.yaml -f compose.spark.yaml build spark-job
docker compose -f compose.yaml -f compose.airflow.yaml build airflow
docker compose -f compose.yaml -f compose.flink.yaml build jobmanager
```

Code Python được COPY vào image lúc build. Sau khi sửa `edai_generator/`, `pipelines/` hoặc `spark_jobs/`, build lại image tương ứng.
Riêng thư mục DAG Airflow được mount trực tiếp, sửa xong không cần build lại.

## Bước 2. Bật MinIO và Kafka

```powershell
docker compose up -d --wait minio kafka
```

MinIO console: http://localhost:9011, đăng nhập bằng `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` trong `.env`.
Container `kafka-init` thoát với mã 0 là bình thường: nó chỉ chuẩn bị quyền ghi cho volume.

## Bước 3. Sinh dữ liệu nhỏ (smoke) và đưa lên MinIO

```powershell
docker compose run --rm --entrypoint python generator generate_data.py --config configs/smoke.json --out /data/smoke --checksums
docker compose run --rm generator upload --out /data/smoke
```

- Lệnh đầu sinh sáu bảng Parquet, kiểm tra lại toàn bộ (kể cả SHA256) và lập lịch stream cho 2.000 đơn đầu.
  Kết quả đúng khi màn hình có `"hoan_thanh": true` và `"kiem_tra_du_lieu": true` (`"da_du_100gb": false` là bình thường với bộ nhỏ).
- Lệnh `upload` đưa dữ liệu vào `source-department/synthetic/smoke`, rồi ghi `_READY.json` cuối cùng.
- Dữ liệu nằm ở `output\smoke` trên Windows. Bảng chi tiết các file ở [Phụ lục A](#phụ-lục-a-dữ-liệu-được-sinh).
- Chạy lại cả hai lệnh là an toàn. Nếu `output\smoke` đã có dữ liệu do generator sinh, lệnh đầu tự tiếp tục với cùng cấu hình
  (bộ đã sinh xong thì chỉ kiểm tra lại, dữ liệu không đổi vì seed cố định); `upload` bỏ qua file đã có.
  Muốn sinh bộ khác (đổi config) thì dùng `--out` mới: dùng lại thư mục cũ sẽ báo `Configuration/version differs from checkpoint`.

## Bước 4. Chạy DP1 → DP2 → DP3 bằng Airflow

```powershell
docker compose -f compose.yaml -f compose.airflow.yaml up -d --wait airflow
```

Mở http://localhost:8085 và đăng nhập bằng `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`. Sau khoảng 1 phút sẽ thấy 4 DAG.
Bấm nút ▶ (**Trigger DAG**) ở `edai_dp1_ingest_bronze`. Form tham số hiện ra: để trống tất cả rồi bấm **Trigger**.
Chỉ cần trigger DAG này, hai DAG sau tự chạy:

| DAG | Việc làm | Tự kích hoạt |
|---|---|---|
| `edai_dp1_ingest_bronze` | Nguồn → Bronze, rồi validate | DP2 |
| `edai_dp2_bronze_to_gold` | Bronze → Silver (khử trùng, SCD2) → Gold (star schema), validate từng zone | DP3 |
| `edai_dp3_feature_table` | Gold → `feat_customer_orders_90d` (point-in-time), validate | — |

Cả chuỗi mất khoảng 3 phút với bộ smoke. Theo dõi ở **Browse → DAG Runs**; kết quả validate nằm ở `output\validation\validation_*.json`.
Version mặc định: Bronze `smoke_v1`, Silver `smoke_v3`, Gold `gold_v4`, feature `feat_v3`. Muốn dùng version khác, điền vào form
Trigger (ví dụ `gold_version` = `gold_v4`). Hoặc trigger bằng lệnh:

```powershell
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp1_ingest_bronze
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp1_ingest_bronze -c '{\"gold_version\": \"gold_v4\"}'
docker exec edai-synthetic-airflow-1 airflow dags list-runs -d edai_dp3_feature_table
```

Trong PowerShell phải viết `\"` bên trong JSON như trên, nếu không Airflow nhận JSON hỏng.
Chi tiết, cách chạy riêng một DAG và lỗi thường gặp: [docs/pipeline_04_airflow.md](docs/pipeline_04_airflow.md).

## Bước 5. Phát stream vào Kafka và chạy DP4 (Spark Streaming)

```powershell
docker compose run --rm generator produce --out /data/smoke --bootstrap kafka:9092 --speed 0 --max-rate 2000 --fresh-topics
```

`--fresh-topics` xóa rồi tạo lại hai topic `edai.clickstream` và `edai.payment_callbacks`, để Kafka chứa đúng một lần replay.
Nếu topic đã có dữ liệu mà thiếu cờ này, lệnh sẽ từ chối: replay lần hai làm mọi event thành bản trùng đến muộn.
`--speed 0` phát ngay nhưng vẫn giữ thứ tự đến, nên event muộn vẫn đến muộn.

Sau đó trigger DP4. Job đọc Kafka, loại trùng theo `event_id`, chịu event muộn tới 15 phút và ghi Silver streaming:

```powershell
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp4_stream_kafka                                   # lần đầu: stream_v2
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp4_stream_kafka -c '{\"stream_version\": \"stream_v3\"}'   # các lần sau
```

**Mỗi lần chạy lại lệnh `produce --fresh-topics` phải dùng `stream_version` mới.** Checkpoint của version cũ trỏ tới offset
của topic đã bị xóa, DP4 sẽ báo mất event và thất bại. Xem các version đã dùng bằng `Get-ChildItem .\output\stream`.
Báo cáo nằm ở `output\stream\<stream_version>\<thời điểm>\stream_report.json`; đạt khi có `"passed": true`.
Xem [docs/pipeline_05_stream.md](docs/pipeline_05_stream.md).

## Bước 6. Flink: so sánh baseline và bản tối ưu

Bước này chỉ cần Kafka. Flink chiếm khoảng 2,5–3 GB, nên dòng đầu dừng Airflow và các stack khác
(xem [RAM](#ram-không-để-các-stack-chạy-chồng-lên-nhau)); bỏ qua dòng này thì máy ảo Docker dễ treo ở lần nộp job thứ hai.

```powershell
docker ps --format "{{.Names}}" | Where-Object { $_ -like "edai-*" -and $_ -notmatch "^edai-synthetic-(minio|kafka)-" } | ForEach-Object { docker stop $_ }
docker compose -f compose.yaml -f compose.flink.yaml up -d --wait jobmanager taskmanager
Remove-Item -Recurse -Force .\output\flink_out -ErrorAction SilentlyContinue
docker compose -f compose.yaml -f compose.flink.yaml exec jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/01_baseline.sql
docker compose -f compose.yaml -f compose.flink.yaml exec jobmanager ./bin/sql-client.sh -f /opt/flink/jobs/02_optimized.sql
```

`sql-client` chỉ nộp job rồi thoát (in ra `Job ID`). Mở Flink UI http://localhost:8082 → **Completed Jobs**, chờ hai job ở
trạng thái `FINISHED` (vài giây với bộ smoke), rồi so sánh kết quả với dữ liệu thật trong Kafka:

```powershell
docker compose run --rm --no-deps --entrypoint python -v "${PWD}:/work" -w /work generator scripts/summarize_flink.py --bootstrap kafka:9092
```

Kết quả ghi ở `output\flink_summary.json`. Kỳ vọng: baseline mất vài trăm click đến muộn và đếm thừa 34 callback trùng,
còn bản tối ưu đếm đúng. Xem bảng số đã đo trong [docs/pipeline_07_flink.md](docs/pipeline_07_flink.md).

## Bước 7. Warehouse PostgreSQL và indexing

```powershell
docker ps --format "{{.Names}}" | Where-Object { $_ -like "edai-*" -and $_ -notmatch "^edai-synthetic-(minio|kafka)-" } | ForEach-Object { docker stop $_ }   # dừng Flink...
$c = "docker compose -f compose.yaml -f compose.spark.yaml"
Invoke-Expression "$c run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark-job --master local[2] --driver-memory 1g /opt/app/spark_jobs/export_warehouse.py --gold-version gold_v4 --out /data/warehouse_csv"
docker compose -f compose.yaml -f compose.warehouse.yaml up -d --wait warehouse
$w = "docker compose -f compose.yaml -f compose.warehouse.yaml exec -T warehouse psql -v ON_ERROR_STOP=1 -U edai -d edai_dw"
Invoke-Expression "$w -f /sql/reset.sql"
Invoke-Expression "$w -f /csv/schema.sql"
Invoke-Expression "$w -f /sql/load.sql"
Invoke-Expression "$w -f /sql/queries.sql" | Tee-Object .\output\warehouse_before.txt
Invoke-Expression "$w -f /sql/indexes.sql"
Invoke-Expression "$w -f /sql/queries.sql" | Tee-Object .\output\warehouse_after.txt
Invoke-Expression "$w -f /sql/constraints.sql"
```

Chạy lại cả khối là an toàn: `reset.sql` và `schema.sql` xóa rồi tạo lại bảng (kèm index), nên lần đo "trước index" luôn đúng.
`constraints.sql` chạy sau cùng, thêm khóa chính và khóa ngoại để DBeaver vẽ được quan hệ dim–fact.
So hai file `warehouse_*.txt`: plan đổi từ `Seq Scan` sang `Index Scan` / `Index Only Scan`, thời gian giảm.
Xem [docs/data_storage.md](docs/data_storage.md).

## Bước 8. DataHub: catalog, lineage và assertions

```powershell
docker ps --format "{{.Names}}" | Where-Object { $_ -like "edai-*" -and $_ -notmatch "^edai-synthetic-(minio|kafka)-" } | ForEach-Object { docker stop $_ }   # dừng Flink, warehouse...
docker compose -f compose.datahub.yaml up -d --wait          # cần khoảng 4 GB RAM; lần đầu tải khoảng 3 GB image
# trong .env: EDAI_DATAHUB_GMS=http://datahub-gms:8080, rồi tạo lại Airflow để nhận Variable
docker compose -f compose.yaml -f compose.airflow.yaml up -d --wait airflow
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp1_ingest_bronze
```

Mỗi task `validate_*` gửi schema, lineage và assertions của zone lên DataHub. Mở http://localhost:9002
(`datahub` / `datahub`). DataHub + Airflow + một task Spark là khoảng 7 GB, vừa sát mức 8 GB: đừng bật thêm Flink,
warehouse hay chạy test trong lúc này. Xong bước này, dừng lại bằng lệnh ở dòng đầu khối trên.
Khi DataHub tắt, để trống `EDAI_DATAHUB_GMS=` trong `.env` rồi tạo lại Airflow (hoặc xóa Variable `edai_datahub_gms`
trên Admin → Variables). Nếu không, các task `validate_*` báo lỗi vì không gửi được lên DataHub, dù dữ liệu vẫn đạt.
Chi tiết, bằng chứng cần chụp và cách gửi thủ công: [docs/data_governance.md](docs/data_governance.md).

## Bước 9 (tùy chọn). Bộ dữ liệu lớn và tối ưu Spark

| Việc | Lệnh / tài liệu |
|---|---|
| Bộ `ml_history` (200.000 đơn, 347 ngày) cho feature/ML và benchmark | `docker compose run --rm --entrypoint python generator generate_data.py --config configs/ml_history.json --out /data/ml_history --stream-orders 0 --checksums`, rồi `upload --out /data/ml_history` và trigger DP1 với `{"source_prefix": "synthetic/ml_history", "bronze_version": "ml_v1", "silver_version": "ml_silver_v1", "gold_version": "ml_gold_v1", "feat_version": "ml_feat_v1"}` |
| Benchmark Spark (AQE, skew join, broadcast, salting) | [docs/spark_optimization.md](docs/spark_optimization.md) |
| Spark cluster (master/worker/history UI) | [docs/pipeline_03_gold.md](docs/pipeline_03_gold.md) |
| 100 GB thật | [docs/large_data.md](docs/large_data.md): cần nhiều giờ và khoảng 250 GB đĩa trống |

## Kiểm thử

Test Spark tự chạy Spark local (~1,3 GB) và không cần stack nào khác; test DAG cần container Airflow đang chạy.
Trước khi chạy, dừng Flink và DataHub bằng lệnh ở mục [RAM](#ram-không-để-các-stack-chạy-chồng-lên-nhau), rồi bật lại
Airflow nếu cần chạy test DAG: `docker compose -f compose.yaml -f compose.airflow.yaml up -d --wait airflow`.

```powershell
# Generator (49 test)
docker compose run --rm --no-deps -u 0 --entrypoint sh -v "${PWD}:/src:ro" generator -c "pip install -q pytest; cp -r /src/edai_generator /src/pipelines /src/spark_jobs /src/tests /src/configs /tmp/ && cd /tmp && python -m pytest -q tests"
# DAG Airflow (9 test)
docker cp tests_airflow/test_dags.py edai-synthetic-airflow-1:/tmp/test_dags.py
docker exec edai-synthetic-airflow-1 python /tmp/test_dags.py
```

```powershell
# Spark (tests_spark/, Spark local trong image Spark)
docker compose -f compose.yaml -f compose.spark.yaml run --rm --no-deps -u 0 --entrypoint sh -v "${PWD}:/src:ro" spark-job -c "cp -r /src/edai_generator /src/pipelines /src/spark_jobs /src/tests /src/tests_spark /src/configs /tmp/ && cd /tmp && for t in tests_spark/test_*.py; do PYTHONPATH=/tmp /opt/spark/bin/spark-submit --master local[2] `$t || exit 1; done"
```

Không chép cả thư mục project vào container: `output/` có thể rất lớn.

## Chạy lại khi đã có dữ liệu

| Bước | Chạy lại thế nào |
|---|---|
| 1 Build | Chỉ cần khi đã sửa code (`edai_generator/`, `pipelines/`, `spark_jobs/`, `infra/`) |
| 3 Sinh dữ liệu | Chạy lại đúng lệnh (tự tiếp tục/kiểm tra lại); đổi config thì dùng `--out` mới. `upload` chạy lại an toàn |
| 4 Airflow | Trigger lại với cùng version: job báo `already_published`, dùng lại snapshot cũ (vẫn xanh). Đã sửa code DP2/DP3 thì dùng version mới |
| 5 Kafka + DP4 | `produce --fresh-topics`, rồi DP4 với `stream_version` **mới** |
| 6 Flink | Xóa `output\flink_out` rồi nộp lại job; cần Kafka có đúng một lần replay (bước 5) |
| 7 Warehouse | Chạy lại cả khối |

## Dừng, chạy lại, dọn dẹp

```powershell
docker ps --format "{{.Names}}" | Where-Object { $_ -like "edai-*" } | ForEach-Object { docker stop $_ }   # dừng tất cả (kể cả DataHub), giữ dữ liệu
docker compose up -d --wait minio kafka                                                                   # chạy lại
```

- Không dùng `docker compose down -v`: lệnh này xóa volume Kafka và PostgreSQL. Dữ liệu MinIO nằm ở `output\minio`; đừng xóa thư mục này.
- Sinh dữ liệu bị dừng giữa chừng: chạy lại đúng lệnh, thêm `--resume`. Đổi seed hoặc config thì dùng thư mục output mới.
- Xem container đang chạy: `docker ps --format "table {{.Names}}\t{{.Status}}"`.

## Lỗi thường gặp

| Lỗi | Cách xử lý |
|---|---|
| `required variable ... is missing a value` | Chưa có `.env` hoặc thiếu biến (so với `.env.example`) |
| Lệnh đứng im (Flink `sql-client`, test Spark, task Airflow), `docker ps` báo lỗi 500, `docker info` không trả lời | Máy ảo Docker hết RAM vì nhiều stack chạy cùng lúc (xem [RAM](#ram-không-để-các-stack-chạy-chồng-lên-nhau)). Restart Docker Desktop (Troubleshoot → Restart, hoặc tắt hẳn rồi chạy `wsl --shutdown`). Stack nào đang chạy lúc treo sẽ tự bật lại, nên chạy ngay lệnh dừng ở mục RAM, rồi chạy lại lệnh đang dở. Muốn chạy nhiều stack cùng lúc thì tăng RAM cho Docker: tạo `%USERPROFILE%\.wslconfig` có `[wsl2]` và `memory=10GB`, rồi `wsl --shutdown` |
| Không đăng nhập được Airflow | Mật khẩu theo `AIRFLOW_ADMIN_PASSWORD` trong `.env`; sửa xong chạy lại `up -d --wait airflow` của bước 4 |
| `Output is not empty` ở bước 3 | Thư mục `--out` có file nhưng không phải do generator tạo (không có `journal.sqlite`): dùng `--out` mới |
| `Configuration/version differs from checkpoint` | Thư mục đã sinh bằng config khác: dùng `--out` mới |
| `Kafka topics already hold messages` | Thêm `--fresh-topics` (hoặc `--append` nếu cố ý ghi thêm) |
| DP4 báo mất event sau khi tạo lại topic | Trigger DP4 với `stream_version` mới |
| `identity ... differs` hoặc version đã tồn tại | Code hoặc input đã đổi: dùng version mới |
| Task Airflow đỏ | Mở log task; container lỗi được giữ lại để xem log |
| `Topic ... không còn message nào` ở summarize | Chạy lại bước 5 (`produce --fresh-topics`) |

---

## Phụ lục A. Dữ liệu được sinh

Container ghi vào `/data/smoke`, tức `D:\edai-synthetic-generator\output\smoke` trên Windows.

| Đường dẫn bên trong | Nội dung |
|---|---|
| `source/offline/customers/` | 2.000 khách hàng, ảnh chụp lúc đăng ký |
| `source/offline/products/` | 1.000 sản phẩm |
| `source/offline/orders/` | 12.000 đơn hàng |
| `source/offline/order_items/` | Chi tiết đơn, gồm bản sao được chèn |
| `source/offline/payments/` | Các lần thanh toán; có hai phiên bản schema |
| `source/offline/customer_changes/` | 2.150 ảnh chụp/lần đổi thông tin khách hàng |
| `stream/events.jsonl` | Sự kiện cho 2.000 đơn đầu, có lịch đến muộn và callback trùng |
| `manifest.json` | Số lượng và số byte Parquet thực tế |
| `evidence/validation.json` | Kết quả kiểm tra file độc lập |
| `stream/plan_report.json` | Thống kê sự kiện; chưa phải bằng chứng đã gửi Kafka |
| `stream/delivery_report.json` | Bằng chứng đã gửi Kafka (sau bước 5) |

Xem vài dòng Parquet ngay trong terminal:

```powershell
docker compose run --rm generator preview /data/smoke/source/offline/orders/part-000000000001.parquet
docker compose run --rm generator preview /data/smoke/source/offline/customer_changes/part-000000000001.parquet --rows 25
```

| Dữ liệu | Quy tắc chính |
|---|---|
| Khách hàng | ID duy nhất; ngày đăng ký trước khi đặt đơn; khoảng 80% ở TP.HCM |
| Sản phẩm | 75% danh mục là electronics trong các profile đi kèm |
| Đơn hàng | Chọn customer_id đã tồn tại; mỗi đơn có 1–4 sản phẩm khác nhau |
| Chi tiết đơn | Giá theo sản phẩm; `line_amount = quantity * unit_price - discount_amount` |
| Thanh toán | Cùng order_id, số tiền bằng tổng đơn; một số đơn có lần thử thất bại trước khi thành công |
| Lịch sử khách | 5% khách đổi segment; một nửa nhóm này đổi lần thứ hai |

Code chủ động chèn các vấn đề để xử lý trong lab:

- Khoảng 2% dòng cuối của `order_items` là bản sao cùng ID, khác `created_ts` 1 giây.
- Payment v1 **không có** cột `failure_reason`; v2 bổ sung cột này.
- Khoảng 15% clickstream từ mobile đến muộn 5–10 phút trong đồng hồ mô phỏng.
- Khoảng 1,5% callback cuối là bản gửi lại với cùng event/payment ID.

Các bảng dùng chung một logic nghiệp vụ để khóa ngoại và số tiền khớp nhau. Cùng seed, cùng config và cùng phiên bản code
cho ra cùng dữ liệu.

## Phụ lục B. Đọc code theo thứ tự

1. `generate_data.py`: luồng ba bước sinh, kiểm tra, lập lịch stream.
2. `configs/smoke.json`: số khách, số đơn, seed, tỷ lệ lỗi.
3. `edai_generator/model.py`: `customer()`, `product()`, `make_order()`, rồi `customer_changes()` (nguồn cho SCD2).
4. `edai_generator/schemas.py`: cột và kiểu dữ liệu Parquet.
5. `edai_generator/offline.py`: vòng lặp theo lô, chèn bản sao, checkpoint.
6. `edai_generator/validate.py`: các câu SQL kiểm tra kết quả.
7. `edai_generator/streaming.py`: event time, arrival time, gửi Kafka.
8. `edai_generator/storage.py`: upload nguồn lên MinIO.
9. `pipelines/dp1_source_to_bronze.py`, rồi `spark_jobs/` (DP2 Silver, DP3 Gold, feature, DP4), `airflow/dags/`, `flink_jobs/`.

Dòng `orders: 12000` trong config là số đơn tối thiểu. Khi `target_gb` là `null`, chương trình dừng đúng số đơn đó.
Khi có mục tiêu byte, chương trình thêm đơn tới khi đủ cả số đơn tối thiểu lẫn dung lượng thực tế.

| Config | Mục đích |
|---|---|
| `smoke.json` | Kiểm tra code nhanh; lịch sử đơn khoảng 3 giờ 20 phút |
| `ml_history.json` | 200.000 đơn trải khoảng 347 ngày, để luyện feature/label theo thời gian |
| `calibrate.json` | Đo thử mục tiêu Parquet 100 MB trên máy bạn |
| `full_100gb.json` | Sinh tối thiểu 100 GB Parquet nguồn thực tế |

Không suy ra 100 GB từ số dòng: xem `physical_source_bytes` trong manifest và validator.
Có thể dùng lại MinIO/Kafka của project `edai-foundation` bằng `compose.addon.yaml`, xem [docs/run_windows.md](docs/run_windows.md).
