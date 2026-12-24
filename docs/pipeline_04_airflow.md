# Orchestration: 3 pipeline trên Airflow (+ stream)

Mỗi pipeline là một DAG riêng, mỗi DAG có stage **ingest** và stage **validate**. Task chạy trong container
của image đã build (Airflow chỉ điều phối). Mọi kết nối và biến nằm trong Airflow, không ghi cứng trong DAG.

| DAG | Rubric | Task | Việc làm |
|---|---|---|---|
| `edai_dp1_ingest_bronze` | DP1 | `ingest_to_bronze` → `validate_bronze` → `should_trigger_dp2` → `trigger_dp2` | Chép Parquet nguồn sang Bronze, kiểm SHA256/schema/số dòng, ghi `_SUCCESS.json`; validate đọc lại marker/report, `verified_files == expected_files` |
| `edai_dp2_bronze_to_gold` | DP2 | `ingest_silver` → `validate_silver` → `ingest_gold` → `validate_gold` → `should_trigger_dp3` → `trigger_dp3` | Silver: chuẩn hóa, khử trùng, SCD2 `stg_*`. Gold: `dim_`/`fact_`/`agg_`, quality gate FK và đối soát với Silver. Validate: marker/report/checksum, file không đổi, đủ bảng, mọi check passed |
| `edai_dp3_feature_table` | DP3 | `build_features` → `validate_features` | Tạo `feat_customer_orders_90d` có `event_timestamp` + `created`; validate checks của job và cột bắt buộc |
| `edai_dp4_stream_kafka` | thêm | `stream_kafka_to_silver` | Kafka → Silver, loại trùng `event_id`, chịu event muộn (xem `pipeline_05_stream.md`) |

> Đổi tên so với tài liệu cũ: "DP2" Bronze→Silver và "DP3" Silver→Gold trong code nay gộp thành **DP2** của rubric;
> **DP3** của rubric là bảng feature offline.

## Connection và Variables (đặt trong Airflow)

- Connection `edai_minio` (Admin → Connections): login, password và `endpoint_url` trong extra. Task lấy qua `{{ conn.edai_minio... }}`.
- Variables `edai_*` (Admin → Variables): `source_prefix`, `bronze_version`, `silver_version`, `gold_version`, `feat_version`,
  `feat_window_days`, `feat_snapshots`, `feat_snapshot_step_days` (khoảng cách giữa các snapshot, mặc định 1 ngày),
  `stream_version`, `topic_prefix`, `kafka_bootstrap`.
- Thứ tự ưu tiên: config lúc Trigger > Variable `edai_<tên>` > mặc định trong `edai_common.DEFAULTS`.
  Ví dụ Trigger w/ config `{"gold_version": "gold_v5"}`.
- Config được kiểm tra theo Param trước khi tạo run: version chỉ gồm `A-Za-z0-9_-`, `source_prefix` dạng `a/b`,
  `feat_window_days`/`feat_snapshots` là số dương. Giá trị sai (có dấu cách, `;`, `..`) bị từ chối ngay ở form Trigger,
  không lọt vào dòng lệnh của container.
- Giá trị khởi tạo nằm trong `compose.airflow.yaml` (`EDAI_MINIO_CONN`, `EDAI_VARIABLES`). Mỗi lần container khởi động,
  lệnh `airflow connections add` và `airflow variables import` ghi chúng vào DB của Airflow nên hiện trên Admin UI.
  Sửa trên UI có hiệu lực ngay, tới lần khởi động lại thì bị ghi đè bằng giá trị trong compose/`.env`.
  Riêng `edai_feat_version` (bản feature mà Feast đang đọc) chỉ được đặt khi chưa có, nên giá trị đã đổi được giữ nguyên.
- Code DP2/DP3 nằm trong identity của snapshot (`code_sha256`), nên sau khi sửa code phải dùng version mới.
  Mặc định hiện tại: `smoke_v1` (Bronze), `smoke_v3` (Silver), `gold_v5`, `feat_v5`
  (Gold và feature nâng ngày 24/12/2026 khi sửa cách đếm `unique_customers`).

## Chuẩn bị và bật Airflow

```powershell
cd D:\edai-synthetic-generator
Remove-Item .\airflow\dags\edai_medallion.py -ErrorAction SilentlyContinue   # DAG cũ, đã được thay bằng 4 DAG
docker compose build generator
docker compose -f compose.yaml -f compose.spark.yaml build spark-job
$env:HOST_OUTPUT_DIR = ((Get-Location).Path -replace '\\','/') + '/output'
# Mật khẩu UI lấy từ .env (AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD, xem .env.example); thiếu thì compose báo lỗi.
docker compose -f compose.yaml -f compose.airflow.yaml build airflow
docker compose -f compose.yaml -f compose.airflow.yaml up -d --force-recreate minio airflow
```

Mở http://localhost:8085 bằng tài khoản trong `.env`. Chờ khoảng 1 phút để thấy 4 DAG;
`docker compose ... ps` hiện `healthy` khi webserver đã sẵn sàng (healthcheck gọi `/health`).
Phải build lại `spark-job` mỗi khi sửa `spark_jobs/`, vì code được COPY vào image lúc build.

## Chạy

Chỉ cần Trigger `edai_dp1_ingest_bronze`. Khi validate xong, DAG tự kích hoạt DP2, rồi DP2 kích hoạt DP3, truyền
đúng các version đã dùng nên cả chuỗi chạy trên cùng một bộ dữ liệu (trước đây trigger tay ba DAG cách nhau vài giây
khiến DP2/DP3 đọc snapshot cũ). DAG sau chỉ chạy khi DAG trước đã validate thành công.

Muốn chạy riêng một DAG (ví dụ chỉ dựng lại Gold), Trigger DAG đó w/ config `{"run_next": "false"}` để không kích hoạt
DAG kế tiếp. Từ Git Bash:

```bash
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp1_ingest_bronze -c '{"gold_version": "gold_v5"}'
```

Chạy lại cùng tham số là idempotent (`already_published`). Nếu đổi quy tắc/code của một zone, dùng version mới cho zone đó.

## Ảnh minh chứng (chạy ngày 08/12/2026, Airflow 2.10.5)

![Trang DAGs](images/airflow/01_dags.png)
*Ảnh 1: Trang DAGs có 3 pipeline của rubric (DP1, DP2, DP3) và DP4 stream; lần chạy gần nhất đều thành công.
Các vòng đỏ ở cột Runs là những lần chạy ngày 07–08/12 khi Variable `edai_datahub_gms` vẫn trỏ tới DataHub đã tắt:
dữ liệu vẫn kiểm tra đạt, chỉ bước gửi lên DataHub lỗi (cách tránh: [Plan_project.md](../Plan_project.md), bước 8).
Hai banner vàng là cảnh báo của Airflow vì lab chạy một container với SQLite và SequentialExecutor, không dùng cho production.*

![Graph DP1](images/airflow/02_dp1_graph.png)
*Ảnh 2: DP1 Nguồn → Bronze. `ingest_to_bronze` (DockerOperator, image generator) chép Parquet từ bucket `source-department`
sang Bronze và kiểm tra SHA256, schema, số dòng; `validate_bronze` (image Spark) đọc lại marker và báo cáo của Bronze;
`should_trigger_dp2` (ShortCircuitOperator) chỉ đi tiếp khi `run_next = "true"`; `trigger_dp2` (TriggerDagRunOperator)
kích hoạt DP2 và truyền các version đã dùng.*

![Graph DP2](images/airflow/03_dp2_graph.png)
*Ảnh 3: DP2 Bronze → Silver → Gold, mỗi zone có cặp ingest + validate. `ingest_silver` (Spark) chuẩn hóa, khử trùng,
dựng lịch sử SCD2; `validate_silver` kiểm tra file đã công bố và các quality check; `ingest_gold` dựng `dim_`/`fact_`/`agg_`
với quality gate FK; `validate_gold` kiểm tra Gold; cuối cùng kích hoạt DP3.*

![Graph DP3](images/airflow/04_dp3_graph.png)
*Ảnh 4: DP3 Gold → bảng feature. `build_features` (Spark) tạo `feat_customer_orders_90d` có `event_timestamp` và `created`;
`validate_features` kiểm tra các check của job và cột bắt buộc.*

![DAG Runs](images/airflow/05_dag_runs.png)
*Ảnh 5: Browse → DAG Runs. Hai chuỗi chạy (15:15 và 15:35): chỉ Trigger DP1, DP2 và DP3 tự chạy nối tiếp trong vòng một phút.
Cột Conf cho thấy `trigger_dp2`/`trigger_dp3` truyền đúng các version (`smoke_v1`, `smoke_v3`, `gold_v4`, `feat_v3`)
nên cả chuỗi chạy trên cùng một bộ dữ liệu.*

![Connections](images/airflow/06_connections.png)
*Ảnh 6: Admin → Connections. Mọi task đọc thông tin MinIO từ Connection `edai_minio`, không ghi cứng trong DAG.*

![Variables](images/airflow/07_variables.png)
*Ảnh 7: Admin → Variables. Version dữ liệu, prefix nguồn, Kafka... dùng chung cho cả 4 DAG; mỗi lần Trigger có thể ghi đè bằng config.*

![Log validate_gold](images/airflow/08_validate.png)
*Ảnh 8: Log task `validate_gold` (Logs của task instance). Mỗi check in ra `"ok": true` kèm chi tiết, ví dụ file đã công bố
không bị thay đổi (18/18 object) và `dim_customer` (SCD2) có 2.150 dòng so với 1.938 khách trong `agg_customer_ltv`.
Báo cáo đầy đủ của mỗi lần validate được lưu ở `output\validation\validation_<zone>_<version>.json`.*

## Lỗi thường gặp

| Lỗi | Cách xử lý |
|---|---|
| `HOST_OUTPUT_DIR` báo thiếu khi `up` | Đặt biến trong cùng cửa sổ PowerShell |
| `Cannot connect to the Docker daemon` | Docker Desktop phải chạy; kiểm tra mount `/var/run/docker.sock` |
| `network ... not found` | `docker network ls`, sửa `EDAI_DOCKER_NETWORK` |
| Lỗi mount/`invalid mount path` | Thử `HOST_OUTPUT_DIR=/run/desktop/mnt/host/d/edai-synthetic-generator/output` |
| `No such image` | Build lại hai image ở trên |
| DAG Import Error | Mở banner đỏ trên UI hoặc `docker compose ... logs airflow` |
| `validate_*` đỏ | Mở log task, dòng có `"ok": false` cho biết kiểm tra nào hỏng |
| `required variable AIRFLOW_ADMIN_PASSWORD` | Thêm `AIRFLOW_ADMIN_PASSWORD` vào `.env` |
| Form Trigger báo `does not match` | Giá trị config sai mẫu (xem phần Variables) |
| `identity ... differs` / version đã tồn tại | Code hoặc input đổi so với snapshot cũ: dùng version mới |

Không dùng `docker compose down -v` (xóa volume Kafka và PostgreSQL). Task lỗi giữ lại container để đọc log.

## Phạm vi kiểm thử

`tests_airflow/test_dags.py` kiểm tra DagBag không lỗi import, thứ tự task, Param từ chối giá trị nguy hiểm,
lệnh render từ Jinja (mặc định, Variable, config) và conf truyền sang DAG kế tiếp. Image Airflow không có pytest,
nên file chạy được trực tiếp bằng python (có pytest thì `python -m pytest` cũng được):

```bash
docker cp tests_airflow/test_dags.py edai-synthetic-airflow-1:/tmp/test_dags.py
docker exec edai-synthetic-airflow-1 python /tmp/test_dags.py
```

Chuỗi DP1 → DP2 → DP3 đã được chạy thật trên Airflow 2.10.5 (Docker Desktop) với `smoke_v1`/`smoke_v3`/`gold_v4`/`feat_v3`,
lần gần nhất ngày 08/12/2026 (ảnh 2–5).
