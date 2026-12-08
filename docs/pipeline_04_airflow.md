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
  `feat_window_days`, `feat_snapshots`, `stream_version`, `topic_prefix`, `kafka_bootstrap`.
- Thứ tự ưu tiên: config lúc Trigger > Variable `edai_<tên>` > mặc định trong `edai_common.DEFAULTS`.
  Ví dụ Trigger w/ config `{"gold_version": "gold_v4"}`.
- Config được kiểm tra theo Param trước khi tạo run: version chỉ gồm `A-Za-z0-9_-`, `source_prefix` dạng `a/b`,
  `feat_window_days`/`feat_snapshots` là số dương. Giá trị sai (có dấu cách, `;`, `..`) bị từ chối ngay ở form Trigger,
  không lọt vào dòng lệnh của container.
- Giá trị khởi tạo được đặt trong `compose.airflow.yaml` (`AIRFLOW_CONN_EDAI_MINIO`, `AIRFLOW_VAR_EDAI_*`).
- Code DP2/DP3 nằm trong identity của snapshot (`code_sha256`), nên sau khi sửa code phải dùng version mới.
  Mặc định hiện tại: `smoke_v1` (Bronze), `smoke_v3` (Silver), `gold_v4`, `feat_v3`
  (nâng ngày 06/12/2026 khi fingerprint code chuyển sang chuẩn hóa xuống dòng).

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
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp1_ingest_bronze -c '{"gold_version": "gold_v4"}'
```

Chạy lại cùng tham số là idempotent (`already_published`). Nếu đổi quy tắc/code của một zone, dùng version mới cho zone đó.

## Bằng chứng cần chụp

- Trang DAGs có 3 pipeline (và DP4), mỗi DAG một ảnh Graph View xanh, và trang Browse → DAG Runs cho thấy
  DP2/DP3 do `trigger_dp2`/`trigger_dp3` kích hoạt.
- Admin → Connections (`edai_minio`) và Admin → Variables: chứng minh không ghi cứng.
- Log các task `validate_*` (mỗi dòng check `ok: true`) và file `output\validation\validation_*.json`.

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

Không dùng `docker compose down -v` (xóa volume MinIO). Task lỗi giữ lại container để đọc log.

## Phạm vi kiểm thử

`tests_airflow/test_dags.py` kiểm tra DagBag không lỗi import, thứ tự task, Param từ chối giá trị nguy hiểm,
lệnh render từ Jinja (mặc định, Variable, config) và conf truyền sang DAG kế tiếp. Image Airflow không có pytest,
nên file chạy được trực tiếp bằng python (có pytest thì `python -m pytest` cũng được):

```bash
docker cp tests_airflow/test_dags.py edai-synthetic-airflow-1:/tmp/test_dags.py
docker exec edai-synthetic-airflow-1 python /tmp/test_dags.py
```

Chuỗi DP1 → DP2 → DP3 đã được chạy thật trên Airflow 2.10.5 (Docker Desktop) với `smoke_v1`/`smoke_v2`/`gold_v3`/`feat_v2`.
