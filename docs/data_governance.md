# Data governance: DataHub (catalog, lineage, validation cho DP1/DP2/DP3)

DataHub là catalog trung tâm của project. Nó hiển thị mọi bảng của các zone nguồn → Bronze → Silver → Gold → feature,
cùng schema, lineage giữa các bảng và các DAG Airflow, và kết quả validate dưới dạng **Assertions** (tab *Quality*).

## Cách hoạt động

```text
Airflow DAG ──► task ingest_* (Spark/Python) ──► MinIO: snapshot + _SUCCESS.json + report
            └─► task validate_* ── spark_jobs/validate_zone.py ── kiểm tra ──► output/validation/*.json
                                        └── spark_jobs/datahub_emit.py ── REST ──► DataHub GMS ──► UI :9002
```

Metadata được gửi từ **chính task validate** của mỗi zone, ngay sau khi kiểm tra xong. Vì vậy:

- Một zone chỉ xuất hiện trên DataHub sau khi đã được validate.
- Kết quả gửi lên là kết quả thật của lần chạy đó: validate thất bại vẫn gửi, assertion hiện **FAILURE**.
- Chỉ bật khi Airflow Variable `edai_datahub_gms` có giá trị. Để trống thì pipeline chạy như cũ, không cần DataHub.
- Đã bật mà gửi lỗi (GMS tắt, sai địa chỉ) thì task validate thất bại với mã 2 và in rõ lỗi, không bỏ qua trong im lặng.

Không dùng plugin `acryl-datahub-airflow-plugin`, vì các task là `DockerOperator` nên plugin không tự suy ra được
bảng vào/ra. Module `datahub_emit.py` phát DataFlow/DataJob với **cùng dạng URN** mà plugin dùng
(`urn:li:dataFlow:(airflow,<dag_id>,PROD)`), nên sau này gắn thêm plugin để có lịch sử chạy sẽ không bị trùng entity.

## Những gì được đưa lên DataHub

| Entity | Số lượng (bộ smoke) | Nội dung |
|---|---|---|
| Dataset `s3://source-department/<bảng>` | 6 | Bảng nguồn do generator ghi, schema, prefix, fingerprint nguồn |
| Dataset `s3://bronze/<bảng>` | 6 | Bản sao đã kiểm SHA256 |
| Dataset `s3://silver/stg_*` | 7 | Gồm `stg_customer_history` (SCD2) |
| Dataset `s3://gold/{dim,fact,agg}_*` | 8 | Star schema |
| Dataset `s3://gold/feat_customer_orders_90d` | 1 | Bảng feature point-in-time |
| DataFlow (DAG) | 3 | `edai_dp1_ingest_bronze`, `edai_dp2_bronze_to_gold`, `edai_dp3_feature_table`, có link sang Airflow UI |
| DataJob (task) | 8 | `ingest_*`/`build_features` (input → output) và `validate_*` (input = bảng của zone) |
| Assertion | 228 | Mỗi kiểm tra của validate stage và mỗi quality check của job Spark, gắn vào đúng bảng |

Mỗi dataset có:

- **Schema** đọc từ footer Parquet trên MinIO, gồm tên cột và kiểu thật.
- **Properties:** `zone`, `version`, `run_id`, `rows`, `path` của snapshot đang công bố, và thời điểm validate.
- **Stats:** số dòng và số cột theo từng lần validate.
- **Tag** theo zone: `source`, `bronze`, `silver`, `gold`, `feat`.

Tên dataset là tên logic **không gắn version**, ví dụ `gold/fact_orders`. Version và run_id là thuộc tính của lần
công bố mới nhất, nên lineage ổn định qua các version, còn lịch sử nằm ở tab Stats và Quality.

### Lineage cấp bảng

Bảng `UPSTREAMS` trong `spark_jobs/datahub_emit.py` lấy theo các phép đọc và join trong code của từng job:

| Bảng | Nguồn trực tiếp |
|---|---|
| `bronze/<t>` | `source-department/<t>` |
| `silver/stg_<t>` | `bronze/<t>` |
| `silver/stg_customer_history` | `silver/stg_customer_changes` |
| `gold/dim_customer` | `stg_customer_history`, `stg_customers` |
| `gold/dim_product` | `stg_products` |
| `gold/dim_date` | `stg_orders` |
| `gold/fact_orders` | `stg_orders`, `stg_customer_history` |
| `gold/fact_order_items` | `stg_order_items`, `stg_products`, `fact_orders` |
| `gold/fact_payment_attempts` | `stg_payments`, `fact_orders` |
| `gold/agg_daily_sales` | `fact_orders`, `fact_order_items`, `dim_date`, `dim_product` |
| `gold/agg_customer_ltv` | `fact_orders`, `dim_customer` |
| `gold/feat_customer_orders_<N>d` | `fact_orders`, `dim_customer` |

Sửa logic join trong job thì phải sửa bảng này. Test `tests/test_datahub_emit.py` kiểm tra mọi bảng đã công bố đều
có nguồn, và mọi nguồn đều là bảng có thật.

### Assertions (validation)

| Nguồn | Tiền tố trong DataHub | Ví dụ |
|---|---|---|
| Validate stage (`validate_zone.py`) | `validate:` | `validate: marker + report đọc được, checksum khớp`, `validate: fact_orders tồn tại và rows > 0` |
| Quality check của job Spark (trong report) | `job:` | `job: fact_items_orphan_product_sk`, `job: history_one_current` |

Một check được gắn vào bảng mà tên check nhắc tới, theo tiền tố dài nhất: `orders_items_amount` → `stg_orders`,
`items_order_fk` → `stg_order_items`, `fact_items_*` → `fact_order_items`. Check cấp zone (marker, checksum,
inventory file) được gắn vào mọi bảng của zone. URN của assertion cố định theo (zone, bảng, tên check), nên mỗi lần
chạy thêm một điểm vào lịch sử của cùng assertion. `runId` là run id của Airflow, ví dụ `manual__2026-12-06T09:38:32...`.

## Chạy

DataHub cần khoảng 3,5–4 GB RAM. Nếu Docker Desktop chỉ có 8 GB, tạm dừng các service không dùng tới
(Spark history, warehouse, Flink).

```powershell
# 1. Stack chính phải chạy trước (DataHub gắn GMS vào mạng edai-synthetic_default)
docker compose up -d --wait minio kafka
# 2. DataHub (lần đầu tải khoảng 3 GB image)
docker compose -f compose.datahub.yaml up -d --wait
# 3. Bật gửi metadata: trong .env đặt EDAI_DATAHUB_GMS=http://datahub-gms:8080, rồi tạo lại Airflow
docker compose -f compose.yaml -f compose.airflow.yaml up -d --wait airflow
docker exec edai-synthetic-airflow-1 airflow variables get edai_datahub_gms
# 4. Build lại image Spark nếu chưa có SDK DataHub (acryl-datahub nằm trong infra/spark/requirements.lock)
docker compose -f compose.yaml -f compose.spark.yaml build spark-job
# 5. Trigger DP1 (DP2, DP3 tự chạy theo); mỗi task validate_* sẽ gửi metadata
docker exec edai-synthetic-airflow-1 airflow dags trigger edai_dp1_ingest_bronze
```

Mở http://localhost:9002 và đăng nhập `datahub` / `datahub` (tài khoản mặc định của DataHub quickstart, chỉ dùng cho lab).
Log task validate có dòng `"datahub": {"gms": ..., "emitted_aspects": N}`.

Cổng host của GMS là **8088**, không phải 8080, vì 8080 hay bị Apache/XAMPP hoặc Tomcat chiếm. Đổi cổng bằng
biến `DATAHUB_GMS_HOST_PORT`. Trong mạng Docker, Airflow và các task vẫn gọi `http://datahub-gms:8080`.

Gửi thủ công cho một zone đã công bố, không cần chạy lại pipeline:

```powershell
docker run --rm --network edai-synthetic_default -e AWS_ACCESS_KEY_ID=labadmin -e AWS_SECRET_ACCESS_KEY=local_demo_change_this_2026 -e S3_ENDPOINT_URL=http://minio:9000 -e DATAHUB_GMS_URL=http://datahub-gms:8080 --entrypoint python3 edai-spark-lab:3.5.6 -m spark_jobs.validate_zone --zone gold --version gold_v4
```

Dừng DataHub (giữ dữ liệu): `docker compose -f compose.datahub.yaml stop`.

## Bằng chứng cần chụp

1. Trang **Datasets**: lọc platform S3, thấy đủ 28 bảng, có tag theo zone.
2. **Lineage** của `gold/feat_customer_orders_90d` (tab Lineage, mở rộng upstream): đi ngược qua Gold → Silver → Bronze →
   `source-department`, có các DataJob `ingest_*` xen giữa.
3. Trang **Pipelines**: 3 DAG; mở `edai_dp2_bronze_to_gold` để thấy 4 task với input/output.
4. Tab **Quality** của `gold/fact_order_items`: danh sách assertions `validate:` và `job:` đều xanh, kèm lịch sử chạy.
5. Tab **Schema** và **Stats** của `silver/stg_customer_history` (cột SCD2 `valid_from_ts`, `valid_to_ts`, `is_current`).
6. Một assertion **FAILURE**: chạy validate với version không tồn tại, ví dụ `--zone gold --version gold_missing`. Validate
   báo lỗi đọc marker và không gửi gì (không có report). Muốn có FAILURE thật, sửa tay một file Silver đã công bố rồi validate
   lại: check `file đã công bố không bị thay đổi` chuyển sang đỏ trên DataHub.

## Lỗi thường gặp

| Lỗi | Cách xử lý |
|---|---|
| `bind: ... 8080` hoặc GMS không lên | Cổng host bị chiếm: đặt `DATAHUB_GMS_HOST_PORT` khác 8088 nếu cũng bận |
| Task validate thoát mã 2, log có `"datahub": {"error": ...}` | GMS chưa chạy, hoặc Airflow chưa cùng mạng: `docker compose -f compose.datahub.yaml ps`, kiểm tra `edai_datahub_gms` |
| `network edai-synthetic_default not found` khi bật DataHub | Bật stack chính trước (bước 1) |
| `failed to fetch anonymous token: EOF` khi tải image | Mạng tới Docker Hub chập chờn: chạy lại lệnh `up` |
| Thiếu RAM, container DataHub restart liên tục | Tăng RAM cho Docker Desktop hoặc dừng Spark history/warehouse/Flink |
| Bảng không có trên DataHub | Zone đó chưa được validate kể từ khi bật DataHub: trigger lại DAG hoặc gửi thủ công như trên |

## Phạm vi kiểm thử

- Đã chạy thật ngày 06/12/2026 với DataHub v1.9.1 và SDK `acryl-datahub 1.9.0.3`: chuỗi DP1 → DP2 → DP3 trên Airflow
  với `smoke_v1`/`smoke_v3`/`gold_v4`/`feat_v3`. Bốn task validate lần lượt gửi 155, 335, 323 và 47 aspect.
- GraphQL xác nhận 28 dataset, 3 DataFlow, 8 DataJob và 228 assertion; mọi assertion của lần chạy là SUCCESS và mang
  runId của Airflow; lineage của `gold/fact_order_items` gồm `stg_order_items`, `stg_products`, `fact_orders` và job `ingest_gold`.
- `tests/test_datahub_emit.py` (9 test, không cần GMS) kiểm tra ánh xạ check → bảng, độ phủ của lineage và hành vi
  của `validate_zone`: không gửi khi tắt, vẫn gửi khi validate thất bại, task thất bại khi DataHub lỗi.
- Chưa làm: ingest metadata PostgreSQL warehouse vào DataHub, lineage cấp cột, và lịch sử chạy task (cần plugin Airflow).
