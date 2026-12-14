# EDAI K11 — Nền tảng dữ liệu cho một cửa hàng thương mại điện tử

Đồ án Data Engineering theo rubric `edai-1` ([rubric gốc](docs/rubric_raw.txt)). Mọi bản ghi do Python tự sinh (không tải Kaggle,
không cào web), rồi đi qua pipeline batch và streaming để thành Bronze → Silver → Gold, feature table, kho dữ liệu PostgreSQL
và catalog DataHub.

- **Bắt đầu tại [Plan_project.md](Plan_project.md)**, rồi làm theo mục [Chạy lần đầu](#chạy-lần-đầu-trên-windows-bằng-docker).
- **Trạng thái từng hạng mục rubric và việc còn lại:** [docs/PLAN.md](docs/PLAN.md).

## Mục lục

1. [Business domain](#business-domain)
2. [Sơ đồ triển khai hệ thống](#sơ-đồ-triển-khai-hệ-thống)
3. [Tóm tắt kết quả](#tóm-tắt-kết-quả)
4. [Những gì generator thực hiện](#những-gì-generator-thực-hiện)
5. [Cấu trúc repo](#cấu-trúc-repo)
6. [Chạy lần đầu trên Windows bằng Docker](#chạy-lần-đầu-trên-windows-bằng-docker)
7. [Sinh đủ 100GB và tiếp tục khi bị dừng](#sinh-đủ-100gb-và-tiếp-tục-khi-bị-dừng)
8. [Đọc code theo thứ tự](#đọc-code-theo-thứ-tự)
9. [Kiểm thử và phạm vi xác minh](#kiểm-thử-và-phạm-vi-xác-minh)
10. [Tài liệu chi tiết](#tài-liệu-chi-tiết)

## Business domain

Mô phỏng một cửa hàng thương mại điện tử bán điện tử, thời trang và đồ gia dụng.
Khách hàng đặt đơn gồm nhiều sản phẩm; thanh toán có thể thất bại rồi thử lại.
Website/app phát sự kiện xem hàng, thêm giỏ hàng và đặt đơn. Cổng thanh toán phát
callback có thể bị gửi lại. Tên, thương hiệu và mô tả đều là dữ liệu giả lập.

Nguồn gồm 6 bảng (`customers`, `products`, `orders`, `order_items`, `payments`, `customer_changes`) và 2 luồng sự kiện
(clickstream, payment callback). Gold là star schema: `dim_customer` (SCD2), `dim_product`, `dim_date`, `fact_orders`,
`fact_order_items`, các bảng `agg_` và feature table `feat_customer_orders_90d`. Chi tiết: [domain](docs/domain.md),
[thiết kế schema](docs/schema_design.md).

## Sơ đồ triển khai hệ thống

Mỗi khối là một deployable unit (một service hoặc stack trong file Compose). Mũi tên đi theo chiều dữ liệu, nhãn trên mũi tên là dữ liệu
được chuyển; mũi tên từ Airflow chỉ là lệnh chạy task, không mang dữ liệu.

```mermaid
flowchart LR
    GEN["generator<br/>(container Python)"]
    KAFKA["Kafka<br/>edai.clickstream<br/>edai.payment_callbacks"]
    AF["Airflow :8085<br/>DAG DP1, DP2, DP3, DP4"]
    DP1["dp1 job<br/>(image generator)"]
    SPK["spark-job<br/>(Spark 3.5, local mode)"]
    SRC[("MinIO<br/>source-department")]
    BRZ[("MinIO<br/>bronze")]
    SLV[("MinIO<br/>silver")]
    GLD[("MinIO gold<br/>Parquet + Iceberg")]
    PG[("PostgreSQL<br/>warehouse :5433")]
    DBT["dbt<br/>(docs :8089)"]
    DH["DataHub :9002<br/>(GMS + frontend)"]
    FLINK["Flink :8082<br/>JobManager + TaskManager"]
    FOUT[("output/flink_out")]
    HIS["Spark History :18081"]

    GEN -->|"B1. Parquet nguồn + _READY.json"| SRC
    AF -->|"B2. chạy DP1"| DP1
    SRC -->|"B3. file nguồn"| DP1
    DP1 -->|"B4. bản sao đã kiểm SHA256"| BRZ
    AF -->|"B5. chạy DP2, DP3"| SPK
    BRZ -->|"B6. Bronze"| SPK
    SPK -->|"B7. Silver stg_*"| SLV
    SLV -->|"B8. Silver"| SPK
    SPK -->|"B9. Gold dim_ fact_ agg_"| GLD
    GLD -->|"B10. Gold"| SPK
    SPK -->|"B11. feat_, bảng Iceberg"| GLD
    SPK -->|"B12. schema, lineage, assertions"| DH
    SPK -->|"B13. Gold dạng CSV, nạp bằng COPY"| PG
    DBT -->|"B14. SQL tạo int_, mart_"| PG

    GEN -->|"S1. clickstream, callback JSON"| KAFKA
    KAFKA -->|"S2. sự kiện"| FLINK
    FLINK -->|"S3. CSV theo cửa sổ"| FOUT
    AF -->|"S4. chạy DP4"| SPK
    KAFKA -->|"S5. sự kiện"| SPK
    SPK -->|"S6. Silver stream đã khử trùng"| SLV

    SPK -.->|"event log"| HIS

    linkStyle 0,1,2,3,4,5,6,7,8,9,10,11,12,13 stroke:#1f6feb,stroke-width:2px
    linkStyle 14,15,16,17,18,19 stroke:#e8590c,stroke-width:2px
```

- **Luồng batch (xanh, B1–B14):** generator ghi nguồn lên MinIO; Airflow chạy DP1 (nguồn → Bronze), DP2 (Bronze → Silver → Gold) và
  DP3 (feature table). Task validate của mỗi zone gửi metadata lên DataHub. Gold được xuất sang PostgreSQL, dbt dựng mart trên đó.
- **Luồng streaming (cam, S1–S6):** generator phát sự kiện vào Kafka; Flink SQL đếm theo cửa sổ, DP4 (Spark Structured Streaming)
  khử trùng rồi ghi Silver.
- **Nét đứt:** chỉ dành cho developer (event log để xem Spark UI sau khi job kết thúc).

Airflow không chạy Spark trong chính nó: mỗi task là một `DockerOperator` khởi động container `spark-job` hoặc image generator qua
Docker socket, và Spark chạy local mode trong container đó. Iceberg là định dạng bảng, không phải service: bảng Iceberg nằm trong
bucket `gold` (`gold/_iceberg`). Bốn khối MinIO là bốn bucket của cùng một service MinIO/Silo (S3 API :9010, console :9011).
Các khối thuộc các file Compose: `compose.yaml` (generator, MinIO, Kafka), `compose.spark.yaml`,
`compose.airflow.yaml`, `compose.flink.yaml`, `compose.warehouse.yaml` (PostgreSQL, dbt) và `compose.datahub.yaml`.

## Tóm tắt kết quả

Số đo thật, chạy trên Docker Desktop (Windows); chi tiết, cách chạy lại và ảnh minh chứng nằm trong từng tài liệu.

| Hạng mục | Kết quả | Tài liệu |
|---|---|---|
| Generator 100 GB | 618,3 triệu đơn, 1,58 tỷ dòng `order_items`, 18.589 file Parquet = 100,015 GB; validator DuckDB 41/41 kiểm tra đạt | [data_characteristics.md](docs/data_characteristics.md), [large_data.md](docs/large_data.md) |
| Pipeline DP1 → DP2 → DP3 | 3 DAG Airflow chạy thành công, nối tiếp nhau | [pipeline_04_airflow.md](docs/pipeline_04_airflow.md) |
| Spark tối ưu skew | 200.000 đơn: baseline 6,57 s → broadcast 1,18 s (−82%), cùng checksum ở cả 5 mode | [spark_optimization.md](docs/spark_optimization.md) |
| Spark schema evolution, duplicate | Đọc mặc định mất cột `failure_reason` (22.820 lý do); DP2 bỏ 10.208 dòng trùng, tránh thừa 162 tỷ VND | [spark_offline_problems.md](docs/spark_offline_problems.md) |
| Spark Structured Streaming (DP4) | Bỏ 34/2.302 callback trùng; clickstream trễ tới 599 s không mất event (watermark 1 phút làm mất 434) | [pipeline_05_stream.md](docs/pipeline_05_stream.md) |
| Flink | Baseline và bản tối ưu (late arrival, khử trùng callback, window), đối chiếu từng cửa sổ với Kafka | [pipeline_07_flink.md](docs/pipeline_07_flink.md) |
| Lakehouse | 200 → 1 file Parquet, quét toàn bảng 1,321 → 0,183 s | [data_storage.md](docs/data_storage.md) |
| Warehouse | Index PostgreSQL: Seq Scan → Index Scan / Index Only Scan cho 4 truy vấn | [data_storage.md](docs/data_storage.md) |
| Data governance | DataHub: dataset nguồn → feature, lineage DP1–DP3, assertions từ task validate | [data_governance.md](docs/data_governance.md) |
| Novel ideas | Iceberg (MERGE SCD2, time travel, z-order: 3.480 → 348 file) và dbt (PASS=30) | [novel_ideas.md](docs/novel_ideas.md) |

## Những gì generator thực hiện

| Yêu cầu | Cách thực hiện | Bằng chứng sinh khi chạy |
|---|---|---|
| Offline tối thiểu 100GB | Profile `full_100gb.json`; dừng khi tổng file Parquet thực tế >= 100.000.000.000 byte | `manifest.json`: `physical_source_bytes`, `rubric_100gb_met` |
| Skew | Khoảng 80% đơn giao TP.HCM; 75% danh mục điện tử khi số sản phẩm chia hết cho 4 | Phân bố thực tế trong `evidence/validation.json` |
| Schema evolution | File `payments` v1 không có `failure_reason`; v2 thêm cột string nullable | Schema vật lý trước/sau trong manifest; validator đọc từng file |
| Vấn đề offline khác | Khoảng 2% tổng dòng cuối của `order_items` là bản sao; cùng ID, `created_ts` tăng 1 giây | Số ID unique, tỷ lệ duplicate, chênh lệch tổng tiền trước/sau khử trùng |
| Lưu nguồn để ingest Bronze | Upload vào bucket `source-department`, marker `_READY.json` ghi sau cùng | `evidence/upload_report.json` và các object MinIO |
| Late arrivals | Một phần clickstream mobile đến muộn 300–600 giây | `stream/plan_report.json`; replay thật qua Kafka |
| Vấn đề streaming khác | Khoảng 1,5% callback cuối là bản gửi lại, cùng event/payment ID và payload | Báo cáo kế hoạch và `stream/delivery_report.json` sau khi Kafka ACK |
| Nguồn SCD2 | Ảnh chụp ban đầu, 5% khách đổi segment; một nửa nhóm này đổi lần nữa | `customer_changes` và kiểm tra lịch sử trong validator |
| Characteristics | Đếm dòng, byte, tỷ lệ skew, schema, n_unique/n_rows | Manifest và validator độc lập bằng DuckDB |

`2%` và `1,5%` dùng mẫu số **tổng dòng cuối cùng**, không phải số dòng gốc.
Tỷ lệ thực tế có sai số làm tròn nhỏ do số bản sao phải là số nguyên.
15% late là tỷ lệ trên **clickstream mobile**, không phải trên toàn bộ sự kiện.

## Cấu trúc repo

| Đường dẫn | Vai trò |
|---|---|
| `generate_data.py` | Script bắt đầu, tự chạy sinh dữ liệu + kiểm tra + tạo lịch stream |
| `edai_generator/config.py` | Cấu hình, kiểm tra tham số và fingerprint |
| `edai_generator/model.py` | Quy tắc nghiệp vụ, ID, giá, đơn hàng, thanh toán |
| `edai_generator/schemas.py` | Kiểu dữ liệu Arrow và hai phiên bản payment schema |
| `edai_generator/offline.py` | Ghi Parquet theo lô, checkpoint và báo cáo dung lượng |
| `edai_generator/validate.py` | Đọc file thật, kiểm tra quan hệ và thống kê |
| `edai_generator/streaming.py` | Tạo lịch đến muộn/duplicate; producer và consumer Kafka |
| `edai_generator/storage.py` | Upload MinIO có kiểm chứng và chạy lại được |
| `pipelines/dp1_source_to_bronze.py` | Ingest raw Bronze, kiểm chứng SHA256/dòng/schema, ledger và marker thành công |
| `spark_jobs/` | Các job Spark (liệt kê bên dưới) và thư viện dùng chung: contract, transform Silver/Gold, công bố snapshot |
| `infra/` | Dockerfile của Spark (S3A, Iceberg, dependency khóa phiên bản), Airflow và Flink |
| `tests_spark/` | Kiểm thử Spark/Parquet thật với metadata storage mô phỏng |
| `edai_generator/__main__.py` | Các lệnh CLI |
| `configs/` | Bản nhỏ, lịch sử ML, calibration 100MB và bản tối thiểu 100GB |
| `tests/` | Kiểm thử dữ liệu, resume, target và lỗi transport |
| `docs/` | Tài liệu từng phần (link ở [Tài liệu chi tiết](#tài-liệu-chi-tiết)); ảnh minh chứng trong `docs/images/` |
| `evidence/` | Kết quả chạy thật đã lưu: kiểm thử, benchmark, lakehouse, Iceberg, dbt (xem `evidence/README.md`) |
| `output/` | Dữ liệu bạn sinh, được bind-mount thành `/data` trong container |
| `compose.yaml` | Stack độc lập Generator + MinIO + Kafka |
| `compose.addon.yaml` | Dùng lại MinIO/Kafka của stack `edai-foundation` trước đó |
| `compose.spark.yaml` | Overlay thêm Spark cho stack độc lập `compose.yaml` |
| `Dockerfile`, `Dockerfile.baseline` | Bản multi-stage và bản gốc để đo kích thước |
| `spark_jobs/dp2_bronze_to_silver.py`, `dp3_silver_to_gold.py` | DP2: Bronze → Silver (`stg_*`) → Gold (`dim_`, `fact_`, `agg_`) |
| `spark_jobs/feat_customer_orders.py` | DP3: bảng `feat_customer_orders_90d` có `event_timestamp` + `created` |
| `spark_jobs/dp4_stream_to_silver.py` | Kafka → Silver bằng Spark Structured Streaming (khử trùng, late) |
| `spark_jobs/validate_zone.py`, `datahub_emit.py` | Stage validate cho từng zone trong Airflow; gửi schema, lineage và assertions lên DataHub |
| `spark_jobs/bench_offline.py` | Benchmark baseline và các mức tối ưu skew |
| `spark_jobs/lakehouse_compact.py`, `export_warehouse.py` | Compaction/partition lakehouse; xuất Gold sang PostgreSQL |
| `spark_jobs/lakehouse_iceberg.py` | Novel idea: bảng Iceberg cho Gold (MERGE SCD2, time travel, z-order) |
| `flink_jobs/` | Flink SQL baseline và tối ưu (late, dedup, window) |
| `airflow/dags/` | 3 DAG pipeline (DP1, DP2, DP3) và DAG stream DP4 |
| `warehouse_sql/` | Nạp, truy vấn và index PostgreSQL |
| `dbt/` | Novel idea: model dbt trên warehouse (`int_`, `mart_`) và test dữ liệu |
| `scripts/` | Sinh tài liệu đặc tính dữ liệu, demo schema evolution, tổng hợp kết quả Flink |
| `compose.airflow.yaml`, `compose.flink.yaml`, `compose.warehouse.yaml`, `compose.datahub.yaml` | Overlay Airflow, Flink, PostgreSQL + dbt, DataHub |

## Chạy lần đầu trên Windows bằng Docker

Giải nén để `D:\edai-synthetic-generator` chứa trực tiếp `compose.yaml`.
Mở thư mục này bằng VS Code và bật Docker Desktop ở chế độ Linux containers.
Các lệnh dưới đây chạy trong **PowerShell**. Không cần cài Python/pip trên Windows.

### 1. Kiểm tra đúng thư mục và build image

```powershell
cd D:\edai-synthetic-generator
docker version
docker compose version
docker compose config --services
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker compose build generator
```

Với `docker compose --profile tools config --services`, danh sách phải có `generator`, `minio`, `kafka-init`, `kafka`.
Nếu báo `no such service: kafka`, kiểm tra đang ở đúng thư mục chứa file Compose
này. Build lần đầu cần Internet để tải image và các dependency đã khóa phiên bản.

### 2. Sinh bộ nhỏ và kiểm tra

```powershell
docker compose run --rm generator offline --config configs/smoke.json --out /data/smoke
docker compose run --rm generator validate --out /data/smoke --checksums
```

Trên Windows, dữ liệu nằm trong `output\smoke\source\offline\` gồm sáu thư mục:
`customers`, `products`, `orders`, `order_items`, `payments`, `customer_changes`. Mỗi thư mục chứa
các file Parquet; không cần mở Parquet bằng Excel.

Kết quả đã kiểm tra của profile mặc định: 2.000 khách hàng, 1.000 sản phẩm,
12.000 đơn, 30.591 dòng chi tiết kể cả duplicate, 13.523 lần thử thanh toán và 2.150 dòng lịch sử khách hàng.
Kết quả validator cần có `"passed": true`. Với bộ nhỏ, `rubric_100gb_met` là
**false**; đây là thông tin đúng vì bộ nhỏ chưa đạt 100GB.

Xem vài bản ghi:

```powershell
docker compose run --rm generator preview /data/smoke/source/offline/orders/part-000000000001.parquet
docker compose run --rm generator preview /data/smoke/source/offline/payments/part-000000000001.parquet
docker compose run --rm generator preview /data/smoke/source/offline/payments/part-000000006001.parquet
```

Lệnh thứ hai in schema payment v1; lệnh thứ ba in v2 có `failure_reason`.

### 3. Lưu vào nguồn MinIO

```powershell
docker compose up -d minio
docker compose run --rm generator upload --out /data/smoke --prefix synthetic/smoke
```

Mở <http://localhost:9011>. Tài khoản nằm trong `.env`;
giá trị demo mặc định là `labadmin` / `local_demo_change_this_2026`.
Trong bucket `source-department` sẽ có:

- `synthetic/smoke/source/offline/...`: dữ liệu nguồn.
- `synthetic/smoke/metadata/...`: cấu hình, inventory và manifest.
- `synthetic/smoke/_READY.json`: tín hiệu nguồn đã upload xong.

Chạy [DP1 nguồn → Bronze](docs/pipeline_01_bronze.md) để ingest vùng này bằng Python/S3.
Spark Silver đã có trong [overlay và hướng dẫn DP2a](docs/pipeline_02_silver.md).
Gold, feature table và Airflow xem [pipeline_03_gold.md](docs/pipeline_03_gold.md) và [pipeline_04_airflow.md](docs/pipeline_04_airflow.md).
Các bản sao trên MinIO **không được cộng thêm** vào dung lượng generator.
Chạy lại lệnh upload sẽ bỏ qua các file đã được xác nhận bằng kích thước và metadata.

### 4. Tạo sự kiện và gửi Kafka

```powershell
docker compose up -d --wait kafka
docker compose run --rm generator plan-stream --out /data/smoke --orders 2000
docker compose run --rm generator produce --out /data/smoke --speed 60 --fresh-topics
docker compose run --rm generator consume --out /data/smoke --limit 100 --timeout 30
```

- `plan-stream` tạo dữ liệu và lịch đến bằng Python. Chưa gửi Kafka ở bước này.
- `produce` tạo hai topic `edai.clickstream`, `edai.payment_callbacks` nếu chưa có,
  rồi gửi và kiểm tra ACK của broker. Topic đã có message thì lệnh dừng (replay lần hai làm mọi event
  thành bản trùng đến muộn); `--fresh-topics` xóa và tạo lại topic, `--append` cố ý ghi thêm.
- `--speed 60` tăng tốc 60 lần: giữ thời gian sự kiện lịch sử để nối với dữ liệu
  offline, vẫn gửi theo thứ tự đến đã bị đảo bởi độ trễ.
- `consume` ghi mẫu nhận được vào `output\smoke\evidence\kafka_sample.jsonl`.
  Đây là mẫu kiểm tra kết nối, không phải đối soát toàn bộ topic.

Để minh họa độ trễ **5–10 phút theo đồng hồ thực**, dùng một topic prefix riêng:

```powershell
docker compose run --rm generator plan-stream --out /data/smoke --orders 200 --topic-prefix edai.wall
docker compose run --rm generator produce --out /data/smoke --clock wall --speed 1
```

Lần này phải đợi các sự kiện muộn thật; thời lượng dự kiến nằm trong
`plan_report.json` → `logical_duration_seconds`. `event_ts` được dịch sang thời
gian hiện tại; `source_event_ts` vẫn giữ thời gian gốc. Xem quy tắc sử dụng hai
trường này trong [docs/data_contracts.md](docs/data_contracts.md).

Đọc thêm lịch sử replay, kiểm tra topic và lỗi kết nối trong
[docs/run_windows.md](docs/run_windows.md).

## Sinh đủ 100GB và tiếp tục khi bị dừng

Chạy calibration trước để biết tốc độ máy và kiểm tra dung lượng:

```powershell
docker compose run --rm generator offline --config configs/calibrate.json --out /data/calibrate
```

Sau khi bộ nhỏ đã chạy đúng, sinh bộ chính:

```powershell
docker compose run --rm generator offline --config configs/full_100gb.json --out /data/full
```

Profile này ghi Parquet không nén (`NONE`) và dừng khi **cả hai** điều kiện đúng:
có tối thiểu 2 triệu đơn và tổng file nguồn đạt tối thiểu 100GB thực tế.
2 triệu là mức tối thiểu, không phải số đơn đủ tạo 100GB. Generator sẽ tiếp tục
sinh các đơn mới, ID mới, cho đến khi đạt dung lượng. Không thêm chuỗi vô nghĩa
để tăng kích thước, không nhân bản toàn bộ bộ dữ liệu để đủ chỉ tiêu.

Nếu bị dừng, chạy lại cùng lệnh với `--resume`:

```powershell
docker compose run --rm generator offline --config configs/full_100gb.json --out /data/full --resume
```

Hoàn tất rồi kiểm tra và upload:

```powershell
docker compose run --rm generator validate --out /data/full --memory-limit 2GB
docker compose run --rm generator upload --out /data/full --prefix synthetic/full
```

Điều kiện nộp phần volume là `manifest.json` và kết quả kiểm tra thực tế có
`physical_source_bytes >= 100000000000`, không phải chỉ chụp cấu hình
`target_gb: 100`. [docs/large_data.md](docs/large_data.md) giải thích disk, RAM,
checkpoint và giới hạn của bộ mô phỏng.

## Đọc code theo thứ tự

1. `configs/smoke.json`: bạn muốn sinh bao nhiêu và chèn lỗi với tỷ lệ nào.
2. `model.py`: đọc `customer()`, `customer_changes()`, `product()`, sau đó `make_order()`.
3. `schemas.py`: so sánh kiểu dữ liệu với các dictionary Python vừa tạo.
4. `offline.py`: theo dõi vòng lặp mỗi lô, chèn duplicate, ghi file, commit checkpoint.
5. `validate.py`: xem cách kiểm tra bằng dữ liệu đọc lại từ Parquet.
6. `streaming.py`: phân biệt event time, thời điểm đến mô phỏng và đồng hồ phát Kafka.
7. `storage.py`: theo dõi việc upload nguồn và ghi `_READY.json` sau cùng.

## Kiểm thử và phạm vi xác minh

```powershell
docker compose run --rm --no-deps -u 0 --entrypoint sh -v "${PWD}:/src:ro" generator -c "pip install -q pytest; cp -r /src/edai_generator /src/pipelines /src/spark_jobs /src/tests /src/configs /tmp/ && cd /tmp && python -m pytest -q tests"
```

Lệnh chép code hiện tại vào container vì một số test (`test_validate_zone`, `test_datahub_emit`) cần `spark_jobs`,
thư mục không có trong image generator.

Xem [docs/validation_status.md](docs/validation_status.md) để biết những gì đã chạy
thật trong môi trường bàn giao. Chạy unit test thành công không tự chứng minh
Kafka/MinIO đang hoạt động hoặc dữ liệu đã đạt 100GB.

## Tài liệu chi tiết

- [Plan / Roadmap toàn dự án](docs/PLAN.md)
- [Rubric gốc (trích từ workbook)](docs/rubric_raw.txt)
- [Domain, bảng và grain](docs/domain.md)
- [Data contracts, lỗi và thời gian streaming](docs/data_contracts.md)
- [Đối chiếu rubric và bằng chứng nộp bài](docs/rubric_mapping.md)
- [Windows, môi trường Python và tái sử dụng nền móng](docs/run_windows.md)
- [Sửa lỗi 401 khi tải image MinIO (chuyển sang Silo)](docs/minio_image_fix.md)
- [Chạy bộ lớn và tiếp tục khi gián đoạn](docs/large_data.md)
- [Lịch sử khách hàng (SCD2) và profile dữ liệu ML](docs/customer_history_and_ml.md)
- [Docker multi-stage và cách đo kích thước](docs/docker_optimization.md)
- [Phạm vi kiểm thử](docs/validation_status.md)
- [Đặc tính dữ liệu sau khi sinh (skew, cardinality, duplicate, schema)](docs/data_characteristics.md)
- [Thiết kế schema, ERD và quy ước đặt tên](docs/schema_design.md)
- [DP1: nguồn → Bronze](docs/pipeline_01_bronze.md)
- [DP2: Bronze → Silver bằng Spark](docs/pipeline_02_silver.md)
- [DP2/DP3: Silver → Gold](docs/pipeline_03_gold.md)
- [Spark: schema evolution, khử trùng và các vấn đề offline](docs/spark_offline_problems.md)
- [Spark: baseline → tối ưu skew (Spark UI)](docs/spark_optimization.md)
- [Orchestration: 3 pipeline trên Airflow](docs/pipeline_04_airflow.md)
- [Streaming: Spark Structured Streaming](docs/pipeline_05_stream.md)
- [Feature table `feat_`](docs/pipeline_06_features.md)
- [Flink: late arrival, khử trùng, window](docs/pipeline_07_flink.md)
- [Data governance: DataHub lineage và assertions](docs/data_governance.md)
- [Tối ưu lưu trữ: lakehouse và warehouse](docs/data_storage.md)
- [Novel ideas: Apache Iceberg và dbt](docs/novel_ideas.md)
- [Tài liệu kỹ thuật tham khảo](docs/sources.md)

## Lưu ý phiên bản 1.1

Dùng thư mục output mới nếu đã chạy bản 1.0. Fingerprint có phiên bản code; resume giữa hai phiên bản sẽ bị từ chối để tránh trộn dữ liệu. Các profile 100GB và ML phục vụ hai mục đích khác nhau: benchmark khối lượng và luyện chia tập theo thời gian. Đọc [docs/customer_history_and_ml.md](docs/customer_history_and_ml.md).
