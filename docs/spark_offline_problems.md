# Spark xử lý các vấn đề dữ liệu offline (schema evolution, trùng lặp, SCD2)

Phần xử lý skew và so sánh baseline → tối ưu nằm ở [spark_optimization.md](spark_optimization.md). Tài liệu này giải thích hai vấn đề còn lại
mà `spark_jobs/dp2_bronze_to_silver.py` và `silver_transforms.py` xử lý, và cách tích hợp vào Airflow.

## 1. Schema evolution của `payments`

**Vấn đề.** Nguồn đổi schema giữa chừng: đơn có `order_id` ≤ `last_v1_order_id` ghi Parquet v1 (không có `failure_reason`), từ `first_v2_order_id` trở đi ghi v2 (có cột này).
Một thư mục `payments` chứa cả hai loại file.

**Baseline (cách làm ngây thơ).** `spark.read.parquet(thư_mục)` lấy schema từ một file; nếu file đó là v1, **cột `failure_reason` biến mất mà không có cảnh báo**,
nên mọi lý do thanh toán thất bại ở file v2 bị mất. Tái hiện bằng:

```powershell
$c = "docker compose -f compose.yaml -f compose.spark.yaml"
Invoke-Expression "$c run --rm --no-deps -v ${PWD}/scripts:/opt/app/scripts:ro --entrypoint /opt/spark/bin/spark-submit spark-job /opt/app/scripts/demo_schema_evolution.py --payments-dir /data/<run>/source/offline/payments"
```

(`<run>` là thư mục generator đã sinh, ví dụ `ml_history`.) Mỗi cách đọc chạy một truy vấn (đếm dòng, đếm payment `failed`,
đếm `failure_reason` khác NULL) có nhãn riêng, nên xem lại được plan trên Spark History Server (http://localhost:18081).

Kết quả trên `ml_history` (225.533 payment, 20 file Parquet, chạy 14/12/2026,
[evidence/spark_schema_evolution_ml_history.txt](../evidence/spark_schema_evolution_ml_history.txt)):

| Cách đọc | Có cột `failure_reason` | Payment `failed` | `failure_reason` khác NULL | Thời gian | Nhận xét |
|---|---|---:|---:|---:|---|
| `default` | **không** | 45.561 | — | 6,89 s* | Mất cột: lỗi im lặng, 22.820 lý do thất bại biến mất |
| `mergeSchema` | có | 45.561 | 22.820 | 2,35 s | Đúng, nhưng thêm một job đọc footer mọi file; kiểu cột xung đột sẽ làm job lỗi muộn |
| `explicit` (cách DP2 dùng) | có | 45.561 | 22.820 | 1,78 s | Schema cố định `schema_for("payments")`; file v1 đọc ra NULL |

\* Lần đọc đầu gồm cả thời gian khởi động JVM/Spark. 22.741 payment `failed` còn lại nằm trong file v1 nên NULL là đúng.

**Dùng Spark UI để thấy vấn đề.** Tab SQL / DataFrame có một truy vấn cho mỗi cách đọc:

![Tab SQL của app EDAI-demo-schema-evolution: ba truy vấn default, mergeSchema, explicit](images/spark_offline/01_schema_sql_list.png)

Mở truy vấn, bấm **Details** để xem physical plan. Ở `default`, node `Scan parquet` chỉ đọc `ReadSchema: struct<status:string>`:
Spark không hề biết có cột `failure_reason`, nên không có lỗi nào được báo.

![Plan của cách đọc default: ReadSchema không có failure_reason](images/spark_offline/02_schema_default_scan.png)

Với schema cố định của DP2, cùng thư mục đó được đọc với `ReadSchema: struct<status:string,failure_reason:string>`:

![Plan của cách đọc explicit: ReadSchema có failure_reason](images/spark_offline/03_schema_explicit_scan.png)

**Cách DP2 xử lý.** `read_bronze` đọc với schema cố định đã khai báo trong `silver_contracts.py` (`failure_reason:string?`, dấu `?` = nullable),
file v1 cho giá trị NULL. Sau đó quy tắc `reason_only_for_failed` kiểm tra lý do chỉ xuất hiện ở thanh toán `failed`, nên NULL ở v1 hợp lệ nhưng
lý do ở thanh toán thành công thì bị chặn. Báo cáo Silver ghi nhận các phiên bản schema quan sát được.

## 2. Duplicate offline ở `order_items` (khoảng 2%)

**Vấn đề.** Nguồn gửi lại một số dòng `order_items` với `created_ts` lệch +1 giây, nên cùng `order_item_id` xuất hiện nhiều lần. Nếu cộng thẳng, doanh thu phình
(ở `ml_history`: thô 8.170.786.576.000 VND so với 8.008.621.030.000 VND sau khử trùng, thừa 162.165.546.000 VND, 10.208 dòng dư).

**Baseline.** Không khử trùng: `sum(line_amount)` tính cả bản sao.

**Cách DP2 xử lý.** `deduplicate_items` dùng `row_number()` theo `(_dataset_version, order_item_id)`, sắp `created_ts` giảm dần rồi tên file giảm dần
(tie-break ổn định), giữ dòng đầu. Sau đó `monetary_sum` đối soát: tổng tiền thô trừ tổng sau khử trùng phải bằng tiền của các bản sao bị loại,
ghi trong `silver_report.json` mục `amount_reconciliation_vnd`. Quality gate chặn công bố snapshot nếu còn trùng hoặc số liệu không khớp,
và đưa dòng lỗi vào thư mục quarantine để điều tra.

**Tái hiện baseline và cách DP2 xử lý.** `scripts/demo_duplicates.py` gọi đúng `read_bronze`, `deduplicate_items` và `monetary_sum` của DP2:

```powershell
Invoke-Expression "$c run --rm --no-deps -v ${PWD}/scripts:/opt/app/scripts:ro --entrypoint /opt/spark/bin/spark-submit spark-job /opt/app/scripts/demo_duplicates.py --items-dir /data/<run>/source/offline/order_items"
```

Kết quả trên `ml_history` (chạy 14/12/2026, [evidence/spark_duplicates_ml_history.json](../evidence/spark_duplicates_ml_history.json)):

| | Số dòng | `sum(line_amount)` (VND) |
|---|---:|---:|
| Baseline (không khử trùng) | 510.418 | 8.170.786.576.000 |
| DP2 `deduplicate_items` | 500.210 | 8.008.621.030.000 |
| Chênh lệch | 10.208 dòng trùng (2,00%) | 162.165.546.000 tính thừa |

Số dòng sau khử trùng bằng đúng số `order_item_id` phân biệt (`dp2_rows_equal_distinct_ids: true`).

**Dùng Spark UI để thấy vấn đề.** Tab SQL của app `EDAI-demo-duplicates` tách baseline và DP2 theo nhãn:

![Tab SQL của app EDAI-demo-duplicates: baseline, distinct order_item_id, dp2 deduplicate_items](images/spark_offline/04_dup_sql_list.png)

Baseline: `Scan parquet` ra 510.418 dòng và đi thẳng vào `HashAggregate` cộng tiền, nên mọi bản gửi lại đều bị cộng:

![Plan baseline: Scan 510.418 dòng rồi HashAggregate, không khử trùng](images/spark_offline/05_dup_baseline_plan.png)

DP2: sau `Scan parquet` (510.418 dòng) là `Sort` → `Window` (`row_number()` theo `order_item_id`) → `Filter` (`_rn = 1`) còn 500.210 dòng,
rồi mới `HashAggregate`. `WindowGroupLimit` là tối ưu của Spark 3.5: giữ trước top-1 mỗi nhóm ngay trong partition nên shuffle chỉ còn
500.210 dòng thay vì 510.418.

![Plan DP2: Sort, WindowGroupLimit, Window, Filter còn 500.210 dòng rồi mới cộng tiền](images/spark_offline/06_dup_dp2_plan.png)

## 3. Lịch sử khách hàng SCD2

`build_customer_history` biến `customer_changes` thành các khoảng `[valid_from_ts, valid_to_ts)`; bỏ cập nhật không đổi thuộc tính;
quality gate kiểm tra không chồng/không hở, mỗi khách đúng một bản hiện tại và đơn hàng luôn khớp đúng một phiên bản.

## Tích hợp Airflow

Cả ba xử lý chạy trong task `ingest_silver` của DAG `edai_dp2_bronze_to_gold`; task `validate_silver` kiểm tra marker/report đã công bố
([pipeline_04_airflow.md](pipeline_04_airflow.md)). Số partition lấy từ tham số `--shuffle-partitions` của job, đặt sau khi đo ở
[spark_optimization.md](spark_optimization.md).
