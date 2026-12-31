# Tối ưu lưu trữ: Lakehouse và Data Warehouse

Hai thử nghiệm đo trước/sau trên cùng dữ liệu Gold.

## A. Lakehouse: compaction và partition

Job `spark_jobs/lakehouse_compact.py` dựng ba bố cục của `fact_orders` (Parquet trên MinIO):

| Bố cục | Mô tả | Mô phỏng vấn đề |
|---|---|---|
| `small_files` | 200 file Parquet nhỏ | Ghi micro-batch/streaming sinh nhiều file nhỏ |
| `compacted` | Gom thành vài file ~128 MB | Compaction |
| `partitioned` | Gom file và `partitionBy(order_month)` | Partition pruning theo tháng |

Với mỗi bố cục job in số file, kích thước trung bình, thời gian truy vấn quét toàn bảng và truy vấn lọc theo một tháng (tháng có nhiều đơn nhất, đặt bằng `--month`).
Job kiểm tra kết quả của ba bố cục **giống hệt nhau** (số dòng, tổng tiền); nếu khác thì thoát lỗi. Z-order không có trong Parquet thuần (cần Delta/Iceberg), nên không dùng.
Bản dùng bảng Iceberg (compaction + z-order, MERGE INTO, time travel) và dbt trên warehouse: [novel_ideas.md](novel_ideas.md).

```powershell
$c = "docker compose -f compose.yaml -f compose.spark.yaml"
docker compose up -d minio
Invoke-Expression "$c run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark-job --master local[2] --driver-memory 2g /opt/app/spark_jobs/lakehouse_compact.py --gold-version ml_gold_v1 --runs 3 --out /data/lakehouse/ml_gold_v1"
Get-Content .\output\lakehouse\ml_gold_v1\lakehouse_report.json
```

Kết quả chạy ngày 09/12/2026 trên `ml_gold_v1` (200.000 đơn, `local[2]`, `--runs 3` lấy lần nhanh nhất, lọc tháng `2025-01`):

| Bố cục | Số file | Tổng dung lượng | TB/file | Quét toàn bảng (s) | Lọc 1 tháng (s) |
|---|---:|---:|---:|---:|---:|
| small_files | 200 | 17,5 MB | 87 KB | 1,321 | 1,718 |
| compacted | 1 | 14,2 MB | 14,2 MB | **0,183** | 0,264 |
| partitioned | 12 | 10,9 MB | 0,91 MB | 0,302 | **0,235** |

Cả ba bố cục cho cùng 200.000 dòng, tổng 8.008.621.030.000; tháng 2025-01 có 17.856 dòng, tổng 714.938.249.000 (`results_identical_across_layouts: true`).
Báo cáo đầy đủ: `output\lakehouse\ml_gold_v1\lakehouse_report.json`.

- **Compaction** là thay đổi có tác dụng lớn nhất: 200 → 1 file, quét toàn bảng nhanh hơn 7,2 lần (1,321 → 0,183 s) và lọc tháng nhanh hơn 6,5 lần.
  Ở quy mô này chi phí chủ yếu nằm ở việc mở 200 file và lập lịch 200 task, không phải ở đọc dữ liệu. File ít hơn cũng nén tốt hơn (17,5 → 14,2 MB).
- **Partition theo tháng** chỉ giúp truy vấn có lọc theo `order_month`: 0,264 → 0,235 s (−11%) so với compacted, vì Spark chỉ đọc 1 trong 12 thư mục.
  Đổi lại, quét toàn bảng chậm hơn compacted (0,302 so với 0,183 s) vì phải mở 12 file. Dung lượng nhỏ nhất (10,9 MB) vì cột partition không còn lưu
  trong file và dữ liệu cùng tháng nằm cạnh nhau nên nén tốt hơn.
- Với 14 MB dữ liệu, chênh lệch giữa compacted và partitioned rất nhỏ; partition pruning sẽ có ý nghĩa hơn ở bộ 100 GB, nơi mỗi tháng là nhiều GB.

## B. Data warehouse: indexing trên PostgreSQL

Gold được xuất CSV rồi nạp vào PostgreSQL (`compose.warehouse.yaml`). Bốn truy vấn đại diện trong `warehouse_sql/queries.sql` chạy `EXPLAIN (ANALYZE, BUFFERS)`
**trước** và **sau** khi tạo index (`warehouse_sql/indexes.sql`).

```powershell
$c = "docker compose -f compose.yaml -f compose.spark.yaml"
Invoke-Expression "$c run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark-job --master local[2] --driver-memory 2g /opt/app/spark_jobs/export_warehouse.py --gold-version ml_gold_v1 --out /data/warehouse_csv"
docker compose -f compose.yaml -f compose.warehouse.yaml up -d --wait warehouse
$w = "docker compose -f compose.yaml -f compose.warehouse.yaml exec -T warehouse psql -U edai -d edai_dw"
Invoke-Expression "$w -f /csv/schema.sql"
Invoke-Expression "$w -f /sql/load.sql"
Invoke-Expression "$w -c 'SELECT COUNT(*) FROM fact_orders'"
# Trước khi tạo index:
Invoke-Expression "$w -f /sql/queries.sql" | Tee-Object .\output\warehouse_before.txt
# Tạo index rồi đo lại:
Invoke-Expression "$w -f /sql/indexes.sql"
Invoke-Expression "$w -f /sql/queries.sql" | Tee-Object .\output\warehouse_after.txt
```

Trong mỗi file kết quả, lấy dòng `Execution Time` và dạng node đầu của plan (`Seq Scan` hay `Index Scan`/`Index Only Scan`/`Bitmap Heap Scan`).

Kết quả chạy ngày 05/12/2026 với Gold `gold_v3` của bộ `smoke` trên PostgreSQL 16 (dim_customer 2.150, dim_product 1.000, dim_date 31,
fact_orders 12.000, fact_order_items 29.980 dòng):

| Truy vấn | Index dùng | Trước: plan / ms | Sau: plan / ms |
|---|---|---|---|
| Q1 tra cứu `order_id` | `ix_fact_orders_order_id` | Seq Scan / 6,0 | Index Scan / 2,6 |
| Q2 doanh thu theo thành phố | `ix_fact_orders_status_ts` (covering) | Seq Scan / 1,9 | Index Only Scan / 0,19 |
| Q3 đơn của một khách | `ix_dim_customer_customer_id`, `ix_fact_orders_customer_sk` | Seq Scan / 3,8 | Index Scan + Bitmap Index Scan / 0,32 |
| Q4 dòng hàng của sản phẩm | `ix_fact_items_product_id` (covering) | Seq Scan / 16,7 | Index Only Scan / 4,2 |

Bộ smoke nhỏ nên số tuyệt đối chỉ chứng minh planner chuyển sang dùng index; mức tăng tốc trên bộ lớn sẽ khác. Q2 lấy khoảng thời gian
bằng 2% độ dài dữ liệu (trước đây cố định "ngày 30–37" nên rỗng với bộ smoke chỉ dài 3 giờ 20 phút).
Index có lợi rõ nhất ở truy vấn chọn lọc cao (Q1, Q3) và ở index covering (Q2, Q4) vì không phải đọc bảng; truy vấn quét phần lớn bảng
không hưởng lợi, và mỗi index tốn thêm dung lượng và thời gian ghi (đo bằng `SELECT pg_size_pretty(pg_total_relation_size('fact_orders'))`
trước và sau).

## Phạm vi kiểm thử

- `lakehouse_compact.py`: chạy thật trên `ml_gold_v1` ngày 09/12/2026 (mục A).
- Warehouse: chạy thật trên bộ `smoke` ngày 05/12/2026 (mục B); `export_warehouse.py`, `schema.sql`, `load.sql` nạp đủ 5 bảng.
- Ngày 31/12/2026, Spark xuất đủ 5 bảng của `ml_gold_v1` từ bộ `ml_history`. PostgreSQL nạp đúng
  21.500 khách hàng (gồm các phiên bản SCD2), 10.000 sản phẩm, 378 ngày, 200.000 đơn và 500.210 dòng hàng.
  Giới hạn 500.000 bản ghi mỗi tệp trước đây khiến Spark tạo hai tệp cho bảng dòng hàng dù dùng `coalesce(1)`.
  Bước ghi CSV nay bỏ giới hạn đó và dùng dấu nháy kép để escape theo định dạng COPY của PostgreSQL.

### Đo index trên ml_history

PostgreSQL 16.16 chạy trong container riêng, không mở cổng. Sau khi đối chiếu số dòng và chạy
`VACUUM ANALYZE`, mỗi giai đoạn chạy khởi động một lần rồi lấy trung vị 5 lượt `EXPLAIN ANALYZE`.

| Truy vấn | Trước index (ms) | Sau index (ms) |
|---|---:|---:|
| Q1 tra đơn hàng | 18,235 | 0,374 |
| Q2 doanh thu theo thành phố | 7,840 | 0,592 |
| Q3 đơn của một khách | 15,249 | 0,100 |
| Q4 dòng hàng của sản phẩm | 53,721 | 1,448 |

Các index chiếm thêm 37.388.288 byte. [Số đo từng lượt và kế hoạch thực thi](../evidence/warehouse_ml_gold_v1.json)
phản ánh tải đọc với cache đã ấm trên máy lab. Chưa đo tải ghi đồng thời hay hiệu năng trên bộ 100 GB.

Để lặp lại từ thư mục gốc bằng PowerShell, bật MinIO có sẵn snapshot `ml_gold_v1`, dùng thư mục xuất mới và chạy

```powershell
docker compose -f compose.yaml -f compose.spark.yaml --profile spark run --rm --no-deps -v "${PWD}/spark_jobs:/opt/app/spark_jobs:ro" --entrypoint /opt/spark/bin/spark-submit spark-job --master 'local[2]' --driver-memory 2g /opt/app/spark_jobs/export_warehouse.py --gold-version ml_gold_v1 --out /data/warehouse_ml_test
python -X utf8 scripts/benchmark_warehouse.py output/warehouse_ml_test output/warehouse_ml_test/result.json
```
