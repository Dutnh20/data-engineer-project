# Novel ideas: Apache Iceberg và dbt

Rubric edai-1 yêu cầu hai ý tưởng dùng công cụ hoặc kỹ thuật chưa học ở EDAI, kèm tài liệu và bằng chứng chạy được.
Cả hai đều dùng lại hạ tầng có sẵn (MinIO, Spark, warehouse PostgreSQL), không thêm service chạy thường trực.

| | Ý tưởng | Giải quyết vấn đề gì của project | Bằng chứng |
|---|---|---|---|
| 1 | **Apache Iceberg** cho Gold trên MinIO | Gold là thư mục Parquet: không có ACID, time travel, compaction hay z-order tích hợp | [`evidence/iceberg_report.json`](../evidence/iceberg_report.json), 10/10 kiểm tra đạt |
| 2 | **dbt** trên warehouse PostgreSQL | Mart và kiểm tra trên warehouse đang là SQL rời, không có test tự động hay tài liệu lineage | [`evidence/dbt_build.txt`](../evidence/dbt_build.txt), PASS=30 |

## Ý tưởng 1: Apache Iceberg cho Gold

### Vấn đề

Gold hiện là các thư mục Parquet theo version (`gold/<version>/_runs/<run_id>/tables/`). Cách này an toàn vì mỗi lần chạy ghi
snapshot mới, nhưng thiếu những thứ một bảng lakehouse cần:

- **Sửa vài dòng phải ghi lại cả snapshot.** SCD2 đổi segment của 50 khách cũng phải dựng lại toàn bộ `dim_customer`.
- **Không có lịch sử commit trong bảng.** Muốn xem dữ liệu cũ phải biết version và run_id.
- **File nhỏ phải tự gom.** [`lakehouse_compact.py`](../spark_jobs/lakehouse_compact.py) dựng ba bản sao để so sánh, và
  không làm được z-order trên Parquet thuần ([data_storage.md](data_storage.md)).

[Apache Iceberg](https://iceberg.apache.org/) là định dạng bảng mở: dữ liệu vẫn là file Parquet trên MinIO, nhưng có thêm lớp
metadata (snapshot, manifest) để có commit nguyên tử, time travel, hidden partitioning và các thủ tục bảo trì.

### Cách làm

- Image Spark thêm jar `iceberg-spark-runtime-3.5_2.12:1.12.0` (`ADD --checksum=sha256:...` trong
  [`infra/spark/Dockerfile`](../infra/spark/Dockerfile), SHA-1 đã đối chiếu với Maven Central).
- Catalog `lake` kiểu `hadoop`, warehouse `s3a://gold/_iceberg`: metadata nằm cạnh dữ liệu trên MinIO, không cần thêm service.
  Catalog này chỉ an toàn với một writer vì S3 không có rename nguyên tử; nhiều job cùng ghi thì cần REST hoặc JDBC catalog.
- Job [`spark_jobs/lakehouse_iceberg.py`](../spark_jobs/lakehouse_iceberg.py) đọc Gold đã công bố (qua `read_published`, có kiểm
  checksum), chép sang hai bảng Iceberg rồi chạy ba phần:
  1. **`lake.gold.fact_orders`**: partition ẩn `days(order_ts)`; ghi thành 10 micro-batch để mô phỏng streaming sinh nhiều file nhỏ;
     đo truy vấn; gom file bằng `CALL lake.system.rewrite_data_files(strategy => 'sort', sort_order => 'zorder(customer_sk, shipping_city)')`;
     đo lại.
  2. **`lake.gold.dim_customer`**: một lệnh `MERGE INTO` áp đợt đổi segment của 50 khách theo kiểu SCD2. Mỗi thay đổi đi vào lệnh
     hai lần: bản có khóa khớp phiên bản hiện tại thì đóng phiên bản đó (`valid_to_ts`, `is_current = false`), bản khóa NULL
     thì chèn phiên bản mới.
  3. **Time travel**: đọc lại hai bảng ở snapshot cũ bằng `VERSION AS OF <snapshot_id>`.
- Job tự kiểm tra 10 điều kiện và thoát mã 1 nếu có điều kiện hỏng (danh sách ở cuối phần này).

```sql
MERGE INTO lake.gold.dim_customer t
USING (SELECT customer_id AS merge_key, * FROM customer_changes
       UNION ALL
       SELECT CAST(NULL AS BIGINT) AS merge_key, * FROM customer_changes) s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED THEN UPDATE SET valid_to_ts = s.valid_from_ts, is_current = false
WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT (...) VALUES (...)
```

### Chạy

```powershell
docker compose -f compose.yaml -f compose.spark.yaml build spark-job
docker compose up -d minio
$c = "docker compose -f compose.yaml -f compose.spark.yaml"
Invoke-Expression "$c run --rm --no-deps --entrypoint /opt/spark/bin/spark-submit spark-job --master local[2] --driver-memory 2g /opt/app/spark_jobs/lakehouse_iceberg.py --gold-version ml_gold_v1 --out /data/lakehouse/iceberg"
```

Mỗi lần chạy xóa và tạo lại hai bảng Iceberg (`DROP TABLE ... PURGE`), không đụng tới Gold Parquet.

### Kết quả (09/12/2026, `ml_gold_v1`: 200.000 đơn trong 348 ngày, 21.500 phiên bản khách)

Bảng `fact_orders`, mỗi truy vấn lấy thời gian tốt nhất của 3 lần, Spark local 2 core:

| | Sau 10 micro-batch | Sau `rewrite_data_files` (z-order) |
|---|---|---|
| Số data file | 3.480 | 348 (1 file mỗi ngày) |
| Kích thước trung bình/file | 9,8 KB | 51 KB |
| Tổng dung lượng | 34,0 MB | 17,8 MB |
| Quét toàn bảng | 9,16 s | 0,89 s |
| Lọc một ngày (2025-01-01) | 0,24 s | 0,10 s |
| Số dòng / tổng tiền | 200.000 / 8.008.621.030.000 | giống hệt |

- Gom file nhanh hơn khoảng 10 lần khi quét toàn bảng, vì Spark mở 348 file thay vì 3.480.
- Dung lượng giảm 48% vì dữ liệu được sắp theo z-order nên nén tốt hơn.
- Lọc theo ngày nhanh hơn quét toàn bảng ngay cả trước khi gom file (0,24 s so với 9,16 s): truy vấn lọc thẳng trên `order_ts`,
  Iceberg tự chỉ đọc partition của ngày đó. Parquet thuần phải tạo thêm cột `order_month` và lọc theo cột đó mới bỏ qua được partition.
- Chỉ đo trên một máy với 200.000 đơn, nên các con số chứng minh xu hướng chứ không phải kết quả benchmark.

Bảng `dim_customer` sau `MERGE INTO`: 21.500 → 21.550 dòng (50 phiên bản mới), một commit duy nhất. Ví dụ khách 1:

| Đọc | segment | valid_from_ts | valid_to_ts | is_current |
|---|---|---|---|---|
| Hiện tại | loyal | 2024-10-12 00:00:00 | 2025-07-29 07:58:30 | false |
| Hiện tại | standard | 2025-07-29 07:58:30 | NULL | true |
| `VERSION AS OF` snapshot trước MERGE | loyal | 2024-10-12 00:00:00 | NULL | true |

Lịch sử commit đọc từ metadata table `<bảng>.snapshots` (bản đầy đủ: [`evidence/iceberg_snapshots.txt`](../evidence/iceberg_snapshots.txt)):

```text
fact_orders: 10 lần append (mỗi lần 20.000 dòng, tổng số file tăng 348 → 3.480), rồi 1 lần replace của
             rewrite_data_files (thay 200.000 dòng bằng 200.000 dòng, còn 348 file)
dim_customer: append 21.500 dòng, rồi overwrite của MERGE (21.550 dòng)
```

| Kiểm tra trong job | Kết quả |
|---|---|
| `fact_orders` Iceberg khớp số dòng và tổng tiền của Gold Parquet | đạt |
| Compaction giữ nguyên số dòng, tổng tiền và kết quả truy vấn theo ngày; số file giảm | đạt (3 kiểm tra) |
| Time travel về snapshot đầu của `fact_orders` chỉ thấy batch đầu (20.000 dòng) | đạt |
| `MERGE` là một commit; thêm đúng một phiên bản mỗi thay đổi | đạt (2 kiểm tra) |
| Mỗi khách đúng một phiên bản `is_current`; phiên bản cũ đóng đúng tại thời điểm đổi | đạt (2 kiểm tra) |
| Time travel về trước `MERGE` thấy lại 21.500 dòng | đạt |

![Bảng Iceberg trên MinIO](images/novel/01_iceberg_minio.png)
*Ảnh 1: Bảng Iceberg nằm ngay trên MinIO, không cần service riêng. Thư mục `gold/_iceberg/gold/fact_orders/metadata/` có 44 file,
trang đầu (sắp theo tên) là các manifest `*-mN.avro` liệt kê data file của từng commit. Đếm bằng S3 API: 11 `vN.metadata.json`
và 11 manifest list `snap-*.avro` ứng với 11 commit (10 append + 1 compaction), 21 manifest, 1 `version-hint.text`;
file Parquet nằm ở `data/order_ts_day=<ngày>/` (348 partition).*

### Giới hạn

- Đây là bản demo chạy cạnh pipeline: DP2 vẫn ghi Gold dạng Parquet, job này chép sang Iceberg. Muốn dùng thật, DP2 nên ghi thẳng
  bảng Iceberg bằng `MERGE INTO`, và phải đổi catalog Hadoop sang REST/JDBC nếu có nhiều writer.
- Chưa thử chế độ merge-on-read và các thủ tục `expire_snapshots`, `remove_orphan_files`.

## Ý tưởng 2: dbt trên warehouse PostgreSQL

### Vấn đề

Warehouse PostgreSQL được nạp từ Gold để chạy truy vấn phân tích ([data_storage.md](data_storage.md)). Các truy vấn và kiểm tra
trên đó là file SQL rời: không có thứ tự phụ thuộc, không có test tự động sau mỗi lần nạp, và không có tài liệu cho biết bảng nào
được dựng từ bảng nào.

[dbt](https://docs.getdbt.com/) quản lý phần "T" trong ELT ngay trong warehouse: mỗi model là một câu `SELECT`, dbt tự suy ra thứ tự
chạy từ `ref()`/`source()`, chạy test sau mỗi model và sinh trang tài liệu có lineage.

### Cách làm

- Project [`dbt/`](../dbt), chạy bằng image chính thức `ghcr.io/dbt-labs/dbt-postgres:1.9.0` (service `dbt` trong
  [`compose.warehouse.yaml`](../compose.warehouse.yaml)). Mật khẩu lấy từ `WAREHOUSE_PASSWORD` trong `.env`.
- **Source** `dw`: 5 bảng star schema trong schema `public`, kèm test `unique`/`not_null` cho khóa chính, `relationships` cho
  4 khóa ngoại và `accepted_values` cho `status`, `segment`.
- **Model** ghi vào schema `analytics`:
  - `int_orders` (view): đơn hàng kèm `customer_id`, segment và thành phố của khách **tại thời điểm đặt** (join `customer_sk` vào
    đúng phiên bản SCD2).
  - `mart_customer_value` (table): mỗi khách một dòng (số đơn, doanh thu đơn hoàn tất, giá trị đơn trung bình) và `value_tier`
    chia khách thành 4 nhóm bằng nhau theo doanh thu.
  - `mart_category_segment_sales` (table): doanh thu theo ngành hàng × segment lúc đặt hàng.
- **Test tự viết** ([`dbt/tests/`](../dbt/tests)): tổng doanh thu của mart khớp tổng `total_amount` của đơn hoàn tất trong
  `fact_orders` (join không làm mất hay nhân đôi đơn); mỗi `customer_id` đúng một phiên bản `is_current` (SCD2).

### Chạy

Cần warehouse đã nạp dữ liệu ([BAT_DAU_O_DAY.md](../BAT_DAU_O_DAY.md), bước 7).

```powershell
$d = "docker compose -f compose.yaml -f compose.warehouse.yaml"
Invoke-Expression "$d run --rm dbt build"           # dựng model + chạy toàn bộ test theo thứ tự phụ thuộc
Invoke-Expression "$d run --rm dbt docs generate"
Invoke-Expression "$d run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080 --no-browser"   # mở http://127.0.0.1:8089
```

### Kết quả (09/12/2026, warehouse nạp Gold `gold_v4`: 12.000 đơn, 2.150 phiên bản khách)

`dbt build`: **PASS=30 WARN=0 ERROR=0**, gồm 3 model và 27 test, chạy trong 3,4 giây ([`evidence/dbt_build.txt`](../evidence/dbt_build.txt)).
dbt chạy test của source trước, rồi mới dựng `int_orders`, test nó, rồi mới dựng hai mart: test của tầng dưới hỏng thì tầng trên bị bỏ qua.

`mart_category_segment_sales`: khách `loyal` chỉ khoảng 1/5 số khách (490 trên 2.150 phiên bản) nhưng mang lại doanh thu lớn hơn khách `standard` ở cả ba ngành
(đúng phân bố lệch mà generator tạo ra):

| category | segment lúc đặt | Số đơn | Doanh thu (VND) |
|---|---|---|---|
| electronics | loyal | 5.494 | 224.339.856.000 |
| electronics | standard | 3.785 | 160.352.611.000 |
| home | loyal | 1.636 | 5.697.320.000 |
| home | standard | 1.181 | 4.177.937.000 |
| fashion | loyal | 1.618 | 2.863.690.000 |
| fashion | standard | 1.140 | 1.987.677.000 |

`mart_customer_value`: 1.938 khách; nhóm `top` (485 khách) mang lại 262,9 tỷ trên tổng 399,4 tỷ doanh thu (66%).

![Lineage dbt](images/novel/02_dbt_lineage.png)
*Ảnh 2: Lineage do dbt tự vẽ từ `source()`/`ref()` (xanh lá: bảng nguồn, xanh dương: model và test tự viết):
`fact_orders`, `dim_customer`, `dim_date` → `int_orders` → hai mart; `mart_category_segment_sales` đọc thêm `fact_order_items`
và `dim_product`. Hai test tự viết cũng nằm trên đồ thị: `assert_customer_revenue_reconciles` đọc mart và `fact_orders`,
`assert_dim_customer_one_current` đọc `dim_customer`.*

![Model trong dbt docs](images/novel/03_dbt_model.png)
*Ảnh 3: Trang `mart_customer_value` trong dbt docs. Model chỉ là một câu `SELECT`; `{{ ref('int_orders') }}` vừa trỏ tới bảng
vừa khai báo phụ thuộc (mục Depends On: `int_orders`), nên dbt tự dựng `int_orders` trước. Cây bên trái là cấu trúc project:
source `dw`, model `intermediate`/`marts` và thư mục `tests`.*

### Giới hạn

- Mới có test, chưa có bước nạp vào warehouse trong Airflow: `dbt build` đang chạy tay sau khi nạp.
- Dữ liệu `gold_v4` chỉ có đơn trong một ngày, nên chưa làm mart theo thời gian (doanh thu theo ngày, recency).
