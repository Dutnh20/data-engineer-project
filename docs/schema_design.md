# Thiết kế schema, quan hệ bảng và quy ước đặt tên

## Các zone và bảng

| Zone | Bucket/đường dẫn | Bảng | Nhiệm vụ |
|---|---|---|---|
| Source | `source-department/synthetic/<profile>/` | `customers`, `products`, `orders`, `order_items`, `payments`, `customer_changes` | Parquet nguồn giả lập một phòng ban khác; chứa duplicate và schema v1/v2 |
| Bronze | `bronze/<version>/source_files/<bảng>/` | Bản sao nguyên trạng của 6 bảng nguồn (logic `raw_<bảng>`) | Lưu bản gốc không đổi, kèm ledger SHA256 và `_SUCCESS.json` |
| Silver | `silver/<version>/_runs/<run_id>/tables/` | `stg_customers`, `stg_products`, `stg_orders`, `stg_order_items`, `stg_payments`, `stg_customer_changes`, `stg_customer_history` | Chuẩn hóa kiểu, khử trùng `order_items`, tạo lịch sử SCD2 |
| Gold | `gold/<version>/_runs/<run_id>/tables/` | `dim_customer`, `dim_product`, `dim_date`, `fact_orders`, `fact_order_items`, `fact_payment_attempts`, `agg_daily_sales`, `agg_customer_ltv` | Star schema cho phân tích |
| Feature | `gold/_features/<version>/runs/<run_id>/` | `feat_customer_orders_90d` | Feature offline cho ML (point-in-time) |

## Dim với SCD Type 2

`dim_customer` giữ **mọi phiên bản** của khách hàng với các cột `valid_from_ts`, `valid_to_ts` (NULL ở bản hiện tại) và `is_current`.
Mỗi `customer_id` có đúng một dòng `is_current = true` và các khoảng `[valid_from_ts, valid_to_ts)` liền nhau, không chồng, không hở
(kiểm tra bằng quality gate ở Silver và `dim_customer_one_current_per_customer` ở Gold). `fact_orders.customer_sk` trỏ tới phiên bản có hiệu lực tại `order_ts`
bằng range join, nên báo cáo lịch sử luôn dùng thuộc tính đúng thời điểm đặt hàng.

![SCD2 trong dim_customer](images/schema/02_scd2_dim_customer.png)
*Ảnh: `dim_customer` trong warehouse (DBeaver), các khách có nhiều hơn 2 phiên bản. Khách 40, 80, 120 đổi segment
`loyal` → `standard` → `loyal`; `valid_to_ts` của phiên bản trước bằng `valid_from_ts` của phiên bản sau (liền nhau, không hở);
chỉ phiên bản cuối có `is_current = true` và `valid_to_ts = NULL`.*

## Bảng feature `feat_`

`feat_customer_orders_90d` có khóa `(customer_id, event_timestamp)` và hai cột thời gian theo quy ước feature store:

| Cột | Ý nghĩa |
|---|---|
| `event_timestamp` | Mốc "as of" của feature; chỉ dùng dữ liệu có `order_ts <= event_timestamp` |
| `created` | Thời điểm pipeline tạo hàng |
| `f_customer_total_orders_90d` và các `f_customer_*` | Feature đếm, chi tiêu, giá trị đơn trung bình, số ngày từ đơn gần nhất |

Chi tiết cột và quality check: [pipeline_06_features.md](pipeline_06_features.md).

## Quan hệ giữa dim và fact (ERD)

```mermaid
erDiagram
    dim_customer ||--o{ fact_orders : "customer_sk"
    dim_date ||--o{ fact_orders : "date_sk"
    fact_orders ||--o{ fact_order_items : "order_sk"
    dim_product ||--o{ fact_order_items : "product_sk"
    fact_orders ||--o{ fact_payment_attempts : "order_sk"
    dim_customer ||--o{ feat_customer_orders_90d : "customer_id"

    dim_customer {
        string customer_sk PK
        long customer_id
        string city
        string segment
        timestamp valid_from_ts
        timestamp valid_to_ts
        boolean is_current
    }
    fact_orders {
        string order_sk PK
        long order_id
        string customer_sk FK
        int date_sk FK
        timestamp order_ts
        string status
        long total_amount
    }
    fact_order_items {
        string order_item_sk PK
        string order_sk FK
        string product_sk FK
        long line_amount
    }
    dim_product {
        string product_sk PK
        long product_id
        string category
    }
    feat_customer_orders_90d {
        long customer_id
        timestamp event_timestamp
        timestamp created
        long f_customer_total_orders_90d
    }
```

Sơ đồ chỉ liệt kê cột chính. Danh sách cột đầy đủ do quality gate FK ở `spark_jobs/gold_contracts.py` kiểm tra: mỗi FK phải khớp một khóa của dim.
Ảnh quan hệ từ công cụ ngoài (ví dụ DBeaver) lấy từ PostgreSQL warehouse sau khi nạp (xem [data_storage.md](data_storage.md)):
[`warehouse_sql/constraints.sql`](../warehouse_sql/constraints.sql) thêm khóa chính và 4 khóa ngoại; PostgreSQL kiểm tra lại toàn bộ dữ liệu khi tạo khóa.
Kết nối DBeaver: PostgreSQL, Host `127.0.0.1` (không dùng `localhost`, vì Windows có thể phân giải sang IPv6 `::1`
trong khi Docker chỉ mở cổng trên IPv4), Port `5433`, Database `edai_dw`, user `edai`, mật khẩu `WAREHOUSE_PASSWORD` trong `.env`.
**DBeaver → bấm phải vào schema `public` → View Diagram**.

![ERD warehouse từ DBeaver](images/schema/01_erd_warehouse.png)
*Ảnh: ERD do DBeaver vẽ từ khóa thật trong PostgreSQL (không vẽ tay). Khóa chính in đậm (`*_sk`). Bốn quan hệ dim–fact:
`fact_orders.customer_sk` → `dim_customer`, `fact_orders.date_sk` → `dim_date`, `fact_order_items.order_sk` → `fact_orders`,
`fact_order_items.product_sk` → `dim_product`. `dim_customer` mang 3 cột SCD2 `valid_from_ts`, `valid_to_ts`, `is_current`.*

## Quy ước đặt tên

| Zone | Tiền tố/quy ước | Ví dụ |
|---|---|---|
| Bronze | giữ tên bảng nguồn dưới `source_files/`; về logic là bảng `raw_*` (bản sao không biến đổi) | `source_files/orders` ≙ `raw_orders` |
| Silver | `stg_` | `stg_orders`, `stg_customer_history` |
| Gold (dimension) | `dim_` | `dim_customer`, `dim_product`, `dim_date` |
| Gold (fact) | `fact_` | `fact_orders`, `fact_order_items` |
| Gold (tổng hợp) | `agg_` | `agg_daily_sales`, `agg_customer_ltv` |
| Feature | `feat_` (cột feature `f_<thực thể>_<ý nghĩa>_<cửa sổ>`) | `feat_customer_orders_90d`, `f_customer_total_orders_90d` |
| Khóa | `*_sk` surrogate (sha256), `*_id` khóa nghiệp vụ | `customer_sk`, `customer_id` |
| Cột kỹ thuật | `_` đầu tên | `_pipeline_run_id`, `_gold_version`, `_ingested_at` |
| Thời gian | hậu tố `_ts` | `order_ts`, `valid_from_ts` |

Lưu ý: tên thư mục Bronze hiện chưa có tiền tố `raw_` trên đĩa; nếu giảng viên yêu cầu tên vật lý, cần đổi tên đường dẫn trong `pipelines/dp1_source_to_bronze.py`
và các job đọc Bronze.

## Ảnh các bảng trên mỗi zone

Object storage là **Silo** (bản fork cộng đồng của MinIO, cùng API S3 và cùng giao diện console, `http://localhost:9011`).
Bộ dữ liệu trong ảnh là bộ smoke đã chạy qua cả pipeline: `smoke_v1` (Bronze), `smoke_v3` (Silver), `gold_v4`, `feat_v3`.

![Các bucket](images/minio/01_buckets.png)
*Ảnh 1: Bốn bucket, mỗi bucket một zone: `source-department` (dữ liệu nguồn giả lập phòng ban khác), `bronze`, `silver`, `gold`.*

![Nguồn](images/minio/02_source.png)
*Ảnh 2: Source: `source-department/synthetic/smoke/source/offline/` có 6 bảng Parquet do generator sinh và upload.*

![Bronze](images/minio/03_bronze.png)
*Ảnh 3: Bronze: `bronze/smoke_v1/source_files/` là bản sao nguyên trạng (logic `raw_*`) của đúng 6 bảng nguồn.*

![Silver](images/minio/04_silver.png)
*Ảnh 4: Silver: 7 bảng `stg_*` của một lần chạy, gồm `stg_customer_history` (lịch sử SCD2). Mỗi lần chạy nằm trong `_runs/<run_id>/`
và chỉ được công bố khi validate đạt.*

![Gold](images/minio/05_gold.png)
*Ảnh 5: Gold: 3 bảng `dim_`, 3 bảng `fact_` và 2 bảng `agg_` (star schema). Quan hệ giữa chúng xem ở ERD phía trên.*

![Feature](images/minio/06_feat.png)
*Ảnh 6: Bảng feature `feat_customer_orders_90d` (DP3) và báo cáo `feat_report.json` của lần chạy, nằm dưới `gold/_features/feat_v3/runs/`.*

In schema chi tiết của từng zone: `inspect_silver.py`, `inspect_gold.py`. ERD của Gold: ảnh DBeaver ở mục quan hệ phía trên.
