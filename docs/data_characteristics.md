# Đặc tính dữ liệu sau khi sinh

Nguồn: `output/full` (config `40ecffcc742d…`, generator 1.1.0). Tài liệu này được sinh tự động bằng `scripts/make_data_characteristics.py` từ `manifest.json` và `validation.json`, validator độc lập báo `passed = True`.

## Dung lượng

- Dung lượng Parquet thực tế trên đĩa: **100,015,059,774 byte (100.0151 GB)**.
- Mốc rubric 100 GB: **đạt** ở lần chạy này (target_gb = 100).

| Bảng | Số dòng |
|---|---:|
| `customers` | 1,000,000 |
| `customer_changes` | 1,075,000 |
| `products` | 2,000,000 |
| `orders` | 618,300,000 |
| `order_items` | 1,577,334,783 |
| `payments` | 697,121,266 |

Khoảng thời gian đơn hàng: 2025-01-01T07:00:00+07:00 → 2025-06-30T06:59:59+07:00 (180.0 ngày).

## Cột bị skew

| Cột | Giá trị | Số dòng | Tỉ lệ |
|---|---|---:|---:|
| `orders.shipping_city` | Ho Chi Minh | 494,759,234 | 80.02% |
| `orders.shipping_city` | Ha Noi | 61,957,582 | 10.02% |
| `orders.shipping_city` | Da Nang | 61,583,184 | 9.96% |
| `products.category` | electronics | 1,500,000 | 75.00% |
| `products.category` | fashion | 250,000 | 12.50% |
| `products.category` | home | 250,000 | 12.50% |

Skew thành phố làm các phép group/join theo `shipping_city` lệch; skew `order_items.product_id` (một số sản phẩm rất hot) được thấy ở benchmark Spark (`docs/spark_optimization.md`).

## Cardinality (số giá trị khác nhau / tổng số dòng)

| Cột | Giá trị khác nhau | Số dòng | Tỉ lệ |
|---|---:|---:|---:|
| `customers.customer_id` | 1,000,000 | 1,000,000 | 1.0000 |
| `customer_changes.change_id` | 1,075,000 | 1,075,000 | 1.0000 |
| `products.product_id` | 2,000,000 | 2,000,000 | 1.0000 |
| `orders.order_id` | 618,300,000 | 618,300,000 | 1.0000 |
| `order_items.order_item_id` | 1,545,788,088 | 1,577,334,783 | 0.9800 |
| `payments.payment_id` | 697,121,266 | 697,121,266 | 1.0000 |
| `orders.customer_id` | 1,000,000 | 618,300,000 | 0.0016 |
| `order_items.product_id` | 2,000,000 | 1,577,334,783 | 0.0013 |
| `payments.order_id` | 618,300,000 | 697,121,266 | 0.8869 |

Tỉ lệ gần 1 là cột high-cardinality (khóa chính). `order_items.order_item_id` < 1 vì có duplicate; `order_items.product_id` và `orders.customer_id` thấp vì mỗi giá trị lặp nhiều lần.

## Duplicate offline

- Khóa trùng: `order_item_id`, bản sao thay đổi `created_ts (+1 second)`.
- Dòng sạch 1,545,788,088, bản sao thừa 31,546,695, tổng 1,577,334,783; tỉ lệ **2.00%** (cấu hình 2.00%).
- Nếu không khử trùng, tổng tiền thô 25,277,040,630,293,000 VND so với 24,771,420,887,102,000 VND sau khử trùng: **phình thêm 505,619,743,191,000 VND**. Order value, not recognized revenue; cancelled/pending orders are included.

## Schema evolution

Bảng `payments`: đơn có `order_id` ≤ 1,000,000 dùng schema v1, từ 1,000,001 dùng v2 (source generation order, not historical event time). Phiên bản quan sát được: [1, 2].

Schema trước (v1):

| Cột | Kiểu | Cho phép NULL |
|---|---|---|
| `payment_id` | int64 | không |
| `order_id` | int64 | không |
| `attempt_no` | int64 | không |
| `payment_ts` | timestamp[us, tz=UTC] | không |
| `method` | string | không |
| `provider` | string | không |
| `amount` | int64 | không |
| `status` | string | không |

Schema sau (v2):

| Cột | Kiểu | Cho phép NULL |
|---|---|---|
| `payment_id` | int64 | không |
| `order_id` | int64 | không |
| `attempt_no` | int64 | không |
| `payment_ts` | timestamp[us, tz=UTC] | không |
| `method` | string | không |
| `provider` | string | không |
| `amount` | int64 | không |
| `status` | string | không |
| `failure_reason` | string | có |

## Vấn đề streaming (Kafka)

- Clickstream mobile đến muộn: 15.00% event mobile, trễ 300–600 giây.
- Callback thanh toán gửi lại: 1.50%.
- Số event thật sự phát vào Kafka và số bản trùng: `output/<run>/stream/plan_report.json` và `delivery_report.json`; kết quả xử lý ở `docs/pipeline_05_stream.md`.
