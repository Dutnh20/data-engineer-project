# Phạm vi xác minh của bản bàn giao

## Ứng viên phát hành ngày 31/12/2026

Đã chạy lại pipeline batch trên Silo riêng với tài khoản theo tác vụ, kiểm tra sau khi khởi động lại
và thử mất một broker trên cụm Kafka 3 broker. Xem [báo cáo ứng viên](production_rc.md) để phân biệt các
phép đo trên một máy với các bước xác nhận cần làm trên hạ tầng đích.

## Đã chạy thật trên Docker Desktop (Windows), 05–31/12/2026

| Phần | Đã chạy | Tài liệu |
|---|---|---|
| Docker multi-stage | Build image baseline và tối ưu, đo kích thước (−70,56%) | [docker_optimization.md](docker_optimization.md) |
| Generator → MinIO (Silo) | Bộ `smoke` và `ml_history` sinh, validate, upload | [pipeline_01_bronze.md](pipeline_01_bronze.md) |
| Generator 100 GB | 618,3 triệu đơn, 100,015 GB Parquet; validator DuckDB 41/41 đạt (14/12); file dữ liệu đã xóa 25/12 để lấy chỗ, bằng chứng còn giữ | [large_data.md](large_data.md), [data_characteristics.md](data_characteristics.md) |
| Airflow DP1 → DP2 → DP3 | Chuỗi 3 DAG chạy thành công, có validate từng zone | [pipeline_04_airflow.md](pipeline_04_airflow.md) |
| Kafka + DP4 Spark Streaming | Replay sự kiện, DP4 khử trùng callback, `passed: true`; thử watermark 1 phút mất 434 event (14/12) | [pipeline_05_stream.md](pipeline_05_stream.md) |
| Spark schema evolution, duplicate | Demo trên `ml_history` với plan trên History Server (14/12) | [spark_offline_problems.md](spark_offline_problems.md) |
| Flink | Baseline và bản tối ưu, đối chiếu với Kafka | [pipeline_07_flink.md](pipeline_07_flink.md) |
| Spark benchmark skew | 5 mode trên `ml_gold_v1`, cùng checksum | [spark_optimization.md](spark_optimization.md) |
| Lakehouse, warehouse | Compaction/partition trên `ml_gold_v1`; index PostgreSQL trên `smoke` và `ml_history` (5 bảng, 4 truy vấn) | [data_storage.md](data_storage.md) |
| DataHub | Dataset, lineage DP1–DP3, assertions từ task validate | [data_governance.md](data_governance.md) |
| Novel ideas | Iceberg trên MinIO (10/10 kiểm tra), dbt trên PostgreSQL (PASS=30) | [novel_ideas.md](novel_ideas.md) |

Đã bổ sung ngày 31/12 hai bằng chứng tùy chọn gồm [số đo warehouse](../evidence/warehouse_ml_gold_v1.json) và [ảnh assertion FAILURE](images/datahub/07_assertion_failure.png). Ảnh dùng Parquet mẫu trên DataHub riêng. Chưa chạy lại bộ 100 GB sau các thay đổi validator.
Các mục bên dưới là ghi chú của bản bàn giao ngày 21/10/2026, giữ lại để biết lịch sử; phần "Chưa thực thi" của ngày đó đã được
thay bằng bảng trên.

## Đã thực thi — phiên bản 1.1.0, ngày 21/10/2026

- Python 3.12.14 trên môi trường Linux; dependency theo requirements.lock.
- Sinh và đọc lại bộ smoke: 2.000 customers, 1.000 products, 12.000 orders,
  30.591 order_items kể cả bản sao, 13.523 payments, 2.150 customer_changes; tổng Parquet 981.634 byte.
- Validator quét Parquet, kiểm tra SHA256, PK/FK, timestamp, tổng tiền, duplicate,
  phân bố và hai schema vật lý; kết quả passed=true.
- Sinh kế hoạch streaming cho 2.000 order: 14.042 clickstream, 2.268 callback gốc,
  34 callback gửi lại; 1.530 clickstream mobile trễ 300–600 giây.
- Sinh và kiểm tra profile ML: 200.000 order, 20.000 khách, 10.000 sản phẩm,
  510.418 order_items, 225.533 payments, 21.500 customer_changes; phủ 347,22 ngày,
  tổng Parquet 16.746.269 byte. Không tạo streaming cho toàn bộ bộ ML ở lần kiểm tra này.
- 16 kiểm thử tự động đã qua: checkpoint/resume, file chưa commit, config mismatch, file hỏng,
  byte target thật ở quy mô nhỏ, tính tái tạo, khóa liên kết streaming, dịch đồng hồ,
  truy vấn đúng phiên bản khách theo thời gian, tắt cập nhật khách và độ dài lịch sử ML.
- Kiểm thử luồng ACK/thất bại của producer và upload/skip/ready marker bằng fake
  transports; các test đó không kết nối broker hoặc MinIO thật.
- Kiểm tra cú pháp Python và parse YAML; đọc lại metadata và checksum Parquet.

Các kết quả cụ thể nằm trong thư mục evidence của gói mã nguồn. Thư viện pytz
được khai báo trong requirements.lock để DuckDB đọc timestamp có múi giờ.
Các script cuối đã chạy thành công sau khi cài đầy đủ dependency này.

## Chưa thực thi trong môi trường bàn giao (ngày 21/10/2026; đã chạy sau đó, xem bảng đầu file)

- Sinh đủ 100GB. Bản full có code và cấu hình target; người chạy phải sinh và
  xác nhận bằng physical_source_bytes trên dữ liệu thật của mình.
- Build/run Docker image và Compose: môi trường kiểm tra không có Docker CLI/daemon.
- Kafka broker/MinIO thật, producer wall-clock chờ đủ 5–10 phút qua mạng thực.
- Sinh/chạy trên máy Windows của người học.
- Spark trên cluster Docker/S3A tới MinIO thật, Gold/Flink downstream, Airflow,
  DataHub và các nền tảng ML/Agent.

Do đó cần chạy các bước Docker trong README, giữ upload_report, delivery_report,
Kafka sample và bằng chứng volume từ máy thực hành. Không dùng kết quả fake
transport hay smoke để thay cho các bằng chứng tích hợp/100GB.

## Sửa image storage ngày 21/10/2026

Đã kiểm tra tag, manifest và entrypoint của image PGSTY Silo công khai.
Compose đổi image cho service minio; dữ liệu generator và kết quả Python trước đó không thay đổi.
Chưa chạy container hoặc kết nối S3 thật sau thay đổi. Xem minio_image_fix.md.

## Bổ sung DP1 và Spark Silver ngày 21/10/2026

- DP1: thêm 13 test, tổng suite generator/DP1 là 29 test; S3 transport mô phỏng.
- DP2a: 7 test mới bằng Spark 3.5.6 local[2], Java 17. Parquet được đọc/ghi thật,
  metadata S3 được mô phỏng qua filesystem adapter.
- Bộ smoke: loại 611 bản retry, giữ 29.980 order_items; tổng tiền sạch khớp
  orders; cả payment schema v1/v2 được đọc chung; 2.150 phiên bản lịch sử khách.
- 48 kiểm tra chất lượng qua. Một bản ghi quantity=0 được quarantine và chặn
  công bố. Rerun dùng lại snapshot, không append; file sửa bị phát hiện.
- Đã xác nhận Spark/Hadoop là 3.5.6/3.3.4 và JVM tải được các class S3A/AWS SDK
  với các JAR đã kiểm SHA256. Chưa thử kết nối S3A tới storage thật.
- Code, YAML và các đường dẫn COPY của Dockerfile đã được kiểm tra tĩnh.
  Docker Compose/master-worker và image build vẫn phải được xác minh trên máy lab.

Xem `evidence/dp2_validation.json`, `evidence/dp2_smoke_report.json` và
[hướng dẫn Spark Silver](pipeline_02_silver.md). Các kết quả này không phải
bằng chứng chạy 100GB, benchmark skew hay hoàn tất Airflow/DataHub.
