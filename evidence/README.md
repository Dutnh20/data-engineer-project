# Bằng chứng chạy bản 1.1.0

- unit_tests.txt: 16 kiểm thử tự động.
- dp1_validation.json: bổ sung DP1, toàn bộ 29 test đã pass (16 generator + 13 pipeline); ghi rõ giới hạn transport fake và lần thử live Silo bị chặn.
- dp2_validation.json, dp2_smoke_report.json, dp2_spark_tests.txt: 7 test mới chạy bằng Spark 3.5.6 local và Parquet thật, metadata S3 mô phỏng; chưa phải kết quả cluster Docker/100GB.
- smoke_run.txt, smoke_manifest.json, smoke_validation.json: bộ 12.000 đơn.
- stream_plan_report.json: lịch sự kiện cho 2.000 đơn đầu của smoke; chưa gửi Kafka.
- ml_history_run.txt, ml_history_manifest.json, ml_history_validation.json: bộ 200.000 đơn.
- packaging_checks.json: kiểm tra cú pháp và cấu trúc gói.
- iceberg_report.json, iceberg_snapshots.txt: novel idea 1 (Iceberg trên MinIO), chạy ngày 09/12/2026 với `ml_gold_v1`, 10/10 kiểm tra đạt.
- dbt_build.txt: novel idea 2 (dbt trên warehouse PostgreSQL), chạy ngày 09/12/2026 với Gold `gold_v4`, PASS=30.
- bench_results_ml_gold_v1.jsonl: benchmark Spark 5 mode (baseline, aqe, aqe_skew, broadcast, salting), chạy ngày 09/12/2026 với `ml_gold_v1`, cùng checksum.
- lakehouse_report_ml_gold_v1.json: compaction/partition 3 bố cục, chạy ngày 09/12/2026 với `ml_gold_v1`, kết quả giống nhau.
- spark_schema_evolution_ml_history.txt, spark_duplicates_ml_history.json: `scripts/demo_schema_evolution.py` và `scripts/demo_duplicates.py`
  trên `ml_history`, chạy ngày 14/12/2026; ảnh plan trong `docs/spark_offline_problems.md`.
- kafka_delivery_report.json: producer gửi một lần replay bộ `smoke` vào Kafka thật, ACK 14.042 clickstream và 2.302 callback.
- full_100gb_validation.json: validator DuckDB trên bộ 100 GB (`configs/full_100gb.json`: 618,3 triệu đơn, 100,015 GB Parquet),
  41/41 kiểm tra đạt, chạy ngày 14/12/2026 ngoài container với `--memory-limit 4GB --threads 4 --chunks 16`.
- dp4_stream_report.json (watermark 15 phút, passed) và dp4_stream_late_report.json (watermark 1 phút, 434 event bị bỏ, passed=false):
  DP4 Spark Structured Streaming chạy ngày 14/12/2026; ảnh trong `docs/pipeline_05_stream.md`.

Các file run.txt dùng --resume để kiểm tra lại nguồn đã sinh trong lần chạy này.
Các kiểm thử cũng xác nhận resume tái tạo đúng các file so với lần chạy liên tục.
Kafka/MinIO trong unit test dùng đối tượng giả để kiểm tra luồng xử lý.
Chưa chạy Docker, broker/MinIO thật hoặc sinh 100 GB trong môi trường bàn giao.
Không dùng các kết quả nhỏ này thay bằng chứng chạy đủ yêu cầu trên máy lab.
