# Pipeline 5 (DP4): Kafka → Silver bằng Spark Structured Streaming

Job `spark_jobs/dp4_stream_to_silver.py` đọc `edai.clickstream` và `edai.payment_callbacks`, loại event trùng
theo `event_id`, chịu được event đến muộn và ghi parquet sạch vào MinIO. Chạy kiểu bounded (`availableNow`):
xử lý hết dữ liệu hiện có trong Kafka rồi dừng, nên chạy được từ Airflow và lặp lại an toàn.

## Cách hoạt động

| Vấn đề rubric | Xử lý |
|---|---|
| Late arrival (mobile trễ 5–10 phút) | `withWatermark("event_ts", "15 minutes")`; 15 phút lớn hơn độ trễ tối đa 10 phút nên không mất event |
| Callback gửi lại | `dropDuplicatesWithinWatermark(["event_id"])` (Spark ≥ 3.5) |
| Schema đổi v1 → v2 (`failure_reason`) | Schema đọc có `failure_reason` nullable; báo cáo đếm theo `schema_version` |
| JSON hỏng / thiếu `event_id` | Loại khỏi bảng sạch, đếm ở `unparseable_rows` |
| Chạy lại | Checkpoint nằm cạnh output nên không đọc lại offset cũ |

Output: `s3a://silver/_streaming/<stream_version>/clickstream_clean` và `.../payment_callbacks_clean`
(prefix bắt đầu bằng `_` để không lẫn với snapshot Silver theo version).

## Chạy tay

Cần Kafka đã có đúng một lần replay (`plan-stream` + `produce`, xem [pipeline_07_flink.md](pipeline_07_flink.md)).
Build lại image Spark vì code được COPY lúc build:

```powershell
docker compose -f compose.yaml -f compose.spark.yaml build spark-job
docker compose up -d --wait kafka minio
docker compose -f compose.yaml -f compose.spark.yaml run --rm --no-deps -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 --entrypoint /opt/spark/bin/spark-submit spark-job --master "local[2]" --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 --conf spark.jars.ivy=/tmp/.ivy2 /opt/app/spark_jobs/dp4_stream_to_silver.py --stream-version stream_v2 --topic-prefix edai --out /data/stream/stream_v2
```

Lần đầu container cần Internet để tải jar Kafka (`--packages`), mất vài phút.

## Đọc báo cáo

```powershell
Get-ChildItem .\output\stream\stream_v2 -Recurse -Filter stream_report.json | Sort-Object LastWriteTime -Descending | Select-Object -First 1 | Get-Content
```

Đạt khi `"passed": true`. Các số cần ghi vào bằng chứng, mỗi topic:
- `kafka_rows`, `duplicate_rows_in_kafka` (callback: khoảng 1,5%)
- `clean_rows_written` = `distinct_event_ids_in_kafka`, `duplicates_in_clean_output` = 0
- `dropped_as_too_late` = 0
- `out_of_order_rows` và `out_of_order_lateness_seconds` (clickstream: kỳ vọng max khoảng 300–600)

Thử `--watermark "1 minutes"` với `--stream-version stream_late` để thấy `dropped_as_too_late > 0`: đây là bằng chứng
watermark thật sự có tác dụng.

## Kết quả và Spark UI (chạy 14/12/2026)

Kafka chứa đúng một lần replay của bộ `smoke` (producer nhận ACK 14.042 clickstream và 2.302 callback,
[evidence/kafka_delivery_report.json](../evidence/kafka_delivery_report.json)). Chạy DP4 hai lần trên cùng dữ liệu đó:

| Topic | Kafka | Trùng trong Kafka | Ghi sạch | Trùng còn sót | Đến trễ (out-of-order) | Bị bỏ vì quá muộn |
|---|---:|---:|---:|---:|---|---:|
| clickstream, watermark 15 phút | 14.042 | 0 | 14.042 | 0 | 4.061 dòng, tối đa 599 s | **0** |
| payment_callbacks, watermark 15 phút | 2.302 | 34 (1,48%) | 2.268 | 0 | 104 dòng, tối đa 1 s | 0 |
| clickstream, watermark **1 phút** | 14.042 | 0 | 13.608 | 0 | 3.627 dòng | **434** |

Watermark 15 phút: `passed: true` ([evidence/dp4_stream_report.json](../evidence/dp4_stream_report.json)).
Watermark 1 phút nhỏ hơn độ trễ 5–10 phút của mobile nên 434 event bị bỏ; quality gate "không mất event hợp lệ do quá muộn"
báo lỗi và job dừng với `passed: false` ([evidence/dp4_stream_late_report.json](../evidence/dp4_stream_late_report.json)).
Vì vậy 15 phút là mức đúng: lớn hơn độ trễ tối đa của nguồn, và state chỉ giữ 15 phút event.

Trên Spark History Server (http://localhost:18081), tab **Structured Streaming** cho thấy hai query của app `EDAI-DP4-Kafka-to-Silver`
đã chạy hết dữ liệu (`availableNow`) và dừng:

![Tab Structured Streaming: hai query FINISHED, batch id cuối của clickstream là 7, của payment_callbacks là 2](images/stream/01_streaming_queries.png)

Cột Latest Batch là batch id tính từ 0: clickstream chạy 8 micro-batch (khoảng 2.000 record mỗi batch), `payment_callbacks` chạy 3
(batch cuối không có dữ liệu, chỉ để đẩy watermark). Mở micro-batch đầu của `payment_callbacks` ở tab SQL: `MicroBatchScan` đọc 1.999
record → `EventTimeWatermark` → `StreamingDeduplicateWithinWatermark` với **number of duplicates dropped: 29**, còn 1.970 record.
Batch thứ hai đọc 303, bỏ thêm 5, còn 298; tổng 34 bản trùng và 2.268 record sạch, khớp report. State dedup chỉ giữ `event_id` trong
cửa sổ watermark nên không phình vô hạn.

![Plan micro-batch payment_callbacks: EventTimeWatermark và StreamingDeduplicateWithinWatermark bỏ 29 bản trùng](images/stream/02_callback_dedup_plan.png)

## Trong Airflow

DAG `edai_dp4_stream_kafka` (task `stream_kafka_to_silver`). Tham số `stream_version`, `topic_prefix`, `kafka_bootstrap`
đổi được khi Trigger (đã kiểm tra theo mẫu). Muốn chạy lại từ đầu, hoặc sau khi `produce --fresh-topics` tạo lại topic,
dùng `stream_version` mới: checkpoint cũ trỏ tới offset của topic đã xóa, job sẽ báo mất event và thất bại.
Mặc định hiện tại là `stream_v2`.

## Phạm vi kiểm thử

Đã chạy thật qua Airflow (05/12/2026, `stream_v2`, 1 lần replay): `passed: true`; clickstream 14.042 dòng sạch,
out-of-order tối đa 599 s, 0 bị bỏ; callback 2.302 dòng Kafka, 34 trùng, 2.268 dòng sạch, 0 trùng còn sót.
Dữ liệu replay lịch sử dùng event_ts của nguồn, nên độ trễ tính trong đồng hồ mô phỏng, không phải `now - event_ts`.
Kafka lab giữ message vô hạn (`KAFKA_LOG_RETENTION_MS=-1`); trước đây mặc định 7 ngày làm topic rỗng khi chạy lại sau một tuần.
