-- TỐI ƯU: (1) watermark cho phép trễ 15 phút (> độ trễ mobile 5-10 phút) nên event muộn vẫn vào đúng cửa sổ;
--         (2) loại trùng theo event_id bằng ROW_NUMBER, giữ bản đến đầu tiên;
--         (3) state TTL 2 giờ để bộ nhớ dedup không tăng vô hạn;
--         (4) cửa sổ tumbling 5 phút theo event time như baseline để so sánh công bằng.
SET 'execution.checkpointing.interval' = '5 s';
SET 'parallelism.default' = '1';
-- Phát watermark mỗi 1 ms và đọc từng lô nhỏ để độ trễ của event muộn thể hiện được khi replay nhanh từ Kafka
SET 'pipeline.auto-watermark-interval' = '1 ms';
SET 'table.exec.state.ttl' = '2 h';

CREATE TABLE clicks (
  event_id STRING, schema_version INT, session_id STRING, customer_id BIGINT, product_id BIGINT, order_id BIGINT,
  event_type STRING, page_type STRING, event_ts STRING, device_type STRING,
  ts AS TO_TIMESTAMP(REPLACE(SUBSTR(event_ts, 1, 19), 'T', ' ')),
  WATERMARK FOR ts AS ts - INTERVAL '15' MINUTE
) WITH (
  'connector' = 'kafka', 'topic' = 'edai.clickstream', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-optimized-cte-tvf', 'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset', 'properties.max.poll.records' = '50', 'format' = 'json', 'json.ignore-parse-errors' = 'true');

CREATE TABLE callbacks (
  event_id STRING, schema_version INT, payment_id BIGINT, order_id BIGINT, event_ts STRING, callback_ts STRING,
  result_code STRING, provider STRING, amount BIGINT, failure_reason STRING,
  ts AS TO_TIMESTAMP(REPLACE(SUBSTR(event_ts, 1, 19), 'T', ' ')),
  WATERMARK FOR ts AS ts - INTERVAL '15' MINUTE
) WITH (
  'connector' = 'kafka', 'topic' = 'edai.payment_callbacks', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-optimized-cte-tvf', 'scan.startup.mode' = 'earliest-offset',
  'scan.bounded.mode' = 'latest-offset', 'properties.max.poll.records' = '50', 'format' = 'json', 'json.ignore-parse-errors' = 'true');

-- Phương án dự phòng B: CTE + hàm cửa sổ TVF TUMBLE.
CREATE TABLE click_windows_out (
  window_start TIMESTAMP(3), window_end TIMESTAMP(3), device_type STRING, event_type STRING, cnt BIGINT
) WITH ('connector' = 'filesystem', 'path' = 'file:///data/flink_out/optimized_cte_tvf/click_windows', 'format' = 'csv');

CREATE TABLE callback_windows_out (
  window_start TIMESTAMP(3), window_end TIMESTAMP(3), result_code STRING, cnt BIGINT, total_amount BIGINT
) WITH ('connector' = 'filesystem', 'path' = 'file:///data/flink_out/optimized_cte_tvf/callback_windows', 'format' = 'csv');

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO click_windows_out
  WITH d AS (SELECT event_id, device_type, event_type, ts FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts ASC) AS rn FROM clicks) WHERE rn = 1)
  SELECT window_start, window_end, device_type, event_type, COUNT(*)
  FROM TABLE(TUMBLE(TABLE d, DESCRIPTOR(ts), INTERVAL '5' MINUTES))
  GROUP BY window_start, window_end, device_type, event_type;

  INSERT INTO callback_windows_out
  WITH d AS (SELECT event_id, result_code, amount, ts FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ts ASC) AS rn FROM callbacks) WHERE rn = 1)
  SELECT window_start, window_end, result_code, COUNT(*), SUM(amount)
  FROM TABLE(TUMBLE(TABLE d, DESCRIPTOR(ts), INTERVAL '5' MINUTES))
  GROUP BY window_start, window_end, result_code;
END;
