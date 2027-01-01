"""T20 (R12): Kafka clickstream -> feature 1 giờ theo khách hàng -> Feast push ONLINE_AND_OFFLINE.

- Đọc <prefix>.clickstream, parse + watermark + loại trùng event_id giống DP4 (dp4_stream_to_silver.py).
- Cửa sổ trượt 1 giờ, bước 5 phút, outputMode update: mỗi micro-batch chỉ chứa các cửa sổ vừa thay đổi.
- Chỉ push cửa sổ đã đóng hoặc đang mở (end <= now + bước). Cửa sổ kết thúc xa hơn trong tương lai mới đếm được một
  phần giờ; push nó sẽ đè giá trị online (Feast giữ event_ts lớn nhất) bằng số đếm thiếu.
- event_timestamp = window.end, created = lúc push: cửa sổ đang mở được push lại mỗi batch, offline lấy bản mới nhất.
- foreachBatch POST /push của Feast feature server. Lỗi HTTP làm query dừng trước khi batch được commit, nên lần chạy
  lại xử lý lại batch đó từ checkpoint (at-least-once; online là upsert nên push lại không đổi kết quả).
"""
import argparse
import json
import os
import urllib.request
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

from spark_jobs.dp4_stream_to_silver import CLICK_SCHEMA, kafka_reader, make_spark, parse

WINDOW, SLIDE = "1 hour", timedelta(minutes=5)
PUSH_SOURCE = "clickstream_push"
COUNTED = {"views_1h": "view", "add_to_cart_1h": "cart", "checkouts_1h": "order_placed"}
FEATURES = [*COUNTED, "distinct_products_1h"]


def aggregate(events, window=WINDOW, slide=SLIDE):
    """Đếm theo khách hàng trong từng cửa sổ trượt; dùng chung cho stream và test batch."""
    counts = [F.count(F.when(F.col("event_type") == kind, 1)).alias(name) for name, kind in COUNTED.items()]
    # collect_set thay countDistinct: Structured Streaming không hỗ trợ distinct aggregate.
    distinct = F.size(F.collect_set("product_id")).cast("long").alias("distinct_products_1h")
    return (events.filter(F.col("customer_id").isNotNull())
            .groupBy("customer_id", F.window("event_ts", window, f"{int(slide.total_seconds())} seconds"))
            .agg(*counts, distinct))


def push_rows(windows, now, slide=SLIDE):
    """Các cửa sổ cần push của một micro-batch, event_timestamp dạng ISO UTC (session timezone UTC)."""
    return (windows.filter(F.col("window.end") <= F.lit(now + slide))
            .select("customer_id", F.date_format("window.end", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("event_timestamp"),
                    *FEATURES))


def checkpoint_for(target):
    """Keep the original offsets for combined mode, isolate the two independent queries."""
    folder = "feature_push_v1" if target == "online_and_offline" else f"feature_push_{target}_v1"
    return f"s3a://silver/_streaming/{folder}/_checkpoint"


def validate_mode(target, exists):
    """Refuse an empty cutover or a combined writer after the split has begun."""
    combined = "online_and_offline"
    if target == combined:
        if any(exists(checkpoint_for(t)) for t in ("online", "offline")):
            raise RuntimeError("Split state exists. Stop split jobs and reconcile offsets before combining.")
    elif exists(checkpoint_for(combined)) and not exists(checkpoint_for(target) + "/_FORK_COMPLETE"):
        raise RuntimeError("Stop writers and fork both existing Spark checkpoints before split mode.")


def payload(rows, created, target="online_and_offline"):
    """Body của POST /push. Thứ tự cột phải trùng file offline (init_offline.py): Dask so cả thứ tự."""
    df = {"customer_id": [r["customer_id"] for r in rows],
          "event_timestamp": [r["event_timestamp"] for r in rows],
          "created": [created] * len(rows)}
    df.update({name: [r[name] for r in rows] for name in FEATURES})
    return {"push_source_name": PUSH_SOURCE, "to": target, "df": df}


def post(url, body, timeout):
    """POST JSON; urllib ném HTTPError với mọi mã không phải 2xx."""
    request = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        response.read()


def main():
    """CLI: chạy query streaming liên tục, mỗi trigger push các cửa sổ vừa đổi lên Feast."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic-prefix", default="edai")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--feature-server", default=os.getenv("FEAST_FEATURE_SERVER_URL", "http://feast-server:6566"))
    parser.add_argument("--target", default=os.getenv("FEAST_PUSH_TARGET", "online_and_offline"),
                        choices=["online", "offline", "online_and_offline"])
    parser.add_argument("--checkpoint")
    # latest: lịch sử đã có ở feature batch (T19); job này chỉ lo dữ liệu mới. Checkpoint thắng khi chạy lại.
    parser.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    parser.add_argument("--watermark", default="15 minutes")
    parser.add_argument("--trigger", default="1 minute")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=2000)
    parser.add_argument("--push-timeout", type=float, default=30.0)
    args = parser.parse_args()
    if args.target not in ("online", "offline", "online_and_offline"):
        parser.error("invalid FEAST_PUSH_TARGET")

    spark = make_spark(os.getenv("S3_ENDPOINT_URL", "http://minio:9000"), "EDAI-T20-Clickstream-Feature-Push")
    spark.sparkContext.setLogLevel("WARN")
    if not args.checkpoint:
        hadoop = spark.sparkContext._jvm.org.apache.hadoop
        conf = spark.sparkContext._jsc.hadoopConfiguration()

        def exists(uri):
            path = hadoop.fs.Path(uri)
            return path.getFileSystem(conf).exists(path)

        validate_mode(args.target, exists)
    url = args.feature_server.rstrip("/") + "/push"
    raw = kafka_reader(spark, "stream", args.bootstrap, f"{args.topic_prefix}.clickstream",
                       startingOffsets=args.starting_offsets, maxOffsetsPerTrigger=args.max_offsets_per_trigger)
    events = (parse(raw, CLICK_SCHEMA).withWatermark("event_ts", args.watermark)
              .dropDuplicatesWithinWatermark(["event_id"]))

    def push_batch(windows, batch_id):
        now = datetime.now(timezone.utc)
        rows = push_rows(windows, now).collect()
        if rows:
            post(url, payload(rows, now.isoformat(), args.target), args.push_timeout)
        print(json.dumps({"batch_id": batch_id, "pushed_rows": len(rows), "pushed_at": now.isoformat()}), flush=True)

    query = (aggregate(events).writeStream.outputMode("update").foreachBatch(push_batch)
             .option("checkpointLocation", args.checkpoint or checkpoint_for(args.target)).trigger(processingTime=args.trigger)
             .queryName(f"clickstream_feature_push_{args.target}").start())
    # Dấu hiệu sẵn sàng cho deploy (jenkins/stream-push.sh): không có sự kiện mới thì Spark không chạy batch nào.
    print(json.dumps({"target": args.target, "query_id": str(query.id), "run_id": str(query.runId)}), flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
