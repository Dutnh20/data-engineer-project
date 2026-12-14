"""Benchmark tối ưu Spark cho dữ liệu skew: một mode mỗi lần chạy (mỗi lần = một Spark app riêng để so sánh trên Spark UI).

Khóa skew thật của generator là shipping_city (~80% đơn giao TP.HCM). product_id thì phân bố đều
(mỗi đơn chọn sản phẩm ngẫu nhiên đều), nên join theo product_id không tạo skew.

Workload "tỷ trọng doanh thu của từng danh mục trong thành phố":
  lines       = fact_order_items JOIN fact_orders (order_id, phân bố đều) -> shipping_city, product_id, line_amount
  city_totals = lines GROUP BY shipping_city (bảng 3 dòng)
  lines JOIN city_totals ON shipping_city   <- join skew: ~80% dòng về một partition
        JOIN dim_product ON product_id      -> category
  GROUP BY shipping_city, category: doanh thu, số dòng, tỷ trọng trong thành phố.

Modes:
  baseline   AQE tắt, không broadcast, 200 shuffle partition (mặc định Spark)
  aqe        AQE bật (gộp partition nhỏ), vẫn không broadcast
  aqe_skew   AQE + skew join (tách partition lệch), vẫn không broadcast
  broadcast  AQE + broadcast city_totals và dim_product (bỏ shuffle phía bảng lớn ở join skew)
  salting    Cấu hình baseline nhưng muối khóa nóng shipping_city để chia đều partition
Kết quả: 1 dòng JSON/mode vào <out>/bench_results.jsonl, gồm thời gian và số liệu stage (chỉ các lần đo) từ Spark REST API.
"""
import argparse
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MODES = ["baseline", "aqe", "aqe_skew", "broadcast", "salting"]


def build_spark(mode, endpoint, partitions):
    """SparkSession cấu hình theo mode benchmark (AQE, skew join, broadcast)."""
    b = (SparkSession.builder.appName(f"EDAI-BENCH-{mode}")
         .config("spark.sql.shuffle.partitions", str(partitions))
         .config("spark.sql.autoBroadcastJoinThreshold", "-1")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.adaptive.skewJoin.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC"))
    if mode in ("aqe", "aqe_skew", "broadcast"):
        b = b.config("spark.sql.adaptive.enabled", "true")
    if mode == "aqe_skew":
        b = (b.config("spark.sql.adaptive.skewJoin.enabled", "true")
             .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")
             .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1MB")
             .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "4MB"))
    if mode == "broadcast":
        b = b.config("spark.sql.autoBroadcastJoinThreshold", str(64 * 1024 * 1024))
    # Giữ đủ stage trên REST API để lấy số liệu của mọi lần đo.
    b = b.config("spark.ui.retainedStages", "5000")
    if endpoint:
        b = (b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https://")).lower())
             .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"))
    eventlog = os.getenv("SPARK_EVENTLOG_DIR")
    if eventlog:
        b = b.config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", eventlog)
    return b.getOrCreate()


def load_tables(spark, args):
    """Đọc fact_order_items, fact_orders, dim_product từ thư mục local hoặc Gold đã công bố."""
    if args.tables_dir:
        base = Path(args.tables_dir)
        read = lambda name: spark.read.parquet(str(base / name))  # noqa: E731
    else:
        sys.path.insert(0, "/opt/app")
        from spark_jobs.snapshot_store import S3Store, read_published
        _, report = read_published(S3Store(args.endpoint, args.gold_bucket), args.gold_version)
        tables = report["tables"]
        read = lambda name: spark.read.parquet(tables[name]["path"])  # noqa: E731
    return read("fact_order_items"), read("fact_orders"), read("dim_product")


def workload(mode, items, orders, products, hot_keys, salt_buckets):
    """Trả về DataFrame kết quả (đã aggregate) cho một mode; mọi mode cho cùng kết quả."""
    lines = (items.select("order_id", "product_id", "line_amount")
             .join(orders.select("order_id", "shipping_city"), "order_id"))
    city_totals = lines.groupBy("shipping_city").agg(
        F.sum(F.col("line_amount").cast("decimal(38,0)")).alias("city_revenue"))
    products = products.select("product_id", "category")
    if mode == "broadcast":
        joined = lines.join(F.broadcast(city_totals), "shipping_city").join(F.broadcast(products), "product_id")
    elif mode == "salting":
        # Dòng của thành phố nóng được chia ngẫu nhiên vào salt_buckets nhóm; city_totals nhân bản tương ứng.
        is_hot = F.col("shipping_city").isin(hot_keys)
        salted = lines.withColumn(
            "salt", F.when(is_hot, F.pmod(F.xxhash64("order_id", "product_id"), F.lit(salt_buckets))).otherwise(0))
        salts = F.when(is_hot, F.sequence(F.lit(0), F.lit(salt_buckets - 1))).otherwise(F.array(F.lit(0)))
        totals = city_totals.withColumn("salt", F.explode(salts))
        joined = salted.join(totals, ["shipping_city", "salt"]).drop("salt").join(products, "product_id")
    else:
        joined = lines.join(city_totals, "shipping_city").join(products, "product_id")
    return (joined.groupBy("shipping_city", "category")
            .agg(F.sum(F.col("line_amount").cast("decimal(38,0)")).alias("revenue"),
                 F.count("*").alias("lines"),
                 F.max("city_revenue").alias("city_revenue"))
            # Chia trên double: decimal(38,0)/decimal(38,0) trong Spark chỉ giữ 6 chữ số thập phân.
            .withColumn("share_of_city", F.col("revenue").cast("double") / F.col("city_revenue").cast("double")))


def find_hot_keys(items, orders, top_n):
    """Các shipping_city có nhiều dòng order_items nhất (khóa nóng để salting)."""
    rows = (items.select("order_id").join(orders.select("order_id", "shipping_city"), "order_id")
            .groupBy("shipping_city").count().orderBy(F.col("count").desc()).limit(top_n).collect())
    return [r["shipping_city"] for r in rows]


def key_distribution(items, orders):
    """Tỷ lệ dòng theo shipping_city: bằng chứng skew đi kèm kết quả benchmark."""
    rows = (items.select("order_id").join(orders.select("order_id", "shipping_city"), "order_id")
            .groupBy("shipping_city").count().collect())
    total = sum(r["count"] for r in rows) or 1
    return {r["shipping_city"]: round(r["count"] / total, 4) for r in rows}


def stage_metrics(spark, job_group):
    """Số liệu stage của các job thuộc job_group (chỉ các lần đo) từ REST API của driver.

    Trả về dict, hoặc {'unavailable': lý do} nếu UI bị tắt.
    """
    try:
        base = spark.sparkContext.uiWebUrl
        app = spark.sparkContext.applicationId
        get = lambda path: json.loads(urllib.request.urlopen(f"{base}/api/v1/applications/{app}{path}", timeout=10).read())  # noqa: E731
        stage_ids = {sid for job in get("/jobs") if job.get("jobGroup") == job_group for sid in job.get("stageIds", [])}
        stages = [s for s in get("/stages?status=complete") if s["stageId"] in stage_ids]
        shuffle_read = sum(s.get("shuffleReadBytes", 0) for s in stages)
        shuffle_write = sum(s.get("shuffleWriteBytes", 0) for s in stages)
        spilled = sum(s.get("memoryBytesSpilled", 0) for s in stages)
        worst = 0.0
        for s in stages:
            if s.get("shuffleReadBytes", 0) <= 0 or s.get("numCompleteTasks", 0) < 2:
                continue
            q = get(f"/stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0.5,1.0")
            median, mx = q["executorRunTime"][0], q["executorRunTime"][1]
            if median > 0:
                worst = max(worst, mx / median)
        return {"stages": len(stages), "shuffle_read_bytes": shuffle_read, "shuffle_write_bytes": shuffle_write,
                "memory_spilled_bytes": spilled, "max_task_to_median_ratio": round(worst, 2),
                "app_id": app}
    except Exception as exc:  # UI có thể tắt
        return {"unavailable": f"{type(exc).__name__}: {exc}"}


def main():
    """CLI: chạy một mode, ghi một dòng kết quả vào bench_results.jsonl."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", required=True, choices=MODES)
    parser.add_argument("--gold-version")
    parser.add_argument("--gold-bucket", default="gold")
    parser.add_argument("--tables-dir", help="Thư mục local chứa fact_order_items, fact_orders, dim_product (để thử nhanh)")
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT_URL"))
    parser.add_argument("--partitions", type=int, default=200, help="spark.sql.shuffle.partitions (mặc định Spark: 200)")
    parser.add_argument("--hot-keys", type=int, default=1, help="Số shipping_city nóng được muối (salting)")
    parser.add_argument("--salt-buckets", type=int, default=16)
    parser.add_argument("--runs", type=int, default=1, help="Số lần đo; lấy lần nhanh nhất để giảm nhiễu")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    if not args.tables_dir and not args.gold_version:
        parser.error("cần --gold-version hoặc --tables-dir")
    if args.runs < 1 or args.partitions < 1 or args.salt_buckets < 1 or args.hot_keys < 1:
        parser.error("--runs, --partitions, --salt-buckets, --hot-keys phải >= 1")

    spark = build_spark(args.mode, None if args.tables_dir else args.endpoint, args.partitions)
    spark.sparkContext.setLogLevel("WARN")
    try:
        items, orders, products = load_tables(spark, args)
        sc = spark.sparkContext
        sc.setJobGroup("setup", "Tìm khóa nóng / phân bố khóa (không tính vào benchmark)")
        distribution = key_distribution(items, orders)
        hot = find_hot_keys(items, orders, args.hot_keys) if args.mode == "salting" else []
        durations = []
        measure_group = f"bench-{args.mode}"
        for run in range(args.runs):
            sc.setJobGroup(measure_group, f"{args.mode} lần đo {run + 1}")
            result = workload(args.mode, items, orders, products, hot, args.salt_buckets)
            t0 = time.perf_counter()
            result.write.format("noop").mode("overwrite").save()
            durations.append(time.perf_counter() - t0)
        sc.setJobGroup("checksum", "Đối chiếu kết quả giữa các mode (không tính vào benchmark)")
        rows = result.count()
        checksum = result.agg(F.sum("revenue").cast("decimal(38,0)").alias("r"), F.sum("lines").alias("l")).first()
        record = {"mode": args.mode, "skew_key": "shipping_city", "key_distribution": distribution,
                  "seconds_best": round(min(durations), 2),
                  "seconds_all": [round(d, 2) for d in durations], "result_rows": rows,
                  "revenue_checksum": str(checksum["r"]), "lines_checksum": checksum["l"],
                  "shuffle_partitions": args.partitions, "hot_keys": hot, "salt_buckets": args.salt_buckets,
                  "finished_at": datetime.now(timezone.utc).isoformat(), **stage_metrics(spark, measure_group)}
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        with (out / "bench_results.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        print(json.dumps(record, indent=2, ensure_ascii=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
