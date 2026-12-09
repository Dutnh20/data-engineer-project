"""Novel idea 1: bảng Apache Iceberg trên MinIO cho Gold (xem docs/novel_ideas.md).

Gold hiện là Parquet thuần: không có ACID, time travel hay compaction tích hợp (lakehouse_compact.py phải tự dựng bố cục).
Job này chép Gold đã công bố sang hai bảng Iceberg (catalog Hadoop `lake`, mặc định s3a://<bucket>/_iceberg) rồi chứng minh:
  1. fact_orders: hidden partitioning theo days(order_ts), ghi thành nhiều micro-batch (nhiều file nhỏ),
     rồi rewrite_data_files (sort z-order) gom file; số dòng, tổng tiền và kết quả truy vấn không đổi.
  2. dim_customer: MERGE INTO áp một đợt đổi segment kiểu SCD2 (đóng phiên bản cũ + thêm phiên bản mới) trong MỘT commit.
  3. Time travel: đọc lại bảng ở snapshot cũ bằng VERSION AS OF.
Kết quả: <out>/iceberg_report.json; thoát mã 1 nếu một kiểm tra hỏng. Mỗi lần chạy xóa và tạo lại hai bảng.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.snapshot_store import S3Store, read_published

CATALOG = "lake"
NS = f"{CATALOG}.gold"


def make_spark(endpoint, warehouse):
    """SparkSession có S3A tới MinIO và catalog Iceberg `lake` kiểu hadoop đặt tại warehouse."""
    # shortcut: catalog Hadoop cần rename nguyên tử mà S3 không có, nên chỉ an toàn khi một writer; nhiều writer thì dùng REST/JDBC catalog.
    b = (SparkSession.builder.appName("EDAI-LAKEHOUSE-ICEBERG")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
         .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
         .config(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)
         .config("spark.hadoop.fs.s3a.endpoint", endpoint)
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https://")).lower())
         .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                 "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"))
    eventlog = os.getenv("SPARK_EVENTLOG_DIR")
    if eventlog:
        b = b.config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", eventlog)
    return b.getOrCreate()


def totals(df):
    """Số dòng và tổng total_amount."""
    r = df.agg(F.count("*").alias("n"), F.sum("total_amount").alias("s")).first()
    return {"rows": r["n"], "sum": r["s"]}


def file_stats(spark, table):
    """Số data file và kích thước, đọc từ metadata table <table>.files của Iceberg."""
    r = spark.sql(f"SELECT COUNT(*) n, COALESCE(SUM(file_size_in_bytes), 0) b FROM {table}.files").first()
    return {"files": r["n"], "total_bytes": r["b"], "avg_file_bytes": r["b"] // r["n"] if r["n"] else 0}


def snapshots(spark, table):
    """Lịch sử commit của bảng (metadata table <table>.snapshots)."""
    rows = spark.sql(f"SELECT committed_at, snapshot_id, operation, summary FROM {table}.snapshots ORDER BY committed_at").collect()
    return [{"committed_at": r["committed_at"], "snapshot_id": r["snapshot_id"], "operation": r["operation"],
             "added_records": r["summary"].get("added-records"), "deleted_records": r["summary"].get("deleted-records"),
             "total_records": r["summary"].get("total-records"), "total_data_files": r["summary"].get("total-data-files")}
            for r in rows]


def best_time(fn, runs):
    """(thời gian tốt nhất tính bằng giây, kết quả lần cuối)."""
    durations, result = [], None
    for _ in range(runs):
        t0 = time.perf_counter()
        result = fn()
        durations.append(time.perf_counter() - t0)
    return round(min(durations), 3), result


def fact_orders_demo(spark, source_path, batches, runs, checks):
    """fact_orders: append nhiều micro-batch, đo, compaction z-order, đo lại, time travel về batch đầu."""
    fact = f"{NS}.fact_orders"
    src = spark.read.parquet(source_path)
    expected = totals(src)
    batch_of = F.pmod(F.col("order_id"), F.lit(batches))
    for i in range(batches):
        writer = src.filter(batch_of == i).writeTo(fact)
        if i == 0:
            writer.using("iceberg").partitionedBy(F.days("order_ts")).create()
        else:
            writer.append()
    first_batch_rows = src.filter(batch_of == 0).count()

    day = src.groupBy(F.to_date("order_ts").alias("d")).count().orderBy(F.desc("count"), "d").first()["d"]
    lo = datetime(day.year, day.month, day.day)

    def day_query():
        """Số dòng và tổng tiền của một ngày trên bảng Iceberg."""
        # Lọc trực tiếp trên order_ts: Iceberg tự bỏ các partition ngày khác (hidden partitioning, không cần cột order_date).
        return totals(spark.table(fact).filter((F.col("order_ts") >= F.lit(lo)) & (F.col("order_ts") < F.lit(lo + timedelta(days=1)))))

    def measure():
        """Số file, kích thước và thời gian quét toàn bảng / lọc một ngày của fact_orders lúc gọi."""
        full_s, full = best_time(lambda: totals(spark.table(fact)), runs)
        day_s, day_result = best_time(day_query, runs)
        return {**file_stats(spark, fact), "full_scan_seconds": full_s, "day_filter_seconds": day_s,
                "full": full, "day": day_result}

    before = measure()
    rewrite = spark.sql(f"CALL {CATALOG}.system.rewrite_data_files(table => 'gold.fact_orders', strategy => 'sort', "
                        "sort_order => 'zorder(customer_sk, shipping_city)', options => map('rewrite-all', 'true'))").first().asDict()
    after = measure()
    history = snapshots(spark, fact)
    travel = spark.sql(f"SELECT COUNT(*) n FROM {fact} VERSION AS OF {history[0]['snapshot_id']}").first()["n"]

    checks["fact_iceberg_matches_gold_parquet"] = before["full"] == expected
    checks["compaction_keeps_rows_and_sum"] = after["full"] == before["full"]
    checks["compaction_keeps_day_query_result"] = after["day"] == before["day"]
    checks["compaction_reduces_files"] = after["files"] < before["files"]
    checks["time_travel_fact_sees_first_batch_only"] = travel == first_batch_rows
    return {"table": fact, "partition_spec": "days(order_ts)", "micro_batches": batches, "day_filter": str(day),
            "before_compaction": before, "rewrite_data_files": rewrite, "after_compaction": after,
            "time_travel": {"snapshot_id": history[0]["snapshot_id"], "rows": travel, "expected_rows": first_batch_rows},
            "snapshots": history}


def dim_customer_demo(spark, source_path, n_changes, run_id, checks):
    """dim_customer: MERGE INTO SCD2 cho một đợt đổi segment, rồi time travel về trước MERGE."""
    dim = f"{NS}.dim_customer"
    spark.read.parquet(source_path).writeTo(dim).using("iceberg").create()
    base = spark.table(dim)
    cols = base.columns
    rows_before = base.count()
    snap_before = snapshots(spark, dim)[-1]["snapshot_id"]
    change_ts = base.agg(F.max("valid_from_ts")).first()[0] + timedelta(days=1)

    changes = (base.filter("is_current").orderBy("customer_id").limit(n_changes)
               .withColumn("segment", F.when(F.col("segment") == "loyal", "standard").otherwise("loyal"))
               .withColumn("valid_from_ts", F.lit(change_ts))
               .withColumn("valid_to_ts", F.lit(None).cast("timestamp"))
               .withColumn("is_current", F.lit(True))
               .withColumn("customer_sk", F.sha2(F.concat_ws(":", F.lit("iceberg_demo"), F.col("customer_id").cast("string"),
                                                             F.unix_micros("valid_from_ts").cast("string")), 256))
               .withColumn("_pipeline_run_id", F.lit(run_id))
               .withColumn("_ingested_at", F.current_timestamp())
               .select(*cols)).cache()
    changes.createOrReplaceTempView("customer_changes")
    changed = sorted(r["customer_id"] for r in changes.select("customer_id").collect())

    # Mẫu SCD2 một lệnh: mỗi thay đổi xuất hiện 2 lần. Bản có merge_key khớp phiên bản hiện tại -> đóng nó lại;
    # bản merge_key NULL không bao giờ khớp -> chèn phiên bản mới. Cả hai nằm trong một commit nguyên tử.
    spark.sql(f"""
        MERGE INTO {dim} t
        USING (SELECT customer_id AS merge_key, * FROM customer_changes
               UNION ALL
               SELECT CAST(NULL AS BIGINT) AS merge_key, * FROM customer_changes) s
        ON t.customer_id = s.merge_key AND t.is_current
        WHEN MATCHED THEN UPDATE SET valid_to_ts = s.valid_from_ts, is_current = false
        WHEN NOT MATCHED AND s.merge_key IS NULL THEN INSERT ({", ".join(cols)}) VALUES ({", ".join("s." + c for c in cols)})
    """)

    now = spark.table(dim)
    history = snapshots(spark, dim)
    rows_after = now.count()
    per_customer = now.groupBy("customer_id").agg(F.sum(F.col("is_current").cast("int")).alias("current"))
    bad_current = per_customer.filter("current != 1").count()
    closed = now.filter(F.col("customer_id").isin(changed) & (F.col("valid_to_ts") == F.lit(change_ts))).count()
    travel = spark.sql(f"SELECT COUNT(*) n FROM {dim} VERSION AS OF {snap_before}").first()["n"]

    def versions(df):
        """Các phiên bản SCD2 của khách đầu tiên bị đổi segment, theo thứ tự thời gian."""
        return [r.asDict() for r in df.filter(F.col("customer_id") == changed[0]).orderBy("valid_from_ts")
                .select("segment", "valid_from_ts", "valid_to_ts", "is_current").collect()]

    checks["merge_is_one_commit"] = len(history) == 2
    checks["merge_adds_one_version_per_change"] = rows_after == rows_before + len(changed)
    checks["one_current_version_per_customer"] = bad_current == 0
    checks["old_versions_closed_at_change_ts"] = closed == len(changed)
    checks["time_travel_dim_before_merge"] = travel == rows_before
    return {"table": dim, "changed_customers": len(changed), "change_ts": change_ts,
            "rows_before_merge": rows_before, "rows_after_merge": rows_after,
            "time_travel": {"snapshot_id": snap_before, "rows": travel},
            "example_customer": {"customer_id": changed[0], "now": versions(now),
                                 "version_as_of_before_merge": versions(spark.sql(f"SELECT * FROM {dim} VERSION AS OF {snap_before}"))},
            "snapshots": history}


def main():
    """CLI: dựng hai bảng Iceberg từ Gold đã công bố, chạy các bước demo, ghi iceberg_report.json."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-version", required=True)
    parser.add_argument("--gold-bucket", default="gold")
    parser.add_argument("--warehouse", help="Warehouse của catalog Iceberg (mặc định s3a://<bucket>/_iceberg)")
    parser.add_argument("--batches", type=int, default=10, help="Số micro-batch append vào fact_orders")
    parser.add_argument("--changes", type=int, default=50, help="Số khách đổi segment trong đợt MERGE SCD2")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT_URL"))
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    if min(args.batches, args.changes, args.runs) < 1:
        parser.error("--batches, --changes, --runs phải >= 1")
    if not args.endpoint:
        parser.error("cần --endpoint hoặc biến S3_ENDPOINT_URL")

    _, gold = read_published(S3Store(args.endpoint, args.gold_bucket), args.gold_version)
    warehouse = args.warehouse or f"s3a://{args.gold_bucket}/_iceberg"
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    spark = make_spark(args.endpoint, warehouse)
    spark.sparkContext.setLogLevel("WARN")
    checks = {}
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
        for table in ("fact_orders", "dim_customer"):
            spark.sql(f"DROP TABLE IF EXISTS {NS}.{table} PURGE")
        report = {"gold_version": args.gold_version, "gold_run_id": gold["run_id"], "warehouse": warehouse, "run_id": run_id,
                  "fact_orders": fact_orders_demo(spark, gold["tables"]["fact_orders"]["path"], args.batches, args.runs, checks),
                  "dim_customer": dim_customer_demo(spark, gold["tables"]["dim_customer"]["path"], args.changes, run_id, checks)}
        for table in ("fact_orders", "dim_customer"):
            spark.sql(f"SELECT committed_at, snapshot_id, operation, summary['added-records'] added, "
                      f"summary['deleted-records'] deleted, summary['total-records'] total, summary['total-data-files'] files "
                      f"FROM {NS}.{table}.snapshots ORDER BY committed_at").show(truncate=False)
    finally:
        spark.stop()
    report["checks"] = checks
    report["passed"] = all(checks.values())
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    text = json.dumps(report, indent=2, ensure_ascii=False, default=str)
    (out / "iceberg_report.json").write_text(text, encoding="utf-8")
    print(text)
    if not report["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
