"""Minh họa duplicate offline ở `order_items` (khoảng 2% bản gửi lại) và cách DP2 khử trùng.

So sánh trên cùng thư mục Parquet order_items, dùng đúng hàm của DP2 (`spark_jobs/silver_transforms.py`):
  baseline  sum(line_amount) trên dữ liệu thô       -> tổng tiền phình vì bản gửi lại được cộng hai lần
  dp2       deduplicate_items rồi monetary_sum      -> row_number theo order_item_id, giữ created_ts mới nhất
Chạy trong image Spark: spark-submit /opt/app/scripts/demo_duplicates.py --items-dir <thư mục Parquet order_items>.
"""
import argparse
import json
import os
import sys

from pyspark.sql import SparkSession

sys.path.insert(0, "/opt/app")
sys.path.insert(0, ".")


def main():
    """Đếm bản trùng, so tổng tiền trước và sau khử trùng, in báo cáo JSON."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--items-dir", required=True, help="Thư mục chứa các file Parquet order_items")
    args = parser.parse_args()
    from spark_jobs.silver_transforms import deduplicate_items, monetary_sum, read_bronze
    builder = SparkSession.builder.master("local[2]").appName("EDAI-demo-duplicates").config("spark.ui.enabled", "false")
    eventlog = os.getenv("SPARK_EVENTLOG_DIR")
    if eventlog:  # xem lại plan baseline và dp2 trên Spark History Server
        builder = builder.config("spark.eventLog.enabled", "true").config("spark.eventLog.dir", eventlog)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext
    raw = read_bronze(spark, "order_items", [args.items_dir.rstrip("/") + "/*.parquet"], "demo", "demo",
                      "1970-01-01 00:00:00")

    sc.setJobDescription("duplicates: baseline (no dedup)")
    raw_rows, raw_amount = raw.count(), monetary_sum(raw, "line_amount")
    sc.setJobDescription("duplicates: distinct order_item_id")
    distinct_ids = raw.select("order_item_id").distinct().count()
    sc.setJobDescription("duplicates: dp2 deduplicate_items")
    clean = deduplicate_items(raw)
    clean_rows, clean_amount = clean.count(), monetary_sum(clean, "line_amount")

    report = {
        "baseline": {"rows": raw_rows, "line_amount_vnd": raw_amount},
        "dp2": {"rows": clean_rows, "line_amount_vnd": clean_amount},
        "duplicate_rows": raw_rows - distinct_ids,
        "duplicate_fraction_of_raw_rows": round((raw_rows - distinct_ids) / raw_rows, 5),
        "overcount_vnd": raw_amount - clean_amount,
        "dp2_rows_equal_distinct_ids": clean_rows == distinct_ids,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
