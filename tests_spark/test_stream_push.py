"""Kiểm thử T20: gom clickstream theo cửa sổ trượt 1 giờ và chọn cửa sổ cần push lên Feast.

Chạy: spark-submit --master local[2] tests_spark/test_stream_push.py
"""
import os
import unittest
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.stream_features_push import FEATURES, aggregate, checkpoint_for, payload, push_rows, validate_mode

NOW = datetime(2026, 12, 16, 10, 4, 30, tzinfo=timezone.utc)


def new_spark():
    """SparkSession cục bộ, session timezone UTC giống job."""
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    return (SparkSession.builder.master("local[2]").appName("EDAI-stream-push-tests")
            .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


class StreamPushTests(unittest.TestCase):
    """Khách 1 hoạt động trong cửa sổ đang mở, khách 2 có một sự kiện cũ, một sự kiện không có khách."""

    @classmethod
    def setUpClass(cls):
        """Dựng sự kiện như sau bước parse của DP4 rồi gom và lọc với now = 10:04:30."""
        cls.spark = new_spark()
        events = [(1, 1, "view", "10:01"), (1, 2, "view", "10:02"), (1, 1, "cart", "10:03"),
                  (1, 1, "order_placed", "10:04"), (2, 3, "view", "09:00"), (None, 4, "view", "10:01")]
        df = cls.spark.createDataFrame([(c, p, t, f"2026-12-16 {hm}:00") for c, p, t, hm in events],
                                       "customer_id long, product_id long, event_type string, ts string")
        windows = aggregate(df.withColumn("event_ts", F.to_timestamp("ts")))
        cls.rows = [r.asDict() for r in push_rows(windows, NOW).collect()]

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_open_window_counts_last_hour(self):
        """Chỉ cửa sổ đang mở (kết thúc 10:05) của khách 1 được push, đếm đúng từng loại sự kiện."""
        mine = [r for r in self.rows if r["customer_id"] == 1]
        self.assertEqual(mine, [{"customer_id": 1, "event_timestamp": "2026-12-16T10:05:00Z", "views_1h": 2,
                                 "add_to_cart_1h": 1, "checkouts_1h": 1, "distinct_products_1h": 2}])

    def test_closed_windows_are_pushed_future_windows_are_not(self):
        """Sự kiện 09:00 nằm trong 12 cửa sổ kết thúc 09:05..10:00, đều đã đóng nên đều được push."""
        ends = sorted(r["event_timestamp"] for r in self.rows if r["customer_id"] == 2)
        self.assertEqual(len(ends), 12)
        self.assertEqual((ends[0], ends[-1]), ("2026-12-16T09:05:00Z", "2026-12-16T10:00:00Z"))

    def test_event_without_customer_is_dropped(self):
        self.assertNotIn(None, {r["customer_id"] for r in self.rows})

    def test_no_silent_reset_or_mixed_checkpoint_modes(self):
        combined = "online_and_offline"
        paths = {checkpoint_for(combined)}
        validate_mode(combined, paths.__contains__)
        for mode in ("online", "offline"):
            with self.assertRaises(RuntimeError):
                validate_mode(mode, paths.__contains__)
            paths.update([checkpoint_for(mode), checkpoint_for(mode) + "/_FORK_COMPLETE"])
            validate_mode(mode, paths.__contains__)
        with self.assertRaises(RuntimeError):
            validate_mode(combined, paths.__contains__)

    def test_independent_feast_sinks(self):
        targets = ("online", "offline", "online_and_offline")
        self.assertEqual(len({checkpoint_for(t) for t in targets}), 3)
        self.assertEqual(checkpoint_for(targets[-1]), "s3a://silver/_streaming/feature_push_v1/_checkpoint")
        for target in targets:
            self.assertEqual(payload(self.rows, NOW.isoformat(), target)["to"], target)

    def test_payload_column_order_matches_offline_file(self):
        """Dask offline store từ chối bảng lệch thứ tự cột so với file do init_offline.py tạo."""
        body = payload(self.rows[:1], "2026-12-16T10:04:30+00:00")
        self.assertEqual(list(body["df"]), ["customer_id", "event_timestamp", "created", *FEATURES])
        self.assertEqual((body["push_source_name"], body["to"]), ("clickstream_push", "online_and_offline"))
        self.assertEqual(body["df"]["created"], ["2026-12-16T10:04:30+00:00"])


if __name__ == "__main__":
    unittest.main()
