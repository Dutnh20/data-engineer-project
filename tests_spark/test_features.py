"""Kiểm thử logic feature offline (point-in-time, cửa sổ 90 ngày) bằng Spark local, không cần MinIO."""
import json
import sys
import unittest
from argparse import Namespace
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession  # noqa: E402

from spark_jobs.feat_customer_orders import (build_feat_customer_orders, default_as_of,  # noqa: E402
                                              feature_names, parse_as_of, quality_checks, reuse_existing,
                                              snapshot_times)
from spark_jobs.snapshot_store import digest  # noqa: E402


class FeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("feat-test")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        d = datetime
        cls.orders = cls.spark.createDataFrame([
            (1, d(2026, 1, 1), True, 100),     # ngoài cửa sổ 90 ngày của as_of 2026-06-01
            (1, d(2026, 4, 10), True, 200),
            (1, d(2026, 5, 20), False, 999),   # chưa hoàn tất: tính đơn, không tính tiền
            (2, d(2026, 6, 5), True, 50),      # SAU as_of: không được lọt vào feature (point-in-time)
        ], "customer_id long, order_ts timestamp, is_completed boolean, total_amount long")
        cls.customers = cls.spark.createDataFrame([(1,), (2,), (3,)], "customer_id long")
        cls.as_of = [d(2026, 6, 1)]
        cls.feat = build_feat_customer_orders(cls.spark, cls.orders, cls.customers, cls.as_of, 90,
                                              "gold_v2", "run1", d(2026, 6, 1, 1))
        cls.rows = {r["customer_id"]: r.asDict() for r in cls.feat.collect()}
        cls.n = feature_names(90)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_window_and_completed_logic(self):
        r = self.rows[1]
        self.assertEqual(r[self.n["orders"]], 2)
        self.assertEqual(r[self.n["completed"]], 1)
        self.assertEqual(r[self.n["spend"]], 200)
        self.assertEqual(r[self.n["aov"]], 200.0)
        self.assertEqual(r[self.n["recency"]], 12)   # 2026-05-20 -> 2026-06-01

    def test_point_in_time_no_future_leak(self):
        r = self.rows[2]
        self.assertEqual(r[self.n["orders"]], 0)
        self.assertIsNone(r[self.n["recency"]])

    def test_customer_without_orders_present(self):
        r = self.rows[3]
        self.assertEqual((r[self.n["orders"]], r[self.n["spend"]]), (0, 0))
        self.assertIsNone(r[self.n["aov"]])

    def test_event_timestamp_and_created(self):
        for r in self.rows.values():
            self.assertEqual(r["event_timestamp"], datetime(2026, 6, 1))
            self.assertIsNotNone(r["created"])

    def test_multiple_snapshots_and_quality(self):
        d = datetime
        two = build_feat_customer_orders(self.spark, self.orders, self.customers,
                                         [d(2026, 5, 31), d(2026, 6, 1)], 90, "gold_v2", "run1", d(2026, 6, 1))
        checks = quality_checks(two, 3, 2, 90)
        self.assertTrue(all(c["ok"] for c in checks), checks)

    def test_default_as_of(self):
        self.assertEqual(default_as_of(datetime(2026, 6, 5, 13, 0)), datetime(2026, 6, 6))
        # main() truyền ngày tính trong Spark (session UTC), không phải datetime của driver.
        self.assertEqual(default_as_of(date(2026, 6, 5)), datetime(2026, 6, 6))

    def test_snapshot_times(self):
        last = datetime(2026, 6, 1)
        self.assertEqual(snapshot_times(last, 1), [last])
        self.assertEqual(snapshot_times(last, 3), [datetime(2026, 5, 30), datetime(2026, 5, 31), last])
        self.assertEqual(snapshot_times(last, 3, 7), [datetime(2026, 5, 18), datetime(2026, 5, 25), last])

    def test_parse_as_of_normalizes_to_utc(self):
        """--as-of có múi giờ được đổi về UTC; không có múi giờ thì hiểu là UTC."""
        self.assertEqual(parse_as_of("2026-06-01T00:00:00Z"), datetime(2026, 6, 1))
        self.assertEqual(parse_as_of("2026-06-01T07:00:00+07:00"), datetime(2026, 6, 1))
        self.assertEqual(parse_as_of("2026-06-01"), datetime(2026, 6, 1))

    def test_reuse_requires_the_same_snapshots(self):
        """Chạy lại feat-version đã công bố: chỉ tái dùng khi tham số cho đúng các mốc as_of đã công bố."""
        class Store:
            def __init__(self, as_of):
                report = json.dumps({"passed": True, "as_of": as_of}).encode()
                marker = {"run_id": "r1", "gold_version": "g", "window_days": 90, "report_key": "report",
                          "report_sha256": digest(report)}
                self.objects = {"marker": json.dumps(marker).encode(), "report": report}

            def read(self, key):
                return self.objects.get(key)

        def reuse(as_of, snapshots, step, last=None):
            args = Namespace(gold_version="g", window_days=90, snapshots=snapshots, snapshot_step_days=step, as_of=last)
            return reuse_existing(Store(as_of), "marker", args)["run_id"]

        one, daily = ["2025-01-02T00:00:00"], ["2025-01-01T00:00:00", "2025-01-02T00:00:00"]
        self.assertEqual(reuse(one, 1, 1), "r1")
        self.assertEqual(reuse(one, 1, 7), "r1")  # một snapshot thì khoảng cách không có nghĩa
        self.assertEqual(reuse(daily, 2, 1, "2025-01-02T07:00:00+07:00"), "r1")
        for published, snapshots, step, last in [(one, 36, 7, None), (daily, 2, 7, None), (daily, 1, 1, None),
                                                 (one, 1, 1, "2025-01-03")]:
            with self.subTest(snapshots=snapshots, step=step, last=last), self.assertRaises(ValueError):
                reuse(published, snapshots, step, last)


if __name__ == "__main__":
    unittest.main()
