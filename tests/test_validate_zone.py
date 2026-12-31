"""Kiểm thử validator zone với store giả (không cần MinIO)."""
import json
import unittest
from unittest import mock

from spark_jobs import validate_zone as vz
from spark_jobs.snapshot_store import digest, encode_json


INVENTORY = [{"key": "v1/_runs/r1/tables/fact_orders/part-0.parquet", "bytes": 10, "etag": "e"}]


class FakeStore:
    """Metadata trong memory; listing trả về inventory giả lập của bucket."""

    objects = {}
    listings = {}

    def __init__(self, endpoint, bucket):
        """Ghi nhớ bucket được validator chọn."""
        self.bucket = bucket

    def read(self, key):
        """Đọc control file, None nếu không có."""
        return self.objects.get((self.bucket, key))

    def listing(self, prefix):
        """Inventory giả lập theo (bucket, prefix)."""
        return self.listings.get((self.bucket, prefix), [])


def publish(bucket, marker_key, marker, report, report_key=None):
    """Ghi report + marker giống job Spark; report mặc định nằm trong prefix của version."""
    data = encode_json(report)
    report_key = report_key or marker_key.rsplit("/", 1)[0] + "/_runs/r/report.json"
    marker = dict(marker, report_key=report_key, report_sha256=digest(data))
    FakeStore.objects[(bucket, report_key)] = data
    FakeStore.objects[(bucket, marker_key)] = encode_json(marker)


def gold_report(tables, **extra):
    """Report Gold hợp lệ tối thiểu: đủ bảng, quality check passed, có inventory."""
    return {"passed": True, "run_id": "r1", "tables": tables,
            "quality_checks": [{"check": "x", "passed": True}], "output_inventory": INVENTORY, **extra}


class ValidateZoneTests(unittest.TestCase):
    def setUp(self):
        FakeStore.objects = {}
        FakeStore.listings = {("gold", "v1/_runs/r1/tables/"): list(INVENTORY)}
        patcher = mock.patch.object(vz, "S3Store", FakeStore)
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_zone(self, zone, version, bucket):
        results = vz.validate(zone, "http://x", version, bucket, 90)
        return all(r["ok"] for r in results), results

    def test_gold_passes_and_missing_table_fails(self):
        tables = {t: {"rows": 5, "path": "p"} for t in vz.GOLD_TABLES}
        publish("gold", "v1/_SUCCESS.json", {"run_id": "r1"}, gold_report(tables))
        self.assertTrue(self.run_zone("gold", "v1", "gold")[0])
        del tables["fact_orders"]
        publish("gold", "v1/_SUCCESS.json", {"run_id": "r1"}, gold_report(tables))
        ok, results = self.run_zone("gold", "v1", "gold")
        self.assertFalse(ok)
        self.assertTrue(any("fact_orders" in r["check"] and not r["ok"] for r in results))

    def test_gold_failed_quality_check_fails(self):
        tables = {t: {"rows": 5, "path": "p"} for t in vz.GOLD_TABLES}
        publish("gold", "v1/_SUCCESS.json", {"run_id": "r1"},
                gold_report(tables, quality_checks=[{"check": "fk", "passed": False}]))
        ok, results = self.run_zone("gold", "v1", "gold")
        self.assertFalse(ok)
        self.assertTrue(any("quality check" in r["check"] and not r["ok"] for r in results))

    def test_gold_changed_files_fail(self):
        tables = {t: {"rows": 5, "path": "p"} for t in vz.GOLD_TABLES}
        publish("gold", "v1/_SUCCESS.json", {"run_id": "r1"}, gold_report(tables))
        FakeStore.listings[("gold", "v1/_runs/r1/tables/")] = [dict(INVENTORY[0], etag="changed")]
        ok, results = self.run_zone("gold", "v1", "gold")
        self.assertFalse(ok)
        failure = next(r for r in results if "không bị thay đổi" in r["check"])
        self.assertFalse(failure["ok"])
        self.assertIn(INVENTORY[0]["key"], failure["detail"])
        self.assertIn("etag", failure["detail"])

    def test_report_outside_version_rejected(self):
        tables = {t: {"rows": 5, "path": "p"} for t in vz.GOLD_TABLES}
        publish("gold", "v1/_SUCCESS.json", {"run_id": "r1"}, gold_report(tables), report_key="other/report.json")
        ok, results = self.run_zone("gold", "v1", "gold")
        self.assertFalse(ok)
        self.assertEqual(len(results), 1)

    def test_bronze_file_count_mismatch_fails(self):
        publish("bronze", "b1/_SUCCESS.json", {"run_id": "r", "verified_files": 38},
                {"passed": True, "run_id": "r", "expected_files": 39})
        self.assertFalse(self.run_zone("bronze", "b1", "bronze")[0])

    def test_feat_requires_event_timestamp_and_created(self):
        report = {"passed": True, "run_id": "r", "rows": 10, "checks": [{"check": "x", "ok": True}],
                  "columns": ["customer_id", "event_timestamp", "created"]}
        publish("gold", "_features/f1/_SUCCESS.json", {"run_id": "r", "tables": {"feat_customer_orders_90d": "p"}}, report)
        self.assertTrue(self.run_zone("feat", "f1", "gold")[0])
        report["columns"] = ["customer_id"]
        publish("gold", "_features/f1/_SUCCESS.json", {"run_id": "r", "tables": {"feat_customer_orders_90d": "p"}}, report)
        self.assertFalse(self.run_zone("feat", "f1", "gold")[0])

    def test_missing_marker_reported_not_raised(self):
        ok, results = self.run_zone("silver", "none", "silver")
        self.assertFalse(ok)
        self.assertEqual(len(results), 1)


if __name__ == "__main__":
    unittest.main()
