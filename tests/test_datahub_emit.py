"""Kiểm thử phần logic DataHub không cần GMS: ánh xạ check -> bảng, lineage, và hành vi của validate_zone."""
import io
import json
import os
import unittest
from contextlib import redirect_stdout
from unittest import mock

from spark_jobs import datahub_emit as de
from spark_jobs import validate_zone as vz

SILVER = ["stg_customer_changes", "stg_customer_history", "stg_customers", "stg_order_items", "stg_orders",
          "stg_payments", "stg_products"]


class CheckMappingTests(unittest.TestCase):
    def test_silver_prefixes_pick_longest_table(self):
        cases = {
            "orders_items_amount": "stg_orders",            # "orders_" thắng "order_items"
            "order_items_conflicting_retry": "stg_order_items",
            "items_order_fk": "stg_order_items",            # bí danh items
            "changes_customer_fk": "stg_customer_changes",
            "customer_history_baseline": "stg_customer_history",
            "history_one_current": "stg_customer_history",
            "customers_row_rules": "stg_customers",
            "stg_orders tồn tại và rows > 0": "stg_orders",
        }
        for name, table in cases.items():
            self.assertEqual(de.table_for_check("silver", name, SILVER), table, name)

    def test_gold_aliases_and_zone_level_checks(self):
        self.assertEqual(de.table_for_check("gold", "fact_items_orphan_product_sk", vz.GOLD_TABLES), "fact_order_items")
        self.assertEqual(de.table_for_check("gold", "fact_payments_duplicate_sk", vz.GOLD_TABLES),
                         "fact_payment_attempts")
        self.assertEqual(de.table_for_check("gold", "fact_orders_orphan_date_sk", vz.GOLD_TABLES), "fact_orders")
        self.assertIsNone(de.table_for_check("gold", "report.passed == true", vz.GOLD_TABLES))
        self.assertIsNone(de.table_for_check("gold", "fact_orderszzz", ["fact_orders"]))

    def test_collect_checks_keeps_failures_and_sources(self):
        results = [{"check": "report.passed == true", "ok": True, "detail": ""},
                   {"check": "fact_orders tồn tại và rows > 0", "ok": False, "detail": 0}]
        report = {"quality_checks": [{"check": "fact_items_duplicate_sk", "passed": False, "bad_rows": 3}]}
        checks = de.collect_checks("gold", results, report, vz.GOLD_TABLES)
        self.assertEqual(checks[0], ("validate: report.passed == true", True, "", None))
        self.assertEqual(checks[1][1:], (False, 0, "fact_orders"))
        self.assertEqual(checks[2], ("job: fact_items_duplicate_sk", False, 3, "fact_order_items"))


class LineageTests(unittest.TestCase):
    def test_every_published_table_has_upstreams(self):
        for table in SILVER:
            self.assertTrue(de.upstreams_of("silver", table), table)
        for table in vz.GOLD_TABLES:
            self.assertTrue(de.upstreams_of("gold", table), table)
        for table in de.SOURCE_TABLES:
            self.assertEqual(de.upstreams_of("bronze", table), [(de.SOURCE_BUCKET, table)])
        self.assertEqual(de.upstreams_of("feat", "feat_customer_orders_90d"), de.FEAT_UPSTREAMS)

    def test_upstreams_point_to_known_tables(self):
        known = ({("bronze", t) for t in de.SOURCE_TABLES} | {(de.SOURCE_BUCKET, t) for t in de.SOURCE_TABLES}
                 | {("silver", t) for t in SILVER} | {("gold", t) for t in vz.GOLD_TABLES})
        for (bucket, table), ups in de.UPSTREAMS.items():
            for up in ups:
                self.assertIn(up, known, f"{bucket}/{table} <- {up}")
                self.assertNotEqual(up, (bucket, table))

    def test_zone_tables_and_prefixes(self):
        report = {"tables": {"b": {"path": "s3a://gold/v/_runs/r/tables/b"}, "a": {"path": "s3a://gold/x/"}}}
        self.assertEqual(de.zone_tables("gold", report, 90), ["a", "b"])
        self.assertEqual(de.zone_tables("feat", {}, 30), ["feat_customer_orders_30d"])
        self.assertEqual(de.table_prefix("gold", "v", "b", report), "v/_runs/r/tables/b/")
        self.assertEqual(de.table_prefix("bronze", "smoke_v1", "orders", {}), "smoke_v1/source_files/orders/")


class ValidateZoneDataHubTests(unittest.TestCase):
    def run_main(self, env, emit=None, ok=True):
        def fake_validate(zone, endpoint, version, bucket, window_days, context=None):
            context.update(store="store", marker={}, report={"run_id": "r"})
            return [{"check": "c", "ok": ok, "detail": ""}]

        argv = ["validate_zone", "--zone", "gold", "--version", "v1"]
        patches = [mock.patch.object(vz, "validate", fake_validate), mock.patch("sys.argv", argv),
                   mock.patch.dict(os.environ, env, clear=False)]
        if emit is not None:
            patches.append(mock.patch.object(de, "emit_zone", emit))
        out = io.StringIO()
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        with redirect_stdout(out):
            code = vz.main()
        return code, json.loads(out.getvalue())

    def test_no_gms_means_no_datahub_call(self):
        emit = mock.Mock()
        code, summary = self.run_main({"DATAHUB_GMS_URL": ""}, emit)
        self.assertEqual(code, 0)
        self.assertNotIn("datahub", summary)
        emit.assert_not_called()

    def test_emits_even_when_validation_fails(self):
        emit = mock.Mock(return_value=12)
        code, summary = self.run_main({"DATAHUB_GMS_URL": "http://gms:8080"}, emit, ok=False)
        self.assertEqual(code, 1)
        self.assertEqual(summary["datahub"]["emitted_aspects"], 12)
        emit.assert_called_once()

    def test_datahub_error_fails_task(self):
        emit = mock.Mock(side_effect=ConnectionError("down"))
        code, summary = self.run_main({"DATAHUB_GMS_URL": "http://gms:8080"}, emit)
        self.assertEqual(code, 2)
        self.assertIn("ConnectionError: down", summary["datahub"]["error"])


if __name__ == "__main__":
    unittest.main()
