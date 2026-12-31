"""Meaningful small-run checks; mocked transports do not claim live Kafka/MinIO QA."""

from collections import Counter, defaultdict
from dataclasses import replace
from datetime import datetime, timedelta
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
import threading
import unittest
from unittest.mock import patch

from botocore.exceptions import ClientError
import duckdb
import pyarrow.parquet as pq

from edai_generator.common import dump_json, sha256_file
from edai_generator.config import Config, load_config
from edai_generator.model import customer, duplicate_copy_due, make_order, product
from edai_generator.offline import generate
from edai_generator.storage import upload_run
from edai_generator.streaming import plan_stream, produce_stream, rebase_event
from edai_generator.validate import id_ranges, validate_run


class FakeS3:
    """In-memory S3 surface for uploader control-flow checks only."""

    def __init__(self):
        """Start with no bucket or objects."""
        self.exists = False
        self.objects = {}
        self.writes = []

    def missing(self):
        """Return a normal S3 not-found error."""
        return ClientError({"Error": {"Code": "404", "Message": "missing"}}, "HeadObject")

    def head_bucket(self, **kwargs):
        """Report bucket presence."""
        if not self.exists:
            raise self.missing()
        return {}

    def create_bucket(self, **kwargs):
        """Create the fake bucket."""
        self.exists = True
        return {}

    def head_object(self, Bucket, Key):
        """Expose object size and user metadata."""
        if Key not in self.objects:
            raise self.missing()
        body, meta = self.objects[Key]
        return {"ContentLength": len(body), "Metadata": meta}

    def get_object(self, Bucket, Key):
        """Read a fresh stream for an existing object."""
        if Key not in self.objects:
            raise self.missing()
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def list_objects_v2(self, Bucket, Prefix, MaxKeys):
        """List keys under a prefix; like S3, no Contents when nothing matches."""
        keys = sorted(k for k in self.objects if k.startswith(Prefix))[:MaxKeys]
        return {"Contents": [{"Key": k} for k in keys]} if keys else {}

    def upload_file(self, Filename, Bucket, Key, ExtraArgs=None, Config=None):
        """Store uploaded bytes and metadata."""
        self.objects[Key] = (Path(Filename).read_bytes(), (ExtraArgs or {}).get("Metadata", {}))
        self.writes.append(Key)

    def put_object(self, Bucket, Key, Body, **kwargs):
        """Store a ready marker after file uploads."""
        if kwargs.get("IfNoneMatch") == "*" and Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Key] = (Body, {})
        self.writes.append(Key)


class FakeMessage:
    """Minimal delivery callback message."""

    def __init__(self, topic):
        """Retain the acknowledged topic."""
        self.name = topic

    def topic(self):
        """Return the acknowledged topic."""
        return self.name


class FakeProducer:
    """Exercise success/failure callbacks without claiming a Kafka connection."""

    def __init__(self, fail=False):
        """Configure a successful or failing fake delivery."""
        self.pending = []
        self.records = []
        self.fail = fail

    def produce(self, topic, key, value, on_delivery, headers):
        """Queue a delivery callback, as a real asynchronous producer does."""
        self.records.append((topic, key, value))
        self.pending.append((on_delivery, topic))

    def poll(self, timeout):
        """Serve queued callbacks."""
        while self.pending:
            callback, topic = self.pending.pop(0)
            callback("simulated delivery failure" if self.fail else None, FakeMessage(topic))

    def flush(self, timeout):
        """Complete queued fake deliveries."""
        self.poll(0)
        return 0


class GeneratorTests(unittest.TestCase):
    """Check business relationships, recovery, measured targets and stream faults."""

    @classmethod
    def setUpClass(cls):
        """Generate one small, fully synthetic source shared by read-only tests."""
        cls.temp = tempfile.TemporaryDirectory(prefix="edai-tests-")
        cls.base = Path(cls.temp.name)
        cls.cfg = Config(customers=200, products=100, orders=800,
                         batch_orders=100, dimension_batch=100,
                         schema_change_after_order=400, min_free_gb=0)
        cls.root = cls.base / "source"
        generate(cls.cfg, cls.root)
        cls.plan = plan_stream(cls.root, n_orders=600)

    @classmethod
    def tearDownClass(cls):
        """Remove only the temporary test data."""
        cls.temp.cleanup()

    def test_independent_business_validation(self):
        """Check FK domains, amounts, key cardinality and physical schema evolution."""
        report = validate_run(self.root, checksums=True)
        self.assertTrue(report["passed"], report["failures"])
        self.assertGreater(report["duplicate_amount_effect_vnd"]["overcount"], 0)
        self.assertLess(abs(report["duplicate_fraction_of_final_rows"] - 0.02), 1 / report["rows"]["order_items"])
        first = pq.ParquetFile(self.root / "source/offline/payments/part-000000000001.parquet")
        second = pq.ParquetFile(self.root / "source/offline/payments/part-000000000401.parquet")
        self.assertNotIn("failure_reason", first.schema_arrow.names)
        self.assertIn("failure_reason", second.schema_arrow.names)

    def test_order_dimensions_and_copy_counts(self):
        for order_id in range(1, 101):
            order, items, _ = make_order(order_id, self.cfg)
            self.assertEqual(order["shipping_city"], customer(order["customer_id"], self.cfg)["city"])
            for item in items:
                self.assertEqual(item["unit_price"], product(item["product_id"], self.cfg)["base_price"])
        for rate, expected in ((0.02, 20), (0.3, 420), (0.02, 20)):
            self.assertEqual(sum(duplicate_copy_due(i, rate) for i in range(1, 981)), expected)

    def test_validation_preserves_unrelated_files(self):
        folder = self.root / "_validation_tmp"
        folder.mkdir()
        marker = folder / "other-run"
        marker.touch()
        self.assertTrue(validate_run(self.root)["passed"])
        self.assertTrue(marker.exists())
        self.assertFalse(list(self.root.glob("_validation_tmp_*")))

    def test_locked_spill_file_keeps_the_report(self):
        """Windows cannot delete an open file; hours of validation must not be lost for that."""
        connect, held = duckdb.connect, []

        def connect_and_hold():
            held.append(next(self.root.glob("_validation_tmp_*")).joinpath("held").open("w"))
            return connect()

        try:
            with patch("edai_generator.validate.duckdb.connect", side_effect=connect_and_hold):
                self.assertTrue(validate_run(self.root)["passed"])
        finally:
            for handle in held:
                handle.close()
            for folder in self.root.glob("_validation_tmp_*"):
                shutil.rmtree(folder)

    def test_report_waits_for_a_reader_of_the_old_file(self):
        """Windows refuses to replace a file another process has open; a short read must not lose the report."""
        path = self.base / "report.json"
        dump_json(path, {"run": 1})
        reader = path.open()
        release = threading.Timer(0.2, reader.close)
        release.start()
        try:
            dump_json(path, {"run": 2})
        finally:
            release.join()
        self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"run": 2})

    def test_cancelled_order_cannot_have_pending_payment(self):
        root = self.base / "bad_payment"
        def bad_payment(order_id, cfg):
            order, items, payments = make_order(order_id, cfg)
            if order["status"] == "cancelled" and order_id <= cfg.schema_change_after_order:
                payments[0]["status"] = "pending"
            return order, items, payments

        with patch("edai_generator.offline.make_order", side_effect=bad_payment):
            generate(self.cfg, root)
        self.assertEqual(validate_run(root, chunks=3)["failures"], ["payment_status_consistency"])

    def test_invalid_null_business_values(self):
        """Exercise SQL independently of the earlier Arrow nullability gate."""
        root = self.base / "nullable_business_fields"
        from edai_generator.schemas import schema_for

        def nullable(table, version=1):
            schema = schema_for(table, version)
            for name in ("quantity", "payment_ts", "created_ts", "effective_ts", "status"):
                if name in schema.names:
                    i = schema.get_field_index(name)
                    schema = schema.set(i, schema.field(i).with_nullable(True))
            return schema

        def corrupt(order_id, cfg):
            order, items, payments = make_order(order_id, cfg)
            if order_id == 2:
                items[0]["quantity"] = None
                payments[0]["payment_ts"] = None
                order["status"] = None
            return order, items, payments

        with patch("edai_generator.offline.schema_for", side_effect=nullable), \
                patch("edai_generator.validate.schema_for", side_effect=nullable), \
                patch("edai_generator.offline.make_order", side_effect=corrupt):
            generate(self.cfg, root)
            report = validate_run(root, chunks=3)
        self.assertTrue({"item_arithmetic", "payment_amount", "payment_status_consistency"}
                        <= set(report["failures"]), report["failures"])

    def test_key_range_chunks_give_same_checks(self):
        """Running the large GROUP BY checks per key range must not change any result."""
        for low, high, parts in ((1, 10, 3), (5, 5, 4), (1, 800, 16), (11, 8009, 7)):
            ranges = id_ranges(low, high, parts)
            covered = [value for lo, hi in ranges for value in range(lo, hi + 1)]
            self.assertEqual(covered, list(range(low, high + 1)), (low, high, parts))
            self.assertLessEqual(len(ranges), parts)
        whole = validate_run(self.root)
        chunked = validate_run(self.root, chunks=5)
        self.assertTrue(chunked["passed"], chunked["failures"])
        self.assertEqual(chunked["checks"], whole["checks"])
        self.assertEqual(chunked["cardinality"], whole["cardinality"])
        self.assertEqual(chunked["key_range_chunks"], 5)

    def test_customer_history_supports_temporal_join(self):
        """A point-in-time lookup returns the old segment before a change, new at it."""
        db = duckdb.connect()
        try:
            glob = (self.root / "source/offline/customer_changes/*.parquet").as_posix()
            db.execute("""CREATE VIEW history AS SELECT *,
                lead(effective_ts) OVER(PARTITION BY customer_id ORDER BY effective_ts) valid_to_ts
                FROM read_parquet('""" + glob.replace("'", "''") + "')")
            histories = db.execute("""SELECT customer_id FROM history
                GROUP BY customer_id HAVING count(*)=3 ORDER BY customer_id""").fetchall()
            self.assertTrue(histories)
            customer_id = histories[0][0]
            rows = db.execute("""SELECT effective_ts,segment FROM history
                WHERE customer_id=? ORDER BY effective_ts""", [customer_id]).fetchall()
            snapshots = [(rows[1][0] - timedelta(microseconds=1), rows[0][1]),
                         (rows[1][0], rows[1][1]), (rows[2][0], rows[2][1])]
            for timestamp, expected_segment in snapshots:
                found = db.execute("""SELECT segment FROM history WHERE customer_id=?
                    AND effective_ts<=? AND (valid_to_ts IS NULL OR ?<valid_to_ts)""",
                    [customer_id, timestamp, timestamp]).fetchall()
                self.assertEqual(found, [(expected_segment,)])
            self.assertNotEqual(rows[0][1], rows[1][1])
            self.assertEqual(rows[0][1], rows[2][1])
            current = db.execute("SELECT count(*) FROM history WHERE valid_to_ts IS NULL").fetchone()[0]
            self.assertEqual(current, self.cfg.customers)
        finally:
            db.close()

    def test_customer_history_can_disable_updates(self):
        """The zero-rate option still supplies exactly one initial row per customer."""
        cfg = replace(self.cfg, customer_change_fraction=0)
        root = self.base / "no_customer_updates"
        generate(cfg, root)
        report = validate_run(root)
        self.assertTrue(report["passed"], report["failures"])
        self.assertEqual(report["rows"]["customer_changes"], cfg.customers)
        self.assertEqual(report["customer_history"]["update_rows"], 0)

    def test_ml_profile_has_long_history_without_wrapping(self):
        """The ML profile spans >340 days, rather than only claiming a long horizon."""
        cfg = load_config(Path(__file__).parents[1] / "configs/ml_history.json")
        first = make_order(1, cfg)[0]["order_ts"]
        last = make_order(cfg.orders, cfg)[0]["order_ts"]
        span = (last - first).total_seconds()
        self.assertGreater(span, 340 * 86400)
        self.assertLess(span, cfg.history_days * 86400)
        self.assertEqual(span, cfg.minimum_span_seconds)

    def test_resume_and_orphan_recovery(self):
        """A resumed run regenerates an uncommitted file and matches uninterrupted bytes."""
        root = self.base / "resumed"
        report = generate(self.cfg, root, stop_after_chunks=2)
        self.assertEqual(report["status"], "paused")
        (root / "source/offline/orders/part-000000000201.parquet").write_bytes(b"interrupted write")
        generate(self.cfg, root, resume=True)
        for file in (self.root / "source/offline").rglob("*.parquet"):
            self.assertEqual(sha256_file(file), sha256_file(root / file.relative_to(self.root)))
        self.assertTrue(validate_run(root)["passed"])

    def test_resume_restores_missing_config_json(self):
        """A stop between the fingerprint commit and config.json must not break later commands."""
        root = self.base / "missing_config"
        generate(self.cfg, root, stop_after_chunks=1)
        (root / "config.json").unlink()
        generate(self.cfg, root, resume=True)
        self.assertEqual(json.loads((root / "config.json").read_text(encoding="utf-8")), self.cfg.to_dict())
        self.assertTrue(validate_run(root)["passed"])
        self.assertEqual(list(root.glob("_validation_tmp*")), [])

    def test_interrupted_report_failure_keeps_original_error(self):
        """If the interrupted manifest cannot be written, the original error still surfaces."""
        root = self.base / "masked_error"
        with patch("edai_generator.offline.make_order", side_effect=RuntimeError("original failure")), \
             patch("edai_generator.offline.RunStore.write_report", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(RuntimeError, "original failure") as caught:
                generate(self.cfg, root)
        self.assertTrue(any("disk full" in note for note in caught.exception.__notes__))

    def test_invalid_config_types_rejected(self):
        """Non-integer seeds and non-numeric rates fail at validation, not deep in the model."""
        for field, value in (("seed", 42.0), ("seed", "42"), ("late_min_seconds", 300.5),
                             ("late_mobile_fraction", "0.15"), ("target_gb", float("inf"))):
            with self.subTest(field=field, value=value):
                with self.assertRaises(ValueError):
                    replace(self.cfg, **{field: value}).validate()

    def test_config_change_refused_on_resume(self):
        """Prevent mixing data from different seeds inside one source run."""
        with self.assertRaisesRegex(ValueError, "differs"):
            generate(replace(self.cfg, seed=999), self.root, resume=True)

    def test_existing_output_not_overwritten(self):
        """A fresh run cannot silently replace an existing output."""
        with self.assertRaisesRegex(ValueError, "not empty"):
            generate(self.cfg, self.root)

    def test_actual_byte_target(self):
        """The byte target is checked on files; more records are made when needed."""
        root = self.base / "byte_target"
        cfg = replace(self.cfg, target_gb=0.0003)
        report = generate(cfg, root)
        actual = sum(file.stat().st_size for file in (root / "source/offline").rglob("*.parquet"))
        self.assertEqual(actual, report["physical_source_bytes"])
        self.assertGreaterEqual(actual, 300000)
        self.assertGreater(report["orders_generated"], cfg.orders)
        self.assertTrue(report["target_reached"])
        self.assertFalse(report["rubric_100gb_met"])
        self.assertTrue(validate_run(root)["passed"])

    def test_detect_changed_file(self):
        """Independent integrity validation rejects a damaged source file."""
        root = self.base / "tampered"
        shutil.copytree(self.root, root)
        file = next((root / "source/offline/orders").glob("*.parquet"))
        with file.open("ab") as handle:
            handle.write(b"damage")
        report = validate_run(root, checksums=True)
        self.assertFalse(report["passed"])
        self.assertTrue(any("Size differs" in message for message in report["failures"]))

    def test_stream_relations_delays_duplicates(self):
        """Read payloads independently and compare callback IDs with stored payments."""
        plan_path = self.root / "stream/events.jsonl"
        records = [json.loads(line) for line in plan_path.read_text().splitlines()]
        arrivals = [datetime.fromisoformat(row["simulated_arrival_ts"]) for row in records]
        self.assertEqual(arrivals, sorted(arrivals))
        callbacks = defaultdict(list)
        late_count = 0
        versions = set()
        for row in records:
            event = row["event"]
            self.assertNotIn("injected_late", event)
            self.assertNotIn("injected_copy", event)
            delay = (datetime.fromisoformat(row["simulated_arrival_ts"]) - datetime.fromisoformat(event["event_ts"])).total_seconds()
            self.assertGreaterEqual(delay, 0)
            if row["topic"].endswith("clickstream"):
                self.assertTrue(1 <= event["customer_id"] <= self.cfg.customers)
                self.assertTrue(1 <= event["product_id"] <= self.cfg.products)
                if delay >= 300:
                    late_count += 1
                    self.assertLessEqual(delay, 600)
                    self.assertEqual(event["device_type"], "mobile")
                else:
                    self.assertLessEqual(delay, 2)
            else:
                callbacks[event["event_id"]].append(event)
                versions.add(event["schema_version"])
        self.assertEqual(late_count, self.plan["late_click_events"])
        self.assertGreater(late_count, 0)
        self.assertEqual(versions, {1, 2})
        self.assertGreater(self.plan["out_of_order_relative_to_topic_max_event_ts"]["edai.clickstream"], 0)
        copies = sum(len(events) - 1 for events in callbacks.values())
        self.assertEqual(copies, self.plan["extra_callback_copies"])
        db = duckdb.connect()
        try:
            glob = (self.root / "source/offline/payments/*.parquet").as_posix()
            payment_truth = {row[0]: row[1:] for row in db.execute(
                "SELECT payment_id,order_id,amount,status FROM read_parquet(?, union_by_name=true)", [glob]).fetchall()}
        finally:
            db.close()
        result_codes = {"succeeded": "SUCCESS", "pending": "PENDING", "failed": "FAILED"}
        for events in callbacks.values():
            for event in events:
                self.assertEqual(event, events[0])
                order_id, amount, status = payment_truth[event["payment_id"]]
                self.assertEqual((event["order_id"], event["amount"], event["result_code"]),
                                 (order_id, amount, result_codes[status]))

    def test_stream_plan_reproducible(self):
        """Planning the same source again yields identical scheduled messages."""
        first = sha256_file(self.root / "stream/events.jsonl")
        plan_stream(self.root, n_orders=600)
        self.assertEqual(first, sha256_file(self.root / "stream/events.jsonl"))

    def test_wall_clock_keeps_source_timestamp(self):
        """Clock rebasing preserves original business time and adds the exact offset."""
        original = {"event_id": "one", "event_ts": "2025-01-01T00:00:00+00:00",
                    "callback_ts": "2025-01-01T00:00:00+00:00"}
        shifted = rebase_event(original, 300000)
        self.assertEqual(shifted["source_event_ts"], original["event_ts"])
        self.assertEqual(shifted["event_ts"], "2025-01-01T00:05:00+00:00")
        self.assertEqual(shifted["callback_ts"], shifted["event_ts"])
        with self.assertRaisesRegex(ValueError, "speed 1"):
            produce_stream(self.root, clock="wall", speed=60)

    def _retained(self, before=None):
        counts = dict(self.plan["original_events_by_topic"])
        for topic in counts:
            counts[topic] += (before or {}).get(topic, 0)
            if topic.endswith(".payment_callbacks"):
                counts[topic] += self.plan["extra_callback_copies"]
        return counts

    def test_interrupted_topic_recreation_invalidates_old_success(self):
        report = self.root / "stream/delivery_report.json"
        report.write_text('{"passed":true}', encoding="utf8")
        with patch("edai_generator.streaming.delete_topics", side_effect=RuntimeError("interrupted")):
            with self.assertRaisesRegex(RuntimeError, "interrupted"):
                produce_stream(self.root, fresh_topics=True)
        self.assertFalse(json.loads(report.read_text(encoding="utf8"))["passed"])

    def test_kafka_unexpected_topic_growth(self):
        before = {topic: 0 for topic in self.plan["original_events_by_topic"]}
        after = self._retained()
        after[next(iter(after))] += 1
        with patch("edai_generator.streaming.ensure_topics"), \
                patch("confluent_kafka.Producer", return_value=FakeProducer()), \
                patch("edai_generator.streaming.topic_snapshot", side_effect=[(before, before), (after, after)]):
            with self.assertRaisesRegex(RuntimeError, "end offsets differ"):
                produce_stream(self.root, bootstrap="mock:9092", speed=0, max_rate=1e12)
        evidence = json.loads((self.root / "stream/delivery_report.json").read_text(encoding="utf8"))
        self.assertFalse(evidence["passed"])

    def test_kafka_delivery_callbacks(self):
        """A delivery report counts acknowledgements and preserves intentional repeats."""
        producer = FakeProducer()
        with patch("edai_generator.streaming.ensure_topics"), patch("confluent_kafka.Producer", return_value=producer), \
                patch("edai_generator.streaming.topic_snapshot",
                      side_effect=[(dict.fromkeys(self._retained(), 0),) * 2, (self._retained(),) * 2]):
            report = produce_stream(self.root, bootstrap="mock:9092", speed=0, max_rate=1e12)
        self.assertTrue(report["passed"])
        self.assertEqual(sum(report["acknowledged_by_topic"].values()), self.plan["delivery_count"])
        callback_ids = Counter(json.loads(value)["event_id"] for topic, key, value in producer.records
                               if topic.endswith("payment_callbacks"))
        self.assertEqual(sum(n - 1 for n in callback_ids.values()), self.plan["extra_callback_copies"])

    def test_ha_never_deletes_topics(self):
        with patch("edai_generator.streaming.delete_topics") as delete:
            with self.assertRaisesRegex(ValueError, "HA mode"):
                produce_stream(self.root, fresh_topics=True, ha=True)
            delete.assert_not_called()

    def test_refused_ha_replay_keeps_the_earlier_report(self):
        """Topics that fail the replication check get no events, so the last delivery is still the true one."""
        report = self.root / "stream/delivery_report.json"
        report.write_text('{"passed":true}', encoding="utf8")
        full = self._retained()
        with patch("edai_generator.streaming.topic_snapshot", return_value=(full, full)), \
                patch("edai_generator.streaming.ensure_topics", side_effect=RuntimeError("Unsafe")):
            with self.assertRaisesRegex(RuntimeError, "Unsafe"):
                produce_stream(self.root, append=True, ha=True)
        self.assertTrue(json.loads(report.read_text(encoding="utf8"))["passed"])

    def test_invalid_rate_before_topic_deletion(self):
        with patch("edai_generator.streaming.delete_topics") as delete:
            for speed, rate in ((float("nan"), 1), (1, float("inf"))):
                with self.assertRaises(ValueError):
                    produce_stream(self.root, speed=speed, max_rate=rate, fresh_topics=True)
            delete.assert_not_called()

    def test_kafka_delivery_error_not_silent(self):
        """An asynchronous broker failure must fail the command and evidence report."""
        with patch("edai_generator.streaming.ensure_topics"), \
                patch("confluent_kafka.Producer", return_value=FakeProducer(fail=True)), \
                patch("edai_generator.streaming.topic_snapshot", return_value=({}, {})):
            with self.assertRaisesRegex(RuntimeError, "delivery failure"):
                produce_stream(self.root, bootstrap="mock:9092", speed=0, max_rate=1e12)
        self.assertFalse(json.loads((self.root / "stream/delivery_report.json").read_text())["passed"])

    def test_replay_into_non_empty_topics_refused(self):
        """A second historical replay would duplicate every event; it needs --fresh-topics or --append."""
        topics = list(self.plan["original_events_by_topic"])
        full = {topics[0]: 10, topics[1]: 0}
        producer = FakeProducer()
        with patch("edai_generator.streaming.ensure_topics") as ensure,                 patch("confluent_kafka.Producer", return_value=producer), \
                patch("edai_generator.streaming.delete_topics", return_value=topics) as delete,                 patch("edai_generator.streaming.topic_snapshot", side_effect=[(full, full), (full, full), (self._retained(), self._retained(full))]):
            with self.assertRaisesRegex(ValueError, "already hold messages"):
                produce_stream(self.root, bootstrap="mock:9092", speed=0, max_rate=1e12)
            ensure.assert_not_called()
            delete.assert_not_called()
            self.assertEqual(producer.records, [])
            report = produce_stream(self.root, bootstrap="mock:9092", speed=0, max_rate=1e12, append=True)
            self.assertEqual(report["messages_in_topics_before"], full)
            # Retention trimmed the original ten messages during the append.
            self.assertEqual(report["messages_in_topics_after"], self._retained())
            self.assertEqual(report["end_offsets_after"], self._retained(full))
            with self.assertRaisesRegex(ValueError, "not both"):
                produce_stream(self.root, bootstrap="mock:9092", fresh_topics=True, append=True)
        with patch("edai_generator.streaming.ensure_topics"), patch("confluent_kafka.Producer", return_value=FakeProducer()), \
                patch("edai_generator.streaming.delete_topics", return_value=topics) as delete,                 patch("edai_generator.streaming.topic_snapshot", side_effect=[(dict.fromkeys(topics, 0),) * 2, (self._retained(),) * 2]):
            report = produce_stream(self.root, bootstrap="mock:9092", speed=0, max_rate=1e12, fresh_topics=True)
        delete.assert_called_once_with("mock:9092", topics)
        self.assertEqual(report["deleted_topics"], topics)

    def test_upload_verification_idempotency_and_ready_marker(self):
        """An upload publishes its marker last and skips verified files on repeat."""
        fake = FakeS3()
        credentials = {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}
        with patch.dict(os.environ, credentials), patch("boto3.client", return_value=fake):
            first = upload_run(self.root, "http://mock", prefix="test/run")
            self.assertEqual(fake.writes[-1], "test/run/_READY.json")
            with patch.object(fake, "head_object", wraps=fake.head_object) as head:
                second = upload_run(self.root, "http://mock", prefix="test/run")
                self.assertEqual(head.call_count, first["uploaded_files"])
        self.assertTrue(first["passed"])
        self.assertGreater(first["uploaded_files"], 0)
        self.assertEqual(second["uploaded_files"], 0)
        self.assertEqual(second["skipped_files"], first["uploaded_files"])
        self.assertEqual(first["verified_source_bytes"], second["verified_source_bytes"])

    def test_upload_interrupted_owner_only(self):
        fake = FakeS3()
        prefix = "unfinished"
        with patch("edai_generator.storage.s3_client", return_value=fake):
            with patch.object(fake, "upload_file", side_effect=OSError("connection reset")):
                with self.assertRaises(OSError):
                    upload_run(self.root, "http://mock", prefix=prefix)
            self.assertEqual(fake.writes, ["unfinished/_CLAIM.json"])
            other = self.base / "different_source"
            generate(replace(self.cfg, seed=self.cfg.seed + 1), other)
            with self.assertRaisesRegex(ValueError, "claimed"):
                upload_run(other, "http://mock", prefix=prefix)
            self.assertEqual(fake.writes, ["unfinished/_CLAIM.json"])
            self.assertTrue(upload_run(self.root, "http://mock", prefix=prefix)["passed"])
            self.assertEqual(fake.writes[-1], "unfinished/_READY.json")

    def test_upload_stranger_cannot_claim_an_older_partial_upload(self):
        """Uploads interrupted before claims existed have shards but no _CLAIM.json; their owner must still finish."""
        fake = FakeS3()
        with patch("edai_generator.storage.s3_client", return_value=fake):
            upload_run(self.root, "http://mock", prefix="old")
            shards = [k for k in fake.objects if k.startswith("old/source/")]
            for key in ("old/_CLAIM.json", "old/_READY.json", shards[-1]):
                del fake.objects[key]
            other = self.base / "stranger"
            generate(replace(self.cfg, seed=self.cfg.seed + 1), other)
            with self.assertRaisesRegex(ValueError, "claimed"):
                upload_run(other, "http://mock", prefix="old")
            self.assertEqual(upload_run(self.root, "http://mock", prefix="old")["uploaded_files"], 1)

    def test_upload_prefix_conflict(self):
        """Another source's completed MinIO prefix is not overwritten."""
        fake = FakeS3()
        fake.exists = True
        fake.objects["taken/_READY.json"] = (b'{"source_fingerprint":"someone_else"}', {})
        with patch.dict(os.environ, {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}), patch("boto3.client", return_value=fake):
            with self.assertRaisesRegex(ValueError, "different completed dataset"):
                upload_run(self.root, "http://mock", prefix="taken")


if __name__ == "__main__":
    unittest.main(verbosity=2)
