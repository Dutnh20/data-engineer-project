"""Regression checks for release policy boundaries, independent of Docker or a live broker."""

from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from tempfile import TemporaryDirectory
from pathlib import Path

from edai_generator.config import Config
from scripts.benchmark_full import benchmark

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import ConfigResource, ResourceType

from edai_generator.streaming import _verify_replication, _TopicPending
from scripts.storage_policy import STAGES, policy


class ReplicationTests(unittest.TestCase):
    def setUp(self):
        self.admin = Mock()
        self.part = SimpleNamespace(error=None, replicas=[1, 2, 3], isrs=[1, 2], leader=2)
        topic = SimpleNamespace(error=None, partitions={0: self.part})
        self.admin.list_topics.return_value.topics = {"test": topic}
        self.future = Mock()
        resource = ConfigResource(ResourceType.TOPIC, "test")
        self.admin.describe_configs.return_value = {resource: self.future}
        self.minimum = SimpleNamespace(value="2")
        self.future.result.return_value = {"min.insync.replicas": self.minimum}

    def test_writable_with_one_broker_down(self):
        _verify_replication(self.admin, ["test"])

    def test_weak_or_impossible_quorum_rejected(self):
        for minimum in ("1", "3"):
            self.minimum.value = minimum
            with self.assertRaises(RuntimeError):
                _verify_replication(self.admin, ["test"])
        self.minimum.value = "2"
        self.part.replicas = [1, 2]
        with self.assertRaises(RuntimeError):
            _verify_replication(self.admin, ["test"])

    def test_only_transient_metadata_errors_retried(self):
        self.future.result.side_effect = KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
        with self.assertRaises(_TopicPending):
            _verify_replication(self.admin, ["test"])
        self.future.result.side_effect = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
        with self.assertRaises(KafkaException):
            _verify_replication(self.admin, ["test"])

    def test_leader_election_is_transient_but_permission_error_is_fatal(self):
        self.part.leader = -1
        self.part.error = KafkaError(KafkaError.LEADER_NOT_AVAILABLE)
        with self.assertRaises(_TopicPending):
            _verify_replication(self.admin, ["test"])
        self.part.error = KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED)
        with self.assertRaises(RuntimeError):
            _verify_replication(self.admin, ["test"])

    def test_wait_for_quorum(self):
        self.part.isrs = [1]
        with self.assertRaises(_TopicPending):
            _verify_replication(self.admin, ["test"])


class StoragePolicyTests(unittest.TestCase):
    def test_no_wildcard_privileges_or_cross_bucket_writes(self):
        for stage, (_, output) in STAGES.items():
            rules = policy(stage)["Statement"]
            for rule in rules:
                self.assertFalse(any("*" in action for action in rule["Action"]))
            writes = [rule["Resource"] for rule in rules
                      if rule["Effect"] == "Allow" and "s3:PutObject" in rule["Action"]]
            self.assertEqual(writes, [["arn:aws:s3:::" + output]] if output else [])
        self.assertTrue(any(rule["Effect"] == "Deny" and "arn:aws:s3:::gold/_features/*" in rule["Resource"]
                            for rule in policy("gold-job")["Statement"]))


class BenchmarkTests(unittest.TestCase):
    def test_space_check_precedes_any_write(self):
        with TemporaryDirectory() as root:
            out = Path(root) / "full"
            with patch("scripts.benchmark_full.shutil.disk_usage", return_value=SimpleNamespace(free=1)):
                with self.assertRaisesRegex(OSError, "spill space"):
                    benchmark(out)
            self.assertFalse(out.exists())

    def test_run_small_physical_target(self):
        cfg = Config(customers=100, products=50, orders=200, batch_orders=100, dimension_batch=100,
                     schema_change_after_order=100, target_gb=0.00001, min_free_gb=0)
        with TemporaryDirectory() as root, patch("scripts.benchmark_full.load_config", return_value=cfg), \
                patch("scripts.benchmark_full.shutil.disk_usage", return_value=SimpleNamespace(free=200_000_000_000)):
            out = Path(root) / "sample"
            benchmark(out)
            self.assertTrue((out / "benchmark.json").is_file())
            with self.assertRaises(FileExistsError):
                benchmark(out)
