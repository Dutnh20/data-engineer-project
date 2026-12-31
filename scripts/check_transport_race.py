"""Exercise concurrent publication and replay against disposable local Docker containers."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
from unittest.mock import patch

from edai_generator.common import sha256_file
from edai_generator.config import Config
from edai_generator.offline import generate
from edai_generator.storage import s3_client, upload_run
from edai_generator.streaming import plan_stream, produce_stream


@contextmanager
def sandbox(image, internal_port, env, *args):
    """Publish only on loopback and stop just the container created here."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    command = ["docker", "run", "--rm", "-d", "-p", f"127.0.0.1:{port}:{internal_port}"]
    for key, value in env.items():
        command.extend(["-e", f"{key}={value.format(port=port)}"])
    container = subprocess.check_output([*command, image, *args], text=True).strip()
    try:
        for _ in range(60):
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except OSError:
                time.sleep(1)
        else:
            raise TimeoutError(image)
        yield f"127.0.0.1:{port}"
    finally:
        subprocess.run(["docker", "stop", container], check=True, stdout=subprocess.DEVNULL)


def check_storage(roots):
    """Race different datasets and read back the winning manifest and every shard."""
    barrier = threading.Barrier(2)
    bucket = "edai-test-race"
    env = {"MINIO_ROOT_USER": "testuser", "MINIO_ROOT_PASSWORD": "testonly-local"}
    with sandbox("pgsty/silo:RELEASE.2026-10-18T00-00-00Z", 9000, env, "server", "/data") as host, \
            patch.dict(os.environ, AWS_ACCESS_KEY_ID=env["MINIO_ROOT_USER"],
                       AWS_SECRET_ACCESS_KEY=env["MINIO_ROOT_PASSWORD"]):
        endpoint = "http://" + host
        client = s3_client(endpoint, bucket)

        def publish(root):
            barrier.wait(timeout=15)
            try:
                upload_run(root, endpoint, bucket, "shared")
            except ValueError as exc:
                if "claimed" not in str(exc) and "different completed" not in str(exc):
                    raise
                return None
            return root

        with ThreadPoolExecutor(max_workers=2) as pool:
            winners = [r for r in pool.map(publish, roots) if r]
        assert len(winners) == 1
        root = winners[0]
        index = root / "file_index.jsonl"
        with client.get_object(Bucket=bucket, Key="shared/_READY.json")["Body"] as body:
            assert json.load(body)["file_index_sha256"] == sha256_file(index)
        for line in index.read_text(encoding="utf8").splitlines():
            path = json.loads(line)["path"]
            with client.get_object(Bucket=bucket, Key="shared/" + path)["Body"] as body:
                assert body.read() == (root / path).read_bytes()
        retry = upload_run(root, endpoint, bucket, "shared")
        assert retry["uploaded_files"] == 0
        print("MinIO: one winner, verified shards:", retry["skipped_files"], flush=True)


def check_kafka(root):
    """Check both an empty replay and an explicit append against broker offsets."""
    env = {
        "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
        "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://127.0.0.1:{port}",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
    }
    plan = plan_stream(root, n_orders=100)
    with sandbox("apache/kafka:4.0.1", 9092, env) as host:
        for run in (1, 2):
            result = produce_stream(root, host, speed=0, max_rate=10000, append=run == 2)
            total = sum(result["messages_in_topics_after"].values())
            assert total == run * plan["delivery_count"]
            print("Kafka replay", run, "offset total:", total, flush=True)


if __name__ == "__main__":
    config = Config(customers=100, products=50, orders=200, batch_orders=100,
                    dimension_batch=100, schema_change_after_order=100, min_free_gb=0)
    with tempfile.TemporaryDirectory() as folder:
        runs = [Path(folder) / name for name in ("a", "b")]
        for i, run in enumerate(runs):
            generate(replace(config, seed=config.seed + i), run)
        check_storage(runs)
        check_kafka(runs[0])
