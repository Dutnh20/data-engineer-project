"""Exercise replicated replay, loss of a broker and ISR recovery on an isolated Kafka cluster."""

import base64
import json
import time
import uuid

from scripts.verify_batch import cleanup, docker, GEN

KAFKA = "apache/kafka:4.0.1"
HOSTS = ",".join(f"k{i}:9092" for i in (1, 2, 3))


def run():
    """Compare all acknowledged offsets in healthy and degraded states and wait for recovery."""
    name = "edai-ha-" + uuid.uuid4().hex[:12]
    cluster = base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
    settings = {
        "CLUSTER_ID": cluster,
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@k1:9093,2@k2:9093,3@k3:9093",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
        "KAFKA_DEFAULT_REPLICATION_FACTOR": "3",
        "KAFKA_MIN_INSYNC_REPLICAS": "2",
        "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m",
    }
    brokers = []
    docker("network", "create", "--internal", name)
    try:
        for i in (1, 2, 3):
            env = dict(settings, KAFKA_NODE_ID=str(i), KAFKA_ADVERTISED_LISTENERS=f"PLAINTEXT://k{i}:9092")
            options = [item for key, value in env.items() for item in ("-e", f"{key}={value}")]
            brokers.append(docker("run", "-d", "--network", name, "--label", "edai.check=" + name, "--network-alias", f"k{i}", *options, KAFKA))

        def client(script):
            return docker("run", "--rm", "--network", name, "--label", "edai.check=" + name, "-e", "KAFKA_BOOTSTRAP_SERVERS=" + HOSTS,
                          "--entrypoint", "python", GEN, "-c", script, timeout=300)

        wait = """
from confluent_kafka.admin import AdminClient
import os, time
admin = AdminClient({"bootstrap.servers":os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
for attempt in range(90):
    try:
        md = admin.list_topics(timeout=3)
    except Exception:
        time.sleep(1)
        continue
    parts = [p for t in md.topics.values() if t.topic.startswith('edai.') for p in t.partitions.values()]
    if len(md.brokers) == expected and (initial or (len(parts) == 6 and all(
            len(p.isrs) == expected and p.leader >= 0 for p in parts))):
        print(len(parts))
        break
    time.sleep(1)
else:
    raise RuntimeError("Broker membership or ISR did not converge")
"""
        client("initial=True; expected=3\n" + wait)
        runs = []
        for epoch in range(2):
            if epoch:
                docker("stop", "-t", "20", brokers[0])
                client("initial=False; expected=2\n" + wait)
            result = client(f"append={bool(epoch)}\n" + """
from edai_generator.config import load_config
from edai_generator.offline import generate
from edai_generator.streaming import plan_stream, produce_stream
import os, json
from pathlib import Path
root = Path("/data/replay")
generate(load_config(Path("configs/smoke.json")), root)
plan = plan_stream(root, n_orders=12000)
report = produce_stream(root, os.environ["KAFKA_BOOTSTRAP_SERVERS"], speed=0, max_rate=100000, append=append, ha=True)
if sum(report["messages_in_topics_after"].values()) != (1+append)*plan["delivery_count"]:
    raise RuntimeError("Unexpected topic total")
print(json.dumps({k: report[k] for k in ("enqueued","acknowledged_by_topic","elapsed_seconds","end_offsets_after")}))
""")
            runs.append(json.loads(result.splitlines()[-1]))
            print("Brokers", 3 - epoch, runs[-1], flush=True)
        start = time.monotonic()
        docker("start", brokers[0])
        partitions = int(client("initial=False; expected=3\n" + wait))
        print(json.dumps({"runs": runs, "recovered_partitions": partitions,
                          "restore_seconds": round(time.monotonic() - start, 2)}))
    finally:
        cleanup(name)


if __name__ == "__main__":
    run()
