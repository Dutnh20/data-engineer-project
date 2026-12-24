"""T41 (R32): load test of the Web API (feature-mcp REST behind NGINX, HTTPS + API key) against an SLA.

Run from the developer machine ("local testing"), after `pip install -r loadtest/requirements.txt`:
  EDAI_API_KEY=<key> locust -f loadtest/locustfile.py --headless -u 50 -r 5 -t 3m \
    --host https://api.edai.localhost --html docs/edai2/evidence/locust_sla.html
EDAI_API_KEY: Vault secret/edai/web-api-keys (client web-client). EDAI_CA: the route's CA certificate
(default ~/.edai/edai-local-ca.crt). The process exits 1 when the SLA is missed.
"""
import os
import random
from pathlib import Path

from locust import HttpUser, between, events, task

SLA_P95_MS = 300
SLA_FAIL_RATIO = 0.01
KEYS = int(os.environ.get("EDAI_KEYS", "2000"))  # customer ids 1..2000 have online features; fewer = a hot set (T64)
CHUNK_IDS = Path(__file__).with_name("chunk_ids.txt").read_text().split()[:KEYS]  # the 444 chunks of corpus v1


class WebApiUser(HttpUser):
    """Virtual user calling the Web API through NGINX: 3 feature reads per chunk read."""
    wait_time = between(0.5, 1.5)

    def on_start(self):
        """Trust the local CA and send the API key on every request of this user."""
        self.client.verify = os.environ.get("EDAI_CA", str(Path.home() / ".edai" / "edai-local-ca.crt"))
        self.client.headers["X-API-Key"] = os.environ["EDAI_API_KEY"]

    @task(3)
    def user_features(self):
        """GET the features of a random customer."""
        self.client.get(f"/v1/users/{random.randint(1, KEYS)}/features", name="/v1/users/{id}/features")

    @task(1)
    def chunk(self):
        """GET one RAG chunk by a real ID."""
        self.client.get(f"/v1/chunks/{random.choice(CHUNK_IDS)}", name="/v1/chunks/{id}")


@events.quitting.add_listener
def check_sla(environment, **_):
    """On quit: compare p95 and failure ratio with the SLA, exit code 1 if missed."""
    total = environment.stats.total
    p95 = total.get_response_time_percentile(0.95)
    met = total.num_requests > 0 and total.fail_ratio <= SLA_FAIL_RATIO and p95 <= SLA_P95_MS
    print(f"SLA p95 {p95} ms (target <= {SLA_P95_MS}), failures {total.fail_ratio:.2%} (target <= {SLA_FAIL_RATIO:.0%}),"
          f" {total.num_requests} requests, {total.total_rps:.1f} req/s: {'MET' if met else 'MISSED'}")
    if not met:
        environment.process_exit_code = 1
