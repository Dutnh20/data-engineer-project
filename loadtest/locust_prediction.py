"""Load-test authenticated HTTPS prediction requests through the edAI ingress.

Set EDAI_API_PASSWORD from Vault and optionally EDAI_API_USER, EDAI_CA and EDAI_KEYS.
Run locust -f loadtest/locust_prediction.py --headless -u 5 -r 1 -t 60s --host https://api.edai.localhost
"""
import os
import random
from pathlib import Path
from urllib.parse import urlsplit

from locust import HttpUser, between, events, task

KEYS = int(os.environ.get("EDAI_KEYS", "2000"))
ROUTE = "/v1/customers/{id}/purchase-propensity"


def valid_prediction(body, customer):
    """Reject empty, malformed or mismatched predictions, even on HTTP 200."""
    if not isinstance(body, dict):
        return False
    probability = body.get("probability")
    return (type(body.get("customer_id")) is int and body["customer_id"] == customer
            and type(probability) in (float, int) and 0 <= probability <= 1
            and isinstance(body.get("model_version"), str) and bool(body["model_version"].strip()))


class PredictionUser(HttpUser):
    """Simulate independent clients below the ingress limit of ten requests per second."""
    wait_time = between(0.5, 1.5)

    def on_start(self):
        """Use the local CA and credentials only over TLS."""
        if urlsplit(self.host).scheme != "https":
            raise ValueError("Prediction load test requires HTTPS")
        self.client.verify = os.environ.get("EDAI_CA", str(Path.home() / ".edai" / "edai-local-ca.crt"))
        self.client.auth = (os.environ.get("EDAI_API_USER", "admin"), os.environ["EDAI_API_PASSWORD"])

    @task
    def predict(self):
        """Check the prediction contract for a random customer from the published snapshot."""
        customer = random.randint(1, KEYS)
        with self.client.get(ROUTE.format(id=customer), name=ROUTE, timeout=10,
                             allow_redirects=False, catch_response=True) as response:
            if response.status_code != 200:
                response.failure(response.error or f"HTTP {response.status_code}")
                return
            try:
                if not valid_prediction(response.json(), customer):
                    response.failure("Invalid prediction")
            except ValueError:
                response.failure("Invalid JSON")


@events.init.add_listener
def start_budget(environment, **_):
    """Count raw latency violations before Locust rounds its histogram."""
    environment.slow_predictions = 0

    def count_slow(response_time, **_):
        if response_time is None or response_time > 300:
            environment.slow_predictions += 1

    def reset_budget(**_):
        environment.slow_predictions = 0

    environment.events.test_start.add_listener(reset_budget)
    environment.events.request.add_listener(count_slow)


@events.quitting.add_listener
def check_sla(environment, **_):
    """Fail empty runs and enforce the Web API latency and error budgets."""
    total = environment.stats.total
    p95 = total.get_response_time_percentile(0.95)
    met = (total.num_requests > 0 and environment.slow_predictions * 20 <= total.num_requests
           and total.fail_ratio <= 0.01)
    print(f"{total.num_requests} requests, p95 {p95} ms, failures {total.fail_ratio:.2%}, "
          f"{environment.slow_predictions} above 300 ms, SLA {'MET' if met else 'MISSED'}")
    if not met:
        environment.process_exit_code = 1
