"""A/B test of two versions of the purchase model (sheet final, F51): send requests through ml-mcp, the only service the
mesh lets call the model, and compare the answers by model_version.

Runs inside an ml-mcp pod, called by jenkins/model-ab.sh:
    python - <candidate version> <percent of traffic for it> [requests] < ml/model_ab.py
Prints one JSON line; exit code 1 when the candidate must not replace the current model.
Whether the customers really buy is only known 7 days later, so this test covers what is visible now: errors, latency,
and predictions that moved too far. The quality on labelled data was checked before by the promotion gate (ml/promotion.py).
"""

import json
import sys
from statistics import fmean

MAX_FAILED = 0.01       # of all requests
SHARE_TOLERANCE = 0.10  # the split is random per request
P95_FACTOR, P95_SLACK_MS = 1.5, 50
MAX_SHIFT = 0.1         # of the mean probability
RATE = 10               # requests per second: a test must not trigger the autoscaler


def summary(rows: list[tuple], total: int) -> dict:
    """Numbers of one version."""
    seconds = sorted(row[2] for row in rows)
    return {"requests": len(rows), "share": round(len(rows) / total, 4), "mean_probability": round(fmean(row[1] for row in rows), 4),
            "p95_ms": round(seconds[int(len(seconds) * 0.95)] * 1000, 1)}


def verdict(answers: list[tuple], candidate: str, percent: float) -> dict:
    """Decide from (model version or None on failure, probability, seconds) per request."""
    answered = [row for row in answers if row[0] is not None]
    failed = len(answers) - len(answered)
    versions = {version: summary([row for row in answered if row[0] == version], len(answered))
                for version in sorted({row[0] for row in answered})}
    problems = []
    if failed > MAX_FAILED * len(answers):
        problems.append(f"{failed} of {len(answers)} requests failed")
    new = versions.get(candidate)
    old = [numbers for version, numbers in versions.items() if version != candidate]
    if not new or len(old) != 1 or round(abs(new["share"] - percent / 100), 4) > SHARE_TOLERANCE:
        problems.append(f"traffic share is not {percent}% for version {candidate} and the rest for one other version")
    else:
        if new["p95_ms"] > P95_FACTOR * old[0]["p95_ms"] + P95_SLACK_MS:
            problems.append(f"p95 {new['p95_ms']} ms, the current model has {old[0]['p95_ms']} ms")
        if round(abs(new["mean_probability"] - old[0]["mean_probability"]), 4) > MAX_SHIFT:
            problems.append(f"mean probability {new['mean_probability']}, the current model has {old[0]['mean_probability']}")
    return {"passed": not problems, "problems": problems, "failed": failed, "versions": versions}


async def ask(total: int) -> list[tuple]:
    """Predictions for random customers at a fixed rate. Customers without features (404) do not reach the model."""
    import asyncio
    import random
    import time

    import httpx

    answers = []

    async def one(client, number):
        await asyncio.sleep(number / RATE)
        started = time.perf_counter()
        try:
            reply = await client.get(f"/v1/customers/{random.randint(1, 2000)}/purchase-propensity")
            if reply.status_code == 404:
                return
            body = reply.raise_for_status().json()
            answers.append((body["model_version"], body["probability"], time.perf_counter() - started))
        except httpx.HTTPError:
            answers.append((None, None, time.perf_counter() - started))

    async with httpx.AsyncClient(base_url="http://localhost:8080", timeout=10) as client:
        await asyncio.gather(*(one(client, number) for number in range(total)))
    return answers


if __name__ == "__main__":
    import asyncio

    version, share = sys.argv[1], float(sys.argv[2])
    result = verdict(asyncio.run(ask(int(sys.argv[3]) if len(sys.argv) > 3 else 400)), version, share)
    print(json.dumps(result))
    sys.exit(0 if result["passed"] else 1)
