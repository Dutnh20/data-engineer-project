"""Steady load on one MCP tool from inside a service pod (T64): 10 parallel callers, about 100 calls/s in total.

    kubectl -n mcp exec -i deploy/ml-mcp -- python - <seconds> < loadtest/tool_probe.py
Prints one JSON line: calls, failures by message, p95 latency.
"""

import collections
import json
import random
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

HEADERS = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", "x-edai-caller": "chaos"}


def caller(deadline: float) -> list[tuple[str, float]]:
    """Call ml_predict_purchase until `deadline`; returns [(outcome, seconds)] per call."""
    calls = []
    while time.monotonic() < deadline:
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "ml_predict_purchase", "arguments": {"customer_id": random.randint(1, 2000)}}}).encode()
        start = time.monotonic()
        try:
            with urllib.request.urlopen(urllib.request.Request("http://localhost:8080/mcp", body, HEADERS), timeout=5) as reply:
                result = json.loads(reply.read())["result"]
            outcome = result["content"][0]["text"] if result.get("isError") else "ok"
        except Exception as exc:
            outcome = type(exc).__name__  # not a typed tool failure
        calls.append((outcome, time.monotonic() - start))
        time.sleep(0.1)
    return calls


deadline = time.monotonic() + float(sys.argv[1])
with ThreadPoolExecutor(10) as pool:
    calls = [call for calls in pool.map(caller, [deadline] * 10) for call in calls]
failures = collections.Counter(outcome for outcome, _ in calls if outcome != "ok")
latencies = sorted(seconds for _, seconds in calls)
print(json.dumps({"calls": len(calls), "failed": failures.total(), "p95_ms": round(1000 * latencies[int(0.95 * (len(calls) - 1))]),
                  "failures": failures}, ensure_ascii=False))
