"""Client used to accept T39 (R18): calls the MCP servers without pause while a release rolls (or is rolled back) and
counts every failed call. Each round reads one customer from feature-mcp (REST) and calls one tool on each MCP server.
A failure is a 5xx, a tool error, a timeout or no connection; 404 for an unknown customer is a valid answer.

    python loadtest/rollout_probe.py <seconds> [feature_url rag_url ml_url]   (in-cluster, from a namespace the
                                                                              NetworkPolicy allows)
Prints one JSON line: calls, failures by kind, p95 latency.
"""

import json
import random
import sys
import time
import urllib.error
import urllib.request

MCP_HEADERS = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
               "x-edai-caller": "rollout-probe"}
DEFAULTS = [f"http://{name}.mcp.svc.cluster.local" for name in ("feature-mcp", "rag-mcp", "ml-mcp")]
QUERIES = ["chính sách đổi trả", "phí giao hàng nội thành", "bảo hành điện thoại bao lâu", "hoàn tiền mất mấy ngày"]


def tool_call(name: str, arguments: dict) -> bytes:
    """JSON-RPC tools/call body for tool `name`."""
    return json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": name, "arguments": arguments}}).encode()


def call(url: str, data: bytes | None) -> str | None:
    """None when the call succeeded, else the failure kind."""
    request = urllib.request.Request(url, data=data, headers=MCP_HEADERS if data else {})
    try:
        with urllib.request.urlopen(request, timeout=3) as reply:
            body = reply.read()
    except urllib.error.HTTPError as err:
        return None if err.code == 404 and data is None else f"http_{err.code}"
    except urllib.error.URLError as err:  # refused, reset, timeout: keep the underlying reason
        return f"{type(err.reason).__name__}"
    except Exception as exc:
        return type(exc).__name__
    if data is not None:
        result = json.loads(body).get("result", {})
        if result.get("isError"):
            return "tool_error: " + result["content"][0]["text"][:60]
    return None


def main(seconds: float, feature: str, rag: str, ml: str) -> None:
    """Call the 3 MCP servers in a loop for `seconds` seconds; print calls, failures by kind and p95."""
    calls, failures, latencies = 0, {}, []
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        customer = random.randint(1, 2000)
        for url, data in [(f"{feature}/v1/users/{customer}/features", None),
                          (f"{rag}/mcp", tool_call("rag_search_chunks", {"query": random.choice(QUERIES), "top_k": 3})),
                          (f"{ml}/mcp", tool_call("ml_predict_purchase", {"customer_id": customer}))]:
            start = time.monotonic()
            kind = call(url, data)
            latencies.append(time.monotonic() - start)
            calls += 1
            if kind:
                failures[kind] = failures.get(kind, 0) + 1
        time.sleep(0.05)
    latencies.sort()
    print(json.dumps({"calls": calls, "failures": failures,
                      "p95_ms": round(1000 * latencies[int(0.95 * (len(latencies) - 1))], 1)}, ensure_ascii=False))


if __name__ == "__main__":
    main(float(sys.argv[1]), *(sys.argv[2:] or DEFAULTS))
