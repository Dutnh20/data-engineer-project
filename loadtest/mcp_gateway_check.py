"""Acceptance check of the MCP gateway (T43, R23), run in-cluster with the MCP SDK client, as an agent would connect.

Keys come from the env (Secret mcp-agent-keys: one JSON object per agent) and are never printed. Prints JSON lines.
    python mcp_gateway_check.py [gateway_url]
"""

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager

import httpx
import httpx2
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client

URL = sys.argv[1] if len(sys.argv) > 1 else "http://agentgateway-mcp.agentgateway-system.svc.cluster.local/mcp"
AGENTS = ("data-agent", "ml-rag-agent", "coordinator")
KEYS = {a: json.loads(os.environ[a.upper().replace("-", "_")])["key"] for a in AGENTS}
CALLS = {"feature_get_user_features": {"customer_id": 7}, "feature_get_chunk": {"chunk_id": "7dfd1ae48be8553e"},
         "rag_search_chunks": {"query": "chính sách đổi trả", "top_k": 1}, "ml_predict_purchase": {"customer_id": 7},
         # an empty task: a2a-delegate rejects it, so "tool error" proves the call was let through without running an agent
         "a2a_delegate": {"agent": "data-agent", "task": ""}}
INIT = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "check", "version": "1"}}}
MCP_ACCEPT = {"Accept": "application/json, text/event-stream"}
BURST = int(os.environ.get("BURST", "3000"))


def show(**fields):
    """Print one JSON result line."""
    print(json.dumps(fields, ensure_ascii=False), flush=True)


@asynccontextmanager
async def session(key, **headers):
    """MCP session through the gateway with API key `key` (optional extra headers)."""
    async with (
        httpx2.AsyncClient(headers={"Authorization": f"Bearer {key}", **headers}, timeout=10) as hc,
        streamable_http_client(URL, http_client=hc) as streams,
        ClientSession(streams[0], streams[1]) as s,
    ):
        await s.initialize()
        yield s


async def outcome(s, tool):
    """Call `tool` in session `s`; returns 'ok', the tool error, or 'rejected: ...' when the gateway blocks it."""
    try:
        result = await s.call_tool(tool, CALLS[tool])
    except Exception as exc:  # a JSON-RPC error from the gateway
        return f"rejected: {type(exc).__name__}: {str(exc)[:90]}"
    if result.is_error:
        return f"tool error: {result.content[0].text[:90]}"
    return "ok"


async def main():
    """Check the gateway: key auth, NetworkPolicy, per-agent tool scopes, caller spoofing and rate limit."""
    async with httpx.AsyncClient(timeout=10) as c:
        for case, headers in [("no key", {}), ("wrong key", {"Authorization": "Bearer not-a-key"})]:
            r = await c.post(URL, json=INIT, headers={**MCP_ACCEPT, **headers})
            show(case=case, status=r.status_code)
        try:  # the MCP servers themselves are closed to this namespace (NetworkPolicy)
            r = await c.get("http://feature-mcp.mcp.svc.cluster.local/healthz", timeout=3)
            show(case="direct feature-mcp", status=r.status_code)
        except Exception as exc:
            show(case="direct feature-mcp", status=f"blocked ({type(exc).__name__})")

    for agent in AGENTS:
        async with session(KEYS[agent]) as s:
            tools = sorted(t.name for t in (await s.list_tools()).tools)
            show(agent=agent, tools_list=tools, calls={tool: await outcome(s, tool) for tool in CALLS})

    # A client cannot pose as another agent: the gateway overwrites the caller header from the key.
    async with session(KEYS["data-agent"], **{"x-edai-caller": "ml-rag-agent"}) as s:
        show(case="spoofed x-edai-caller", call=await outcome(s, "feature_get_chunk"))

    # Rate limit: 600 requests per minute per agent and per proxy replica (a local token bucket that refills 10/s), so
    # 2 replicas pass ~1200 at once. A cheap GET (no fan-out to the 3 servers) is fast enough to drain the buckets.
    gate = asyncio.Semaphore(20)  # bounded concurrency: the limit under test is the gateway's, not the client pool

    async def one(c):
        async with gate:
            return await c.get(URL)

    async with httpx.AsyncClient(timeout=10, headers={"Authorization": f"Bearer {KEYS['coordinator']}", **MCP_ACCEPT}) as c:
        start = asyncio.get_running_loop().time()
        statuses = await asyncio.gather(*(one(c) for _ in range(BURST)), return_exceptions=True)
        seconds = round(asyncio.get_running_loop().time() - start, 1)
    codes = {}
    for r in statuses:
        key = getattr(r, "status_code", type(r).__name__)
        codes[key] = codes.get(key, 0) + 1
    show(case=f"{BURST} requests as coordinator in {seconds} s", statuses=codes)


asyncio.run(main())
