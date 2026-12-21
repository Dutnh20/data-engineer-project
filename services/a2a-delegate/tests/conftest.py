"""Fixtures: a mocked A2A gateway (respx), the app, an MCP session."""

from contextlib import asynccontextmanager

import httpx
import httpx2
import pytest
import respx
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from prometheus_client import REGISTRY

from app.main import Settings, build

A2A = "http://gateway.test/a2a"


def task(*artifacts, state="TASK_STATE_COMPLETED"):
    """A SendMessage reply shaped like kagent 1.0.1's: tool call, tool result and text are separate artifacts."""
    return {"jsonrpc": "2.0", "id": "1", "result": {"task": {
        "id": "task-1", "contextId": "ctx-1", "status": {"state": state},
        "artifacts": [{"artifactId": str(i), "parts": parts} for i, parts in enumerate(artifacts)]}}}


CALL = [{"data": {"name": "feature_get_user_features", "args": {"customer_id": 7}},
         "metadata": {"kagent.dev/a2a/part-type": "function_call"}}]


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
def gateway():
    """The A2A gateway; tests reach the data-agent route as gateway["data-agent"]."""
    with respx.mock(assert_all_called=False) as router:
        for agent in ("data-agent", "ml-rag-agent"):
            router.post(f"{A2A}/{agent}", name=agent).mock(
                return_value=httpx.Response(200, json=task(CALL, [{"text": f"answer of {agent}"}])))
        yield router


@pytest.fixture
def app(gateway, monkeypatch):
    monkeypatch.setattr("app.main.RETRY_PAUSE_S", 0, raising=False)
    return build(Settings(service_name="a2a-delegate", a2a_url=A2A, a2a_key="k-coordinator", a2a_timeout_s=0.2))


@asynccontextmanager
async def mcp_session(app):
    # Lifespan runs inside the test's own task: anyio task groups must exit in the task that entered them.
    async with (
        app.router.lifespan_context(app),
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://svc",
                           headers={"x-edai-caller": "coordinator"}) as hc,
        streamable_http_client("http://svc/mcp", http_client=hc) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        yield session
