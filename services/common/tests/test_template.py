"""Template app tests: probes, MCP over streamable HTTP, tool metrics, JSON logs, trace propagation, settings."""

import asyncio
import io
import json
import logging
from contextlib import asynccontextmanager

import httpx
import httpx2
import pytest
import respx
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.server.mcpserver.exceptions import ToolError
from opentelemetry import trace
from prometheus_client import REGISTRY
from pydantic import BaseModel, ValidationError

from edai_service import EdaiMCPServer, ServiceSettings, ToolFailure, create_app, record_fallback, wait_or_abandon
from edai_service.observability import JsonFormatter

server = EdaiMCPServer("demo-mcp")


class Features(BaseModel):
    customer_id: int
    orders_90d: int


@server.tool()
async def demo_lookup(customer_id: int) -> Features:
    """Return demo features for one customer."""
    if customer_id == 400:
        raise ToolError("customer_id must be positive")
    if customer_id == 404:
        raise ToolFailure("not_found", "customer 404 has no features")
    if customer_id == 500:
        raise RuntimeError("secret internal detail")
    return Features(customer_id=customer_id, orders_90d=3)


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
def svc():
    state = {"ready": True, "opened": False, "closed": False}

    @asynccontextmanager
    async def lifespan(app):
        state["opened"] = True
        yield
        state["closed"] = True

    async def db():
        if not state["ready"]:
            raise ConnectionError("down")

    async def slow():
        await asyncio.sleep(0.2 if not state["ready"] else 0)

    app = create_app(
        ServiceSettings(service_name="demo-mcp", ready_timeout_s=0.05),
        mcp_server=server,
        ready_checks={"db": db, "slow": slow},
        lifespan=lifespan,
    )

    @app.get("/v1/ping")  # a REST route added after create_app, as services do
    async def ping():
        return {"pong": True}

    return app, state


@asynccontextmanager
async def serve(app):
    # Lifespan runs inside the test's own task: anyio task groups must exit in the task that entered them.
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client,
    ):
        yield client


@asynccontextmanager
async def mcp_session(app, caller):
    transport = httpx2.ASGITransport(app=app)
    async with (
        httpx2.AsyncClient(transport=transport, base_url="http://svc", headers={"x-edai-caller": caller}) as hc,
        streamable_http_client("http://svc/mcp", http_client=hc) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        yield session


async def test_probes_and_rest_route(svc):
    app, state = svc
    async with serve(app) as client:
        await check_probes(client, state)
    assert state["opened"] and state["closed"]


async def check_probes(client, state):
    assert (await client.get("/healthz")).json() == {"status": "ok"}
    ready = await client.get("/readyz")
    assert ready.status_code == 200 and ready.json()["checks"] == {"db": "ok", "slow": "ok"}
    assert (await client.get("/v1/ping")).json() == {"pong": True}

    state["ready"] = False
    not_ready = await client.get("/readyz")
    assert not_ready.status_code == 503
    assert not_ready.json() == {"status": "not_ready", "checks": {"db": "ConnectionError", "slow": "TimeoutError"}}
    assert (await client.get("/healthz")).status_code == 200  # liveness ignores dependencies


async def test_mcp_tool_call_is_counted_per_caller(svc):
    app, _ = svc
    labels = {"server": "demo-mcp", "tool": "demo_lookup", "caller": "agent-data", "status": "ok"}
    before = sample("edai_mcp_tool_calls_total", **labels)
    before_n = sample("edai_mcp_tool_duration_seconds_count", tool="demo_lookup")

    async with serve(app) as client, mcp_session(app, "agent-data") as session:
        tools = await session.list_tools()
        result = await session.call_tool("demo_lookup", {"customer_id": 7})
        body = (await client.get("/metrics")).text

    assert [t.name for t in tools.tools] == ["demo_lookup"]
    assert not result.is_error
    assert result.structured_content == {"customer_id": 7, "orders_90d": 3}
    assert sample("edai_mcp_tool_calls_total", **labels) == before + 1
    assert sample("edai_mcp_tool_duration_seconds_count", tool="demo_lookup") == before_n + 1
    assert 'edai_mcp_tool_calls_total{caller="agent-data",server="demo-mcp",status="ok",tool="demo_lookup"}' in body
    assert 'handler="/healthz"' not in body
    # HTTP metrics label requests by route path; only the first app in a process owns them (duplicates are skipped).
    assert "/mcp" in [getattr(r, "path", None) for r in app.routes]


@pytest.mark.parametrize(
    ("tool", "args", "error_type", "tool_label"),
    [
        ("demo_lookup", {"customer_id": "abc"}, "validation", "demo_lookup"),
        ("demo_lookup", {"customer_id": 404}, "not_found", "demo_lookup"),
        ("demo_lookup", {"customer_id": 500}, "internal", "demo_lookup"),
        ("demo_lookup", {"customer_id": 400}, "tool_error", "demo_lookup"),
        ("no_such_tool", {}, "unknown_tool", "unknown"),
    ],
)
async def test_tool_failures_are_typed(svc, tool, args, error_type, tool_label):
    app, _ = svc
    err = {"tool": tool_label, "error_type": error_type}
    call = {"server": "demo-mcp", "tool": tool_label, "caller": "unknown", "status": "error"}
    before_err, before_call = sample("edai_mcp_tool_errors_total", **err), sample("edai_mcp_tool_calls_total", **call)

    async with serve(app), mcp_session(app, "Robert'); DROP TABLE") as session:  # unsafe header -> caller="unknown"
        result = await session.call_tool(tool, args)

    assert result.is_error
    assert "secret internal detail" not in result.content[0].text
    assert sample("edai_mcp_tool_errors_total", **err) == before_err + 1
    assert sample("edai_mcp_tool_calls_total", **call) == before_call + 1


def test_record_fallback():
    before = sample("edai_mcp_tool_errors_total", tool="demo_lookup", error_type="fallback_used")
    record_fallback("demo_lookup")
    assert sample("edai_mcp_tool_errors_total", tool="demo_lookup", error_type="fallback_used") == before + 1


async def test_wait_or_abandon_does_not_wait_for_a_slow_cancel():
    async def hung_query():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await asyncio.sleep(1)  # psycopg cancelling a query on a hung server
            raise ConnectionError("late failure")

    async def fast():
        return 42

    assert await wait_or_abandon(fast(), 1) == 42
    start = asyncio.get_running_loop().time()
    with pytest.raises(TimeoutError):
        await wait_or_abandon(hung_query(), 0.05)
    assert asyncio.get_running_loop().time() - start < 0.5


def test_json_log_carries_trace_ids_and_extra_fields(svc):
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter("demo-mcp"))
    log = logging.getLogger("test.json")
    log.addHandler(handler)
    try:
        log.warning("outside")
        with trace.get_tracer("test").start_as_current_span("op") as span:
            log.warning("inside %s", "span", extra={"customer_id": 42})
        try:
            raise ValueError("boom")
        except ValueError:
            log.exception("failed")
    finally:
        log.removeHandler(handler)

    outside, inside, failed = (json.loads(line) for line in stream.getvalue().splitlines())
    assert "trace_id" not in outside and outside["service"] == "demo-mcp" and outside["level"] == "WARNING"
    ctx = span.get_span_context()
    assert inside["msg"] == "inside span" and inside["customer_id"] == 42
    assert inside["trace_id"] == format(ctx.trace_id, "032x") and inside["span_id"] == format(ctx.span_id, "016x")
    assert "ValueError: boom" in failed["exc"]


@respx.mock
async def test_outgoing_httpx_call_carries_traceparent(svc):
    route = respx.get("http://kserve.local/v1/models/m").mock(return_value=httpx.Response(200, json={}))
    with trace.get_tracer("test").start_as_current_span("tool") as span:
        async with httpx.AsyncClient() as client:
            await client.get("http://kserve.local/v1/models/m")
    traceparent = route.calls.last.request.headers["traceparent"]
    assert traceparent.split("-")[1] == format(span.get_span_context().trace_id, "032x")


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("EDAI_SERVICE_NAME", "feature-mcp")
    monkeypatch.setenv("EDAI_READY_TIMEOUT_S", "1.5")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4318")
    s = ServiceSettings()
    assert (s.service_name, s.ready_timeout_s, s.otlp_endpoint) == ("feature-mcp", 1.5, "http://otel-collector:4318")
    for bad in ({"service_name": "Feature_MCP"}, {"ready_timeout_s": 0}, {"log_level": "TRACE"}):
        with pytest.raises(ValidationError):
            ServiceSettings(**bad)
