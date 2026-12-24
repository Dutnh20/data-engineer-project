"""Wiring tests (T40, R30): what create_app, configure_logging and configure_tracing set up, checked from a clean state.

mutmut forks every mutant run from a process where the clean run already set the global tracer provider, instrumented
httpx and configured logging. Each test resets that state first, so a mutant that skips the setup cannot pass on
leftovers.
"""

import asyncio
import gc
import json
import logging
import re
from datetime import UTC, datetime

import httpx
import pytest
from fastapi import FastAPI
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http import trace_exporter
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult
from opentelemetry.util._once import Once
from prometheus_client import REGISTRY

from edai_service import EdaiMCPServer, ServiceSettings, ToolFailure, create_app, wait_or_abandon
from edai_service.mcp import classify
from edai_service.observability import JsonFormatter, configure_logging, configure_tracing

UVICORN = ("uvicorn", "uvicorn.error", "uvicorn.access")
server = EdaiMCPServer("wiring-mcp")


@server.tool()
async def whoami(ctx: Context) -> str:
    """The caller header this tool sees, so a dropped context shows up."""
    return (ctx.headers or {}).get("x-edai-caller", "none")


@server.tool()
async def lookup(customer_id: int) -> int:
    """Fails with not_found for 404."""
    if customer_id == 404:
        raise ToolFailure("not_found", "customer 404 has no features")
    return customer_id


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
def clean_logging():
    root, loggers = logging.getLogger(), [logging.getLogger(n) for n in UVICORN]
    saved = root.handlers[:], root.level, [(lg.handlers[:], lg.propagate) for lg in loggers]
    root.setLevel(logging.WARNING)
    root.addHandler(logging.NullHandler())  # basicConfig without force would keep this and add nothing
    for lg in loggers:
        lg.addHandler(logging.NullHandler())
        lg.propagate = False
    yield
    root.handlers[:], root.level = saved[0], saved[1]
    for lg, (handlers, propagate) in zip(loggers, saved[2]):
        lg.handlers[:], lg.propagate = handlers, propagate


@pytest.fixture
def clean_tracing(monkeypatch):
    """No global tracer provider, httpx not instrumented, OTLP exporter replaced by one that records spans."""
    exporters = []

    class RecordingExporter(SpanExporter):
        def __init__(self, endpoint):
            self.endpoint, self.spans = endpoint, []
            exporters.append(self)

        def export(self, spans):
            self.spans.extend(spans)
            return SpanExportResult.SUCCESS

    monkeypatch.setattr(trace_exporter, "OTLPSpanExporter", RecordingExporter)
    saved = trace._TRACER_PROVIDER, trace._TRACER_PROVIDER_SET_ONCE
    trace._TRACER_PROVIDER, trace._TRACER_PROVIDER_SET_ONCE = None, Once()
    HTTPXClientInstrumentor().uninstrument()
    yield exporters
    provider = trace.get_tracer_provider()
    if isinstance(provider, TracerProvider):
        provider.shutdown()
    trace._TRACER_PROVIDER, trace._TRACER_PROVIDER_SET_ONCE = saved
    HTTPXClientInstrumentor().uninstrument()
    HTTPXClientInstrumentor().instrument()  # back on the restored provider for the other tests


def test_json_formatter_fields():
    record = logging.makeLogRecord({"name": "edai.test", "msg": "giỏ hàng %s", "args": (3,), "levelname": "INFO",
                                    "created": 1767225600.123, "when": datetime(2026, 1, 1, tzinfo=UTC)})
    line = JsonFormatter("svc").format(record)
    out = json.loads(line)
    assert out["ts"] == "2026-01-01T00:00:00.123+00:00"
    assert (out["logger"], out["msg"], out["service"]) == ("edai.test", "giỏ hàng 3", "svc")
    assert out["when"] == "2026-01-01 00:00:00+00:00"  # non-JSON extras go through str()
    assert "giỏ hàng" in line  # UTF-8 kept for Kibana, not \u escapes


def test_configure_logging_sends_json_to_stdout(clean_logging, capsys):
    configure_logging("log-mcp", "DEBUG")
    assert logging.getLogger().level == logging.DEBUG
    for name in UVICORN:
        assert logging.getLogger(name).handlers == [] and logging.getLogger(name).propagate is True
    logging.getLogger("uvicorn.access").debug("GET /v1/ping")
    out = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert (out["service"], out["logger"], out["msg"]) == ("log-mcp", "uvicorn.access", "GET /v1/ping")


async def test_configure_tracing_exports_spans_and_skips_probes(clean_tracing):
    app = FastAPI()
    app.get("/healthz")(lambda: {})
    app.get("/v1/x")(lambda: {})
    configure_tracing(app, "trace-mcp", "1.2.3", "http://collector:4318/")

    provider = trace.get_tracer_provider()
    assert isinstance(provider, TracerProvider)
    assert {k: provider.resource.attributes[k] for k in ("service.name", "service.version")} == {
        "service.name": "trace-mcp", "service.version": "1.2.3"}
    [exporter] = clean_tracing
    assert exporter.endpoint == "http://collector:4318/v1/traces"
    assert HTTPXClientInstrumentor().is_instrumented_by_opentelemetry

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client:
        await client.get("/healthz")
        await client.get("/v1/x")
    provider.force_flush()
    routes = {s.attributes.get("http.route") for s in exporter.spans}
    assert "/v1/x" in routes and "/healthz" not in routes


async def test_create_app_wiring(clean_logging, clean_tracing):
    settings = ServiceSettings(service_name="wired-mcp", service_version="1.2.3", log_level="DEBUG",
                               otlp_endpoint="http://collector:4318")
    app = create_app(settings, mcp_server=server)
    app.get("/v1/ping")(lambda: {"pong": True})

    root = logging.getLogger()
    assert root.level == logging.DEBUG and root.handlers[0].formatter.service == "wired-mcp"
    attrs = trace.get_tracer_provider().resource.attributes
    assert (attrs["service.name"], attrs["service.version"]) == ("wired-mcp", "1.2.3")
    assert [e.endpoint for e in clean_tracing] == ["http://collector:4318/v1/traces"]
    schema = app.openapi()
    assert schema["info"]["title"] == "wired-mcp" and schema["info"]["version"] == "1.2.3"
    assert not {"/metrics", "/healthz", "/readyz"} & set(schema["paths"])

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client,
    ):
        for path in ("/healthz", "/readyz", "/metrics", "/v1/ping"):
            await client.get(path)
        metrics = (await client.get("/metrics")).text
        # Stateless JSON mode: a bare tools/list without initialize or session id gets a plain JSON answer.
        r = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                              headers={"accept": "application/json, text/event-stream"})

    # Only the first app in a process owns the shared HTTP metrics, so the exclusion is checked on this app's middleware.
    [prom] = [m for m in app.user_middleware if m.cls.__name__ == "PrometheusInstrumentatorMiddleware"]
    assert sorted(p.pattern for p in prom.kwargs["excluded_handlers"]) == ["/healthz", "/metrics", "/readyz"]
    assert not re.search(r'handler="/(healthz|readyz|metrics)"', metrics)
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/json")
    assert sorted(t["name"] for t in r.json()["result"]["tools"]) == ["lookup", "whoami"]


async def test_create_app_without_mcp_server():
    app = create_app(ServiceSettings(service_name="rest-only"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client:
        assert (await client.post("/mcp", json={})).status_code == 404


async def test_call_tool_without_request_context():
    """In-process calls (no HTTP request) count as caller "unknown" and keep latency and labels right."""
    ok = {"server": "wiring-mcp", "tool": "lookup", "caller": "unknown", "status": "ok"}
    before_ok = sample("edai_mcp_tool_calls_total", **ok)
    before = {s: sample(f"edai_mcp_tool_duration_seconds_{s}", tool="lookup") for s in ("count", "sum")}

    await server.call_tool("lookup", {"customer_id": 7})
    with pytest.raises(ToolError):
        await server.call_tool("lookup", {"customer_id": 404})

    assert sample("edai_mcp_tool_calls_total", **ok) == before_ok + 1
    assert sample("edai_mcp_tool_duration_seconds_count", tool="lookup") == before["count"] + 2
    assert 0 <= sample("edai_mcp_tool_duration_seconds_sum", tool="lookup") - before["sum"] < 5


async def test_tools_get_the_request_context():
    app = create_app(ServiceSettings(service_name="ctx-mcp"), mcp_server=server)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client,
    ):
        r = await client.post("/mcp", headers={"accept": "application/json, text/event-stream",
                                               "x-edai-caller": "agent-ml"},
                              json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                    "params": {"name": "whoami", "arguments": {}}})
    assert r.json()["result"]["structuredContent"] == {"result": "agent-ml"}


def test_tool_failure_and_classify():
    assert str(ToolFailure("not_found", "customer 1 has no features")) == "customer 1 has no features"
    assert classify(ToolError("bad input")) == "tool_error"  # no cause, not "Unknown tool ..."
    assert classify(ToolError("Unknown tool: x")) == "unknown_tool"


async def test_wait_or_abandon_consumes_the_late_error():
    loop = asyncio.get_running_loop()
    reported = []
    loop.set_exception_handler(lambda _, context: reported.append(context["message"]))

    async def hung():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await asyncio.sleep(0.05)
            raise ConnectionError("late failure") from None

    try:
        await wait_or_abandon(hung(), 0.01)
    except TimeoutError:
        pass
    await asyncio.sleep(0.2)  # the abandoned task fails now
    gc.collect()
    loop.set_exception_handler(None)
    assert reported == []  # not "Task exception was never retrieved"
