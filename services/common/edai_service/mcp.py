"""MCP server with per-tool Prometheus metrics (R51): calls by calling agent, typed failures, latency."""

import asyncio
import re
import time
from collections.abc import Awaitable
from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError, UnexpectedToolError
from prometheus_client import Counter, Histogram
from pydantic import ValidationError

# agentgateway sets this header from the authenticated agent identity; clients cannot be trusted to send it.
CALLER_HEADER = "x-edai-caller"
_CALLER = re.compile(r"[a-z0-9][a-z0-9_.-]{0,62}")

TOOL_CALLS = Counter("edai_mcp_tool_calls_total", "MCP tool calls", ["server", "tool", "caller", "status"])
TOOL_ERRORS = Counter("edai_mcp_tool_errors_total", "MCP tool failures and fallbacks by type", ["tool", "error_type"])
TOOL_DURATION = Histogram("edai_mcp_tool_duration_seconds", "MCP tool call latency", ["tool"])


class ToolFailure(ToolError):
    """An anticipated failure the agent can act on. The message reaches the agent; error_type becomes the label."""

    def __init__(self, error_type: Literal["not_found", "upstream_timeout", "upstream_5xx", "model_unavailable"],
                 message: str):
        super().__init__(message)
        self.error_type = error_type


async def wait_or_abandon[T](aw: Awaitable[T], timeout: float) -> T:
    """Result of `aw`, or TimeoutError after `timeout` seconds; the late call is cancelled but not awaited.

    Not asyncio.wait_for: it awaits the cancellation, and psycopg spends ~10 s cancelling a query on a hung server.
    """
    task = asyncio.ensure_future(aw)
    done, _ = await asyncio.wait({task}, timeout=timeout)
    if not done:
        task.cancel()
        task.add_done_callback(lambda t: t.cancelled() or t.exception())  # consume a late error silently
        raise TimeoutError
    return task.result()


def record_fallback(tool: str) -> None:
    """Count an answer served from the last-known-good cache (a degraded success, not a failed call)."""
    TOOL_ERRORS.labels(tool, "fallback_used").inc()


def classify(exc: BaseException) -> str:
    """Map what MCPServer.call_tool raised to a bounded error_type label."""
    if isinstance(exc, UnexpectedToolError) or not isinstance(exc, ToolError):
        return "internal"
    if isinstance(exc.__cause__, ToolFailure):
        return exc.__cause__.error_type
    if isinstance(exc.__cause__, ValidationError):
        return "validation"
    if exc.__cause__ is None and str(exc).startswith("Unknown tool"):
        return "unknown_tool"
    return "tool_error"


class EdaiMCPServer(MCPServer):
    """MCPServer whose every tools/call is counted, typed and timed. The SDK still turns errors into isError results."""

    async def call_tool(self, name: str, arguments: dict[str, Any], context: Any = None) -> Any:
        """Call the tool and record metrics and a log line per caller (from the header, only if well-formed)."""
        headers = context.headers if context is not None else None
        raw = (headers or {}).get(CALLER_HEADER, "")
        caller = raw if _CALLER.fullmatch(raw) else "unknown"
        start = time.perf_counter()
        try:
            result = await super().call_tool(name, arguments, context)
        except Exception as exc:
            error_type = classify(exc)
            tool = "unknown" if error_type == "unknown_tool" else name  # client-chosen names must not become labels
            TOOL_ERRORS.labels(tool, error_type).inc()
            TOOL_CALLS.labels(self.name, tool, caller, "error").inc()
            TOOL_DURATION.labels(tool).observe(time.perf_counter() - start)
            raise
        TOOL_CALLS.labels(self.name, name, caller, "ok").inc()
        TOOL_DURATION.labels(name).observe(time.perf_counter() - start)
        return result
