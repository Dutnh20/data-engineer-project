"""Shared template for the EDAI-2 MCP services: FastAPI app, probes, metrics, JSON logs, tracing, MCP mount."""

from edai_service.app import ServiceSettings, create_app
from edai_service.mcp import (
    CALLER_HEADER,
    TOOL_CALLS,
    TOOL_DURATION,
    TOOL_ERRORS,
    EdaiMCPServer,
    ToolFailure,
    record_fallback,
    wait_or_abandon,
)

__all__ = [
    "CALLER_HEADER",
    "TOOL_CALLS",
    "TOOL_DURATION",
    "TOOL_ERRORS",
    "EdaiMCPServer",
    "ServiceSettings",
    "ToolFailure",
    "create_app",
    "record_fallback",
    "wait_or_abandon",
]
