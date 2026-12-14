"""FastAPI app factory: settings, liveness/readiness probes, /metrics, tracing, and the MCP endpoint at /mcp."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from typing import Literal

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from mcp.server.transport_security import TransportSecuritySettings
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from edai_service.mcp import EdaiMCPServer
from edai_service.observability import configure_logging, configure_tracing

ReadyCheck = Callable[[], Awaitable[object]]
Lifespan = Callable[[FastAPI], AbstractAsyncContextManager[None]]


class ServiceSettings(BaseSettings):
    """Non-secret runtime settings from EDAI_* env vars. Secrets come from Vault through ESO, never from defaults."""

    model_config = SettingsConfigDict(env_prefix="EDAI_", extra="ignore", populate_by_name=True)

    service_name: str = Field(default="edai-service", pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    service_version: str = "0.0.0"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    ready_timeout_s: float = Field(default=2.0, gt=0, le=30)
    otlp_endpoint: str | None = Field(default=None, validation_alias="OTEL_EXPORTER_OTLP_ENDPOINT")


def create_app(
    settings: ServiceSettings,
    *,
    mcp_server: EdaiMCPServer | None = None,
    ready_checks: Mapping[str, ReadyCheck] | None = None,
    lifespan: Lifespan | None = None,
) -> FastAPI:
    """Build the service app. Add REST routes to the returned app; `ready_checks` gate /readyz (e.g. a Feast ping)."""
    configure_logging(settings.service_name, settings.log_level)
    checks = dict(ready_checks or {})
    mcp_app = None
    if mcp_server is not None:
        # Stateless JSON mode: any replica answers any call, so rolling updates and scale-out need no sticky sessions.
        # DNS-rebinding protection guards browsers on localhost; this server sits behind agentgateway + NetworkPolicy.
        mcp_app = mcp_server.streamable_http_app(
            streamable_http_path="/mcp",
            stateless_http=True,
            json_response=True,
            transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
        )

    @asynccontextmanager
    async def run(app: FastAPI):
        async with AsyncExitStack() as stack:
            if mcp_server is not None:
                await stack.enter_async_context(mcp_server.session_manager.run())
            if lifespan is not None:
                await stack.enter_async_context(lifespan(app))
            yield

    app = FastAPI(title=settings.service_name, version=settings.service_version, lifespan=run)

    @app.get("/healthz", include_in_schema=False)
    async def healthz() -> dict[str, str]:
        # Liveness only: a dependency outage must not make Kubernetes restart every replica.
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    async def readyz() -> JSONResponse:
        results = await asyncio.gather(
            *(asyncio.wait_for(check(), settings.ready_timeout_s) for check in checks.values()),
            return_exceptions=True,
        )
        status = {name: type(r).__name__ if isinstance(r, BaseException) else "ok" for name, r in zip(checks, results)}
        ready = all(v == "ok" for v in status.values())
        return JSONResponse({"status": "ready" if ready else "not_ready", "checks": status}, 200 if ready else 503)

    Instrumentator(excluded_handlers=["/healthz", "/readyz", "/metrics"]).instrument(app).expose(
        app, include_in_schema=False
    )
    configure_tracing(app, settings.service_name, settings.service_version, settings.otlp_endpoint)
    if mcp_app is not None:
        # Only the exact /mcp route (no SDK auth, so no middleware to keep); REST routes added later still match.
        app.router.routes.extend(mcp_app.routes)
    return app
