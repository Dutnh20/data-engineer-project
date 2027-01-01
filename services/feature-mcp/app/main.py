"""feature-mcp: REST Web API and MCP tools over the Feast online store (docs/plan/08, T36).

Run: uvicorn --factory app.main:build. Both contracts share one core, so REST and MCP answer identically.
"""

import asyncio
import logging
import time
from collections import OrderedDict
from contextlib import asynccontextmanager, suppress
from typing import Annotated, Any

from fastapi import FastAPI, Path, Request
from fastapi.responses import JSONResponse
from feast import FeatureStore
from pydantic import BaseModel, Field

from edai_service import EdaiMCPServer, ServiceSettings, ToolFailure, create_app, record_fallback, wait_or_abandon

log = logging.getLogger("feature_mcp")

CUSTOMER_ID: dict[str, Any] = {"ge": 1, "le": 2**63 - 1, "description": "Customer id (dim_customer.customer_id)"}
CHUNK_ID: dict[str, Any] = {"pattern": r"^[0-9a-f]{16}$", "description": "Chunk id: 16 lowercase hex characters"}
USER_SERVICE = "agent_customer_context"
CHUNK_FEATURES = ["document_chunks:chunk_text", "document_chunks:doc_id", "document_chunks:doc_type"]
HTTP_STATUS = {"not_found": 404, "upstream_timeout": 503, "upstream_5xx": 502}
STALE = "True when the feature store was unreachable and these are the last known values"


class Settings(ServiceSettings):
    """Settings read from environment variables."""
    feast_repo_path: str = "/repo"
    online_timeout_s: float = Field(default=0.5, gt=0, le=10)
    cold_read_timeout_s: float | None = Field(default=None, gt=0, le=10)
    cache_size: int = Field(default=10_000, ge=0, le=1_000_000)
    fallback_enabled: bool = True  # false only for the "without protection" chaos runs (docs/plan/11)


class UserFeatures(BaseModel):
    """Online features of one customer (FeatureService agent_customer_context)."""

    customer_id: int
    f_customer_total_orders_90d: int | None = Field(None, description="Orders in the last 90 days")
    f_customer_completed_orders_90d: int | None = Field(None, description="Completed orders in the last 90 days")
    f_customer_total_spend_vnd_90d: int | None = Field(None, description="Spend in the last 90 days, VND")
    f_customer_avg_order_value_vnd_90d: float | None = Field(None, description="Average order value, VND")
    f_customer_days_since_last_order: int | None = Field(None, description="Days since the last order")
    views_1h: int | None = Field(None, description="Product views in the last hour (streaming)")
    add_to_cart_1h: int | None = Field(None, description="Add-to-cart events in the last hour (streaming)")
    checkouts_1h: int | None = Field(None, description="Checkouts in the last hour (streaming)")
    distinct_products_1h: int | None = Field(None, description="Distinct products viewed in the last hour")
    stale: bool = Field(False, description=STALE)


class Chunk(BaseModel):
    """One RAG document chunk."""

    chunk_id: str
    chunk_text: str
    doc_id: str
    doc_type: str
    stale: bool = Field(False, description=STALE)


class OnlineReader:
    """Async Feast reads with a timeout and a bounded in-process last-known-good cache (R18 application layer)."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.store: Any = None  # FeatureStore, opened in the app lifespan
        self.last_read_at: float | None = None
        self.user_service: Any = None
        self.cache: OrderedDict[tuple[str, Any], dict[str, Any]] = OrderedDict()

    async def read(self, tool: str, features: Any, key: str, value: Any) -> dict[str, Any] | None:
        """Feature row for one entity, None if the entity is unknown; cached values come back with stale=True."""
        timeout = self.settings.online_timeout_s
        # Allow one connection setup on a cache miss. Keep the short deadline for stale fallback.
        now = time.monotonic()
        cold = self.last_read_at is None or now - self.last_read_at >= 30
        # Set before awaiting so a burst of misses cannot all take the longer deadline.
        self.last_read_at = now
        if cold and self.settings.cold_read_timeout_s and (key, value) not in self.cache:
            timeout = max(timeout, self.settings.cold_read_timeout_s)
        try:
            response = await wait_or_abandon(
                self.store.get_online_features_async(features=features, entity_rows=[{key: value}]),
                timeout)
        except Exception as exc:
            cached = self.cache.get((key, value)) if self.settings.fallback_enabled else None
            log.warning("online store read failed", extra={"tool": tool, "error": type(exc).__name__,
                                                            "fallback": cached is not None})
            if cached is None:
                kind = "upstream_timeout" if isinstance(exc, TimeoutError) else "upstream_5xx"
                raise ToolFailure(kind, "feature store unavailable, retry later") from exc
            record_fallback(tool)
            return {**cached, "stale": True}
        row = {name: values[0] for name, values in response.to_dict().items()}
        if all(v is None for name, v in row.items() if name != key):
            return None
        if self.settings.cache_size:
            self.cache[(key, value)] = row
            self.cache.move_to_end((key, value))
            if len(self.cache) > self.settings.cache_size:
                self.cache.popitem(last=False)
        return row


def build(settings: Settings | None = None, store: Any = None) -> FastAPI:
    """App factory; tests pass a fake store, production opens the Feast repo at settings.feast_repo_path."""
    settings = settings or Settings()
    reader = OnlineReader(settings)
    mcp = EdaiMCPServer("feature-mcp")

    async def user_features(customer_id: int) -> UserFeatures:
        row = await reader.read("feature_get_user_features", reader.user_service, "customer_id", customer_id)
        if row is None:
            raise ToolFailure("not_found", f"customer {customer_id} has no online features")
        return UserFeatures(**row)

    async def chunk(chunk_id: str) -> Chunk:
        row = await reader.read("feature_get_chunk", CHUNK_FEATURES, "chunk_id", chunk_id)
        if row is None:
            raise ToolFailure("not_found", f"chunk {chunk_id} does not exist")
        return Chunk(**row)

    @mcp.tool()
    async def feature_get_user_features(customer_id: Annotated[int, Field(**CUSTOMER_ID)]) -> UserFeatures:
        """Online features of one customer: 90-day order history (daily batch) and last-hour clickstream
        (streaming). Fails with not_found for an unknown customer."""
        return await user_features(customer_id)

    @mcp.tool()
    async def feature_get_chunk(chunk_id: Annotated[str, Field(**CHUNK_ID)]) -> Chunk:
        """Text and source document of one RAG chunk, by a chunk_id returned from rag_search_chunks."""
        return await chunk(chunk_id)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        reader.store = store or await asyncio.to_thread(FeatureStore, repo_path=settings.feast_repo_path)
        # An unreachable registry or a missing feature service fails start-up, so helm --atomic rolls back.
        reader.user_service = await asyncio.to_thread(reader.store.get_feature_service, USER_SERVICE)
        await reader.store.initialize()
        # One read before the pod turns Ready: the first read on new connections takes ~0.4 s, close to the 0.5 s
        # timeout, and a new pod has no cache to fall back on. Best effort: real reads handle an outage.
        with suppress(Exception):
            await wait_or_abandon(reader.store.get_online_features_async(
                features=reader.user_service, entity_rows=[{"customer_id": 1}]), 10)
        try:
            yield
        finally:
            await reader.store.close()

    # No dependency readiness check: during a store outage the cache must keep serving, not drop every replica.
    app = create_app(settings, mcp_server=mcp, lifespan=lifespan)

    @app.exception_handler(ToolFailure)
    async def tool_failure(request: Request, exc: ToolFailure) -> JSONResponse:
        return JSONResponse({"error": exc.error_type, "detail": str(exc)}, HTTP_STATUS[exc.error_type])

    @app.get("/v1/users/{customer_id}/features")
    async def get_user_features(customer_id: Annotated[int, Path(**CUSTOMER_ID)]) -> UserFeatures:
        return await user_features(customer_id)

    @app.get("/v1/chunks/{chunk_id}")
    async def get_chunk(chunk_id: Annotated[str, Path(**CHUNK_ID)]) -> Chunk:
        return await chunk(chunk_id)

    return app
