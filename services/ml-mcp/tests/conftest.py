"""Fixtures: a fake Feast store (purchase_model_v1 reads), a mocked KServe predictor (respx), the app, an MCP session."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import httpx2
import pytest
import respx
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from prometheus_client import REGISTRY

from app.main import Settings, build

KSERVE = "http://kserve.test"
PREDICT = f"{KSERVE}/v1/models/purchase-propensity:predict"
NAMES = ["f_customer_total_orders_90d", "f_customer_completed_orders_90d", "f_customer_total_spend_vnd_90d",
         "f_customer_avg_order_value_vnd_90d", "f_customer_days_since_last_order"]
AS_OF = int(datetime(2026, 12, 6, tzinfo=UTC).timestamp())
DAY = 86_400
USERS = {  # customer_id -> (feature values, event timestamps in seconds), in NAMES order
    7: ([12, 10, 4_500_000, 375_000.0, 3], [AS_OF] * 5),
    9: ([1, 0, None, float("nan"), 40], [AS_OF - DAY, AS_OF, 0, AS_OF, AS_OF]),  # one missing, one NaN
}


class Response:
    def __init__(self, customer_id):
        self.customer_id = customer_id

    def to_dict(self, include_event_timestamps=False):
        """Mimic Feast: the entity key plus every feature, None for unknown entities; `<name>__ts` on request."""
        values, stamps = USERS.get(self.customer_id, ([None] * len(NAMES), [0] * len(NAMES)))
        out = {"customer_id": [self.customer_id], **{n: [v] for n, v in zip(NAMES, values)}}
        if include_event_timestamps:
            out |= {"customer_id__ts": [0], **{f"{n}__ts": [t] for n, t in zip(NAMES, stamps)}}
        return out


async def online_read(features, entity_rows):
    return Response(entity_rows[0]["customer_id"])


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
def store():
    fake = MagicMock()
    fake.initialize, fake.close = AsyncMock(), AsyncMock()
    fake.get_feature_service.return_value = SimpleNamespace(
        feature_view_projections=[SimpleNamespace(features=[SimpleNamespace(name=n) for n in NAMES])])
    fake.get_online_features_async = AsyncMock(side_effect=online_read)
    return fake


@pytest.fixture
def kserve():
    """The KServe predictor; tests reach the routes as kserve["predict"] and kserve["explain"]."""
    with respx.mock(assert_all_called=False) as router:
        router.post(PREDICT, name="predict").mock(
            return_value=httpx.Response(200, json={"predictions": [0.42], "model_version": "3"}))
        router.post(PREDICT.replace(":predict", ":explain"), name="explain")
        yield router


@pytest.fixture
def settings():
    return Settings(service_name="ml-mcp", kserve_url=KSERVE, online_timeout_s=0.05, kserve_timeout_s=0.2)


@pytest.fixture
def app(settings, store, kserve):
    # Tests open it with `async with running(app)`: an async fixture would tear down in another task.
    return build(settings, store)


@asynccontextmanager
async def running(app):
    # Lifespan runs inside the test's own task: anyio task groups must exit in the task that entered them.
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client,
    ):
        yield client


@asynccontextmanager
async def mcp_session(app, caller="agent-ml"):
    async with (
        running(app),
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://svc",
                           headers={"x-edai-caller": caller}) as hc,
        streamable_http_client("http://svc/mcp", http_client=hc) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        yield session
