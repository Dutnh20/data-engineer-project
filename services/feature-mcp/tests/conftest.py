"""Fixtures: a fake Feast store (mocked async reads), the app under its lifespan, and an MCP client session."""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock

import httpx
import httpx2
import pytest
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from prometheus_client import REGISTRY

from app.main import Settings, UserFeatures, build

MAX_KNOWN = 1_000_000
USER_NAMES = [n for n in UserFeatures.model_fields if n not in ("customer_id", "stale")]
USERS = {
    7: dict(zip(USER_NAMES, [12, 10, 4_500_000, 375_000.0, 3, 7, 2, 1, 5])),
    MAX_KNOWN: dict(zip(USER_NAMES, [1, 1, 99_000, 99_000.0, 40, None, None, None, None])),  # no recent clickstream
}
CHUNK_ID = "0123456789abcdef"
CHUNKS = {CHUNK_ID: {"chunk_text": "Đổi trả trong 7 ngày.", "doc_id": "policy-returns", "doc_type": "policy"}}


class Response:
    def __init__(self, data):
        self.data = data

    def to_dict(self):
        return self.data


async def online_read(features, entity_rows):
    """Mimic Feast: the entity key column plus every requested feature, None for unknown entities."""
    ((key, value),) = entity_rows[0].items()
    table, names = (USERS, USER_NAMES) if key == "customer_id" else (CHUNKS, [f.split(":")[1] for f in features])
    row = table.get(value)
    return Response({key: [value], **{n: [row[n] if row else None] for n in names}})


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
def store():
    fake = MagicMock()
    fake.initialize, fake.close = AsyncMock(), AsyncMock()
    fake.get_online_features_async = AsyncMock(side_effect=online_read)
    return fake


@pytest.fixture
def settings():
    return Settings(service_name="feature-mcp", online_timeout_s=0.05, cache_size=100)


@asynccontextmanager
async def running(app):
    # Lifespan runs inside the test's own task: anyio task groups must exit in the task that entered them.
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client,
    ):
        yield client


@pytest.fixture
def app(settings, store):
    # Tests open it with `async with running(app)`: an async fixture would tear down in another task.
    return build(settings, store)


@asynccontextmanager
async def mcp_session(app, caller="agent-data"):
    async with (
        running(app),
        httpx2.AsyncClient(transport=httpx2.ASGITransport(app=app), base_url="http://svc",
                           headers={"x-edai-caller": caller}) as hc,
        streamable_http_client("http://svc/mcp", http_client=hc) as streams,
        ClientSession(streams[0], streams[1]) as session,
    ):
        await session.initialize()
        yield session
