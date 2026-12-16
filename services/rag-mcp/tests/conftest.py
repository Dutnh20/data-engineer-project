"""Fixtures: a fake Feast store (mocked vector search), a fake encoder, the app under its lifespan, an MCP session."""

from contextlib import asynccontextmanager
from unittest.mock import MagicMock

import httpx
import httpx2
import numpy as np
import pytest
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from prometheus_client import REGISTRY

from app.main import Settings, build

# Feast returns rows out of distance order (see app.main.to_hits); the fake does the same.
RAW = {"chunk_id": ["c2", "c1", "c3"], "doc_id": ["faq-coupon", "shipping-ha-noi", "returns-home"],
       "doc_type": ["faq", "shipping_policy", "returns_policy"],
       "chunk_text": ["Mã DEMO10 giảm 10%", "Phí giao hàng tới Ha Noi", "Đổi trả đồ gia dụng"],
       "distance": [0.30, 0.10, 0.45]}


class Encoder:
    """Stands in for SentenceTransformer.encode: records inputs, returns a unit vector per text."""

    def __init__(self):
        self.calls = []

    def encode(self, texts, **kwargs):
        self.calls.append((texts, kwargs))
        return np.full((len(texts), 384), 1 / np.sqrt(384), dtype=np.float32)


class Response:
    def __init__(self, data):
        self.data = data

    def to_dict(self):
        return self.data


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


@pytest.fixture
def store():
    fake = MagicMock()
    fake.retrieve_online_documents_v2.side_effect = lambda **kw: Response({k: v[:kw["top_k"]] for k, v in RAW.items()})
    return fake


@pytest.fixture
def encoder():
    return Encoder()


@pytest.fixture
def settings():
    return Settings(service_name="rag-mcp", search_timeout_s=0.2)


@pytest.fixture
def app(settings, store, encoder):
    # Tests open it with `running(app)`: an async fixture would tear down in another task.
    return build(settings, store, encoder)


@asynccontextmanager
async def running(app):
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client,
    ):
        yield client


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
