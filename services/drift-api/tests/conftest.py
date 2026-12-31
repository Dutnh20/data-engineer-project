"""Fixtures: a small drift profile (two features and the prediction), the app, and KServe inference events."""

import json
from contextlib import asynccontextmanager

import httpx
import numpy as np
import pytest
from prometheus_client import REGISTRY

from app.main import Settings, build
from ml import drift

RNG = np.random.default_rng(0)
NAMES = ["orders", "days"]
REQUEST, RESPONSE = "org.kubeflow.serving.inference.request", "org.kubeflow.serving.inference.response"


def rows(n, orders=3.0, days=30.0, seed=1):
    """n model inputs; the defaults follow the reference distribution."""
    rng = np.random.default_rng(seed)
    return [{"orders": float(o), "days": float(d)}
            for o, d in zip(rng.poisson(orders, n), rng.normal(days, 5, n))]


def sample(name, **labels):
    """Current value of a Prometheus sample, None when it does not exist."""
    return REGISTRY.get_sample_value(name, labels)


@pytest.fixture(scope="session")
def profile_path(tmp_path_factory):
    path = tmp_path_factory.mktemp("profile") / "profile.json"
    path.write_text(json.dumps(drift.profile({
        "orders": RNG.poisson(3.0, 20_000), "days": RNG.normal(30, 5, 20_000), "prediction": RNG.beta(2, 8, 20_000)})))
    return str(path)


@pytest.fixture
def settings(profile_path):
    return Settings(service_name="drift-api", profile_path=profile_path, model_version="13", window_rows=1_000)


@pytest.fixture
def app(settings):
    return build(settings)


@asynccontextmanager
async def running(app):
    """HTTP client on the running app."""
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client,
    ):
        yield client


async def send(client, kind, body):
    """Deliver one CloudEvent the way a Knative Trigger does (binary mode: attributes in ce-* headers)."""
    return await client.post("/events", json=body, headers={
        "ce-specversion": "1.0", "ce-type": kind, "ce-id": "1", "ce-source": "http://localhost:9081/"})
