"""ml-mcp: MCP tool `ml_predict_purchase`, online features -> KServe purchase model (docs/plan/06, T38).

Run: uvicorn --factory app.main:build. KServe V1 contract, which the T26 predictor serves:
    POST {kserve_url}/v1/models/{model_name}:predict   {"instances": [{"<feature>": number | null, ...}]}
    -> {"predictions": [<probability>], "model_version": "<MLflow model version>"}
Features travel by name, so the predictor orders them by the trained model's own feature_names_in_;
null means missing and becomes NaN in the predictor.
"""

import asyncio
import logging
import math
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import Annotated, Any

import httpx
from fastapi import FastAPI
from feast import FeatureStore
from feast.online_response import TIMESTAMP_POSTFIX
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from edai_service import EdaiMCPServer, ServiceSettings, ToolFailure, create_app, wait_or_abandon

log = logging.getLogger("ml_mcp")

MODEL_SERVICE = "purchase_model_v1"  # the feature service the model is trained on (feature_repo/definitions.py)
CUSTOMER_ID: dict[str, Any] = {"ge": 1, "le": 2**63 - 1, "description": "Customer id (dim_customer.customer_id)"}
Probability = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]


class Settings(ServiceSettings):
    """Settings read from environment variables."""
    feast_repo_path: str = "/repo"
    online_timeout_s: float = Field(default=0.5, gt=0, le=10)
    kserve_url: str = "http://purchase-propensity-predictor.kserve-models.svc.cluster.local"
    model_name: str = Field(default="purchase-propensity", pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    kserve_timeout_s: float = Field(default=1.0, gt=0, le=30)


class Prediction(BaseModel):
    """7-day purchase propensity of one customer."""

    customer_id: int
    probability: float = Field(description="Probability of at least one completed order in the next 7 days")
    model_version: str = Field(description="Version of the purchase-propensity model that answered")
    features_as_of: datetime = Field(description="Event time of the oldest feature used (UTC)")


class KServeReply(BaseModel):
    """KServe reply, strictly typed before it is trusted."""
    model_config = ConfigDict(strict=True)  # 0.5 or 1, never "0.5" or true

    predictions: list[Probability] = Field(min_length=1, max_length=1)
    model_version: str = Field(min_length=1)


def to_instance(row: dict[str, Any], names: list[str]) -> dict[str, Any]:
    """Model input: exactly `names`, in that order. NaN/inf become null (missing): JSON cannot carry them."""
    instance = {}
    for name in names:
        value = row.get(name)
        instance[name] = value if value is None or math.isfinite(value) else None
    return instance


def build(settings: Settings | None = None, store: Any = None) -> FastAPI:
    """App factory; tests pass a fake store, production opens the Feast repo at settings.feast_repo_path."""
    settings = settings or Settings()
    state: dict[str, Any] = {}
    mcp = EdaiMCPServer("ml-mcp")

    async def read_features(customer_id: int) -> dict[str, list[Any]]:
        try:
            response = await wait_or_abandon(state["store"].get_online_features_async(
                features=state["service"], entity_rows=[{"customer_id": customer_id}]), settings.online_timeout_s)
        except Exception as exc:
            log.warning("online store read failed", exc_info=True)
            kind = "upstream_timeout" if isinstance(exc, TimeoutError) else "upstream_5xx"
            raise ToolFailure(kind, "feature store unavailable, retry later") from exc
        return response.to_dict(include_event_timestamps=True)

    async def predict(instance: dict[str, Any]) -> KServeReply:
        try:
            async with asyncio.timeout(settings.kserve_timeout_s):
                reply = await state["client"].post(f"/v1/models/{settings.model_name}:predict",
                                                   json={"instances": [instance]})
            reply.raise_for_status()
            return KServeReply.model_validate_json(reply.content)
        except (TimeoutError, httpx.HTTPError, ValidationError) as exc:
            log.warning("model call failed", exc_info=True)
            raise ToolFailure("model_unavailable", "purchase model unavailable, no prediction made") from exc

    @mcp.tool()
    async def ml_predict_purchase(customer_id: Annotated[int, Field(**CUSTOMER_ID)]) -> Prediction:
        """Probability that a customer places at least one completed order in the next 7 days, from the customer's
        online features and the production purchase model. Fails with not_found for an unknown customer, and with
        model_unavailable when the model cannot answer: then say no prediction is available, never estimate one."""
        data = await read_features(customer_id)
        instance = to_instance({name: values[0] for name, values in data.items()}, state["names"])
        if all(v is None for v in instance.values()):
            raise ToolFailure("not_found", f"customer {customer_id} has no online features")
        reply = await predict(instance)
        as_of = min(data[name + TIMESTAMP_POSTFIX][0] for name, v in instance.items() if v is not None)
        return Prediction(customer_id=customer_id, probability=reply.predictions[0],
                          model_version=reply.model_version, features_as_of=datetime.fromtimestamp(as_of, UTC))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        state["store"] = store or await asyncio.to_thread(FeatureStore, repo_path=settings.feast_repo_path)
        # A missing feature service fails start-up (helm --atomic rolls back). KServe is not a readiness check:
        # while the model is down the pod must stay Ready to answer model_unavailable.
        state["service"] = await asyncio.to_thread(state["store"].get_feature_service, MODEL_SERVICE)
        state["names"] = [f.name for p in state["service"].feature_view_projections for f in p.features]
        await state["store"].initialize()
        with suppress(Exception):  # warm the connections before Ready (as feature-mcp); real reads handle outages
            await wait_or_abandon(state["store"].get_online_features_async(
                features=state["service"], entity_rows=[{"customer_id": 1}]), 10)
        try:
            async with httpx.AsyncClient(base_url=settings.kserve_url) as client:
                state["client"] = client
                yield
        finally:
            await state["store"].close()

    return create_app(settings, mcp_server=mcp, lifespan=lifespan)
