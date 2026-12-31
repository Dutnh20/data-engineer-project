"""ml-mcp: MCP tool `ml_predict_purchase` and REST `/v1/customers/{id}/purchase-propensity`: online features -> KServe
purchase model (docs/plan/06, T38). Both contracts share one core, so REST and MCP answer identically.
REST `.../purchase-propensity/explanation` adds why: the TreeSHAP share of every feature.

Run: uvicorn --factory app.main:build. KServe V1 contract, which the T26 predictor serves:
    POST {kserve_url}/v1/models/{model_name}:predict   {"instances": [{"<feature>": number | null, ...}]}
    -> {"predictions": [<probability>], "model_version": "<MLflow model version>"}
    :explain takes the same body and adds "explanations": [{"base": log-odds, "contributions": {"<feature>": log-odds}}]
Features travel by name, so the predictor orders them by the trained model's own feature_names_in_;
null means missing and becomes NaN in the predictor.
"""

import asyncio
import logging
import math
import time
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import Annotated, Any, TypeVar

import httpx
from fastapi import FastAPI, Path, Request
from fastapi.responses import JSONResponse
from feast import FeatureStore
from feast.online_response import TIMESTAMP_POSTFIX
from prometheus_client import Histogram
from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, ValidationError

from edai_service import EdaiMCPServer, ServiceSettings, ToolFailure, create_app, wait_or_abandon

log = logging.getLogger("ml_mcp")

MODEL_SERVICE = "purchase_model_v1"  # the feature service the model is trained on (feature_repo/definitions.py)
CUSTOMER_ID: dict[str, Any] = {"ge": 1, "le": 2**63 - 1, "description": "Customer id (dim_customer.customer_id)"}
HTTP_STATUS = {"not_found": 404, "upstream_timeout": 503, "upstream_5xx": 502, "model_unavailable": 503}
# By model_version: with two versions behind one route these compare them (A/B dashboard).
PROBABILITY = Histogram("edai_purchase_probability", "Predicted purchase probability", ["model_version"],
                        buckets=[i / 10 for i in range(1, 11)])
MODEL_SECONDS = Histogram("edai_purchase_model_seconds", "Duration of successful model calls", ["model_version"],
                          buckets=(.005, .01, .02, .03, .05, .075, .1, .2, .5, 1))
Probability = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]


class Settings(ServiceSettings):
    """Settings read from environment variables."""
    feast_repo_path: str = "/repo"
    online_timeout_s: float = Field(default=0.5, gt=0, le=10)
    kserve_url: str = "http://purchase-propensity-predictor.kserve-models.svc.cluster.local"
    model_name: str = Field(default="purchase-propensity", pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")
    kserve_timeout_s: float = Field(default=1.0, gt=0, le=30)


class Failure(BaseModel):
    """Body of every REST error except 422."""

    error: str = Field(description="Error type, the same names as the MCP tool uses")
    detail: str


REST_ERRORS: dict[int | str, dict[str, Any]] = {
    404: {"model": Failure, "description": "The customer has no online features"},
    502: {"model": Failure, "description": "The feature store failed"},
    503: {"model": Failure, "description": "The feature store or the model did not answer in time"},
}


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


Reply = TypeVar("Reply", bound=KServeReply)


class Shares(BaseModel):
    """Contribution of every feature to one prediction, in log-odds."""
    model_config = ConfigDict(strict=True)

    base: FiniteFloat
    contributions: dict[str, FiniteFloat]


class KServeExplanation(KServeReply):
    """KServe :explain reply."""

    explanations: list[Shares] = Field(min_length=1, max_length=1)


class Reason(BaseModel):
    """One feature of an explanation."""

    feature: str
    value: float | None = Field(description="Value the model saw; null means missing")
    effect: float = Field(description="Change of the log-odds of buying: above 0 raises the probability, below 0 lowers it")


class Explanation(Prediction):
    """A prediction and its reasons, strongest first."""

    base_probability: float = Field(description="Probability before the features of this customer are looked at")
    reasons: list[Reason]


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

    async def ask_model(verb: str, reply_type: type[Reply], instance: dict[str, Any]) -> Reply:
        started = time.perf_counter()
        try:
            async with asyncio.timeout(settings.kserve_timeout_s):
                reply = await state["client"].post(f"/v1/models/{settings.model_name}:{verb}",
                                                   json={"instances": [instance]})
            reply.raise_for_status()
            answer = reply_type.model_validate_json(reply.content)
        except (TimeoutError, httpx.HTTPError, ValidationError) as exc:
            log.warning("model call failed", exc_info=True)
            raise ToolFailure("model_unavailable", "purchase model unavailable, no prediction made") from exc
        MODEL_SECONDS.labels(answer.model_version).observe(time.perf_counter() - started)
        PROBABILITY.labels(answer.model_version).observe(answer.predictions[0])
        return answer

    async def load_instance(customer_id: int) -> tuple[dict[str, Any], datetime]:
        data = await read_features(customer_id)
        instance = to_instance({name: values[0] for name, values in data.items()}, state["names"])
        if all(v is None for v in instance.values()):
            raise ToolFailure("not_found", f"customer {customer_id} has no online features")
        as_of = min(data[name + TIMESTAMP_POSTFIX][0] for name, v in instance.items() if v is not None)
        return instance, datetime.fromtimestamp(as_of, UTC)

    async def purchase_propensity(customer_id: int) -> Prediction:
        instance, as_of = await load_instance(customer_id)
        reply = await ask_model("predict", KServeReply, instance)
        return Prediction(customer_id=customer_id, probability=reply.predictions[0],
                          model_version=reply.model_version, features_as_of=as_of)

    @mcp.tool()
    async def ml_predict_purchase(customer_id: Annotated[int, Field(**CUSTOMER_ID)]) -> Prediction:
        """Probability that a customer places at least one completed order in the next 7 days, from the customer's
        online features and the production purchase model. Fails with not_found for an unknown customer, and with
        model_unavailable when the model cannot answer: then say no prediction is available, never estimate one."""
        return await purchase_propensity(customer_id)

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

    app = create_app(settings, mcp_server=mcp, lifespan=lifespan)

    @app.exception_handler(ToolFailure)
    async def tool_failure(request: Request, exc: ToolFailure) -> JSONResponse:
        return JSONResponse({"error": exc.error_type, "detail": str(exc)}, HTTP_STATUS[exc.error_type])

    @app.get("/v1/customers/{customer_id}/purchase-propensity", responses=REST_ERRORS)
    async def get_purchase_propensity(customer_id: Annotated[int, Path(**CUSTOMER_ID)]) -> Prediction:
        return await purchase_propensity(customer_id)

    @app.get("/v1/customers/{customer_id}/purchase-propensity/explanation", responses=REST_ERRORS)
    async def get_explanation(customer_id: Annotated[int, Path(**CUSTOMER_ID)]) -> Explanation:
        instance, as_of = await load_instance(customer_id)
        reply = await ask_model("explain", KServeExplanation, instance)
        shares = reply.explanations[0]
        if shares.contributions.keys() != instance.keys():
            log.warning("explanation has features %s, expected %s", sorted(shares.contributions), sorted(instance))
            raise ToolFailure("model_unavailable", "purchase model unavailable, no prediction made")
        ranked = sorted(shares.contributions.items(), key=lambda item: -abs(item[1]))
        return Explanation(customer_id=customer_id, probability=reply.predictions[0], model_version=reply.model_version,
                           features_as_of=as_of, base_probability=1 / (1 + math.exp(-shares.base)),
                           reasons=[Reason(feature=name, value=instance[name], effect=effect) for name, effect in ranked])

    return app
