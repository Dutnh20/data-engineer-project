"""drift-api: real-time data drift of the purchase model, without ground truth (sheet final, F05-F07).

Run: uvicorn --factory app.main:build. Two sources, one definition of drift (ml/drift.py, PSI against the test period of
the production model):
    POST /events     KServe logs every prediction as CloudEvents -> Knative broker -> Trigger -> here (live window)
    GET  /v1/drift   report of the live window
    POST /v1/drift   report of a batch the caller sends; does not touch the window
"""

import json
from collections import deque
from pathlib import Path
from typing import Annotated, Any, Literal

import numpy as np
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Gauge
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from edai_service import ServiceSettings, create_app
from ml import drift

MIN_ROWS = 200  # PSI of fewer rows is mostly noise: 200 rows of unchanged data stay below 0.06
MAX_ROWS = 10_000
PREDICTION = "prediction"  # column of the profile that holds the model's answers, not an input

PSI = Gauge("edai_drift_psi", "PSI of the live window against the model's test period; NaN below 200 rows", ["feature"])
WINDOW = Gauge("edai_drift_window_rows", "Model inputs in the live window")
LIMIT = Gauge("edai_drift_threshold", "PSI above this counts as drift")
EVENTS = Counter("edai_drift_events_total", "Inference events by outcome", ["type"])

Number = Annotated[float, Field(allow_inf_nan=False, strict=True)]
Probability = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]
EventType = Literal["org.kubeflow.serving.inference.request", "org.kubeflow.serving.inference.response"]


class Settings(ServiceSettings):
    """Settings read from environment variables."""
    profile_path: str = "/app/profile.json"
    model_version: str = Field(min_length=1)  # version the profile belongs to
    window_rows: int = Field(default=2_000, ge=MIN_ROWS, le=100_000)


class InferenceResponse(BaseModel):
    """Body of a response event: what the model answered."""
    model_config = ConfigDict(protected_namespaces=())

    predictions: list[Probability] = Field(min_length=1)
    model_version: str = Field(min_length=1)


class Report(BaseModel):
    """Drift per feature, and whether any feature is above the threshold."""
    model_config = ConfigDict(protected_namespaces=())

    rows: int
    drifted: bool
    threshold: float
    psi: dict[str, float] = Field(description="PSI per feature; empty while there are fewer than 200 rows")
    model_version: str = Field(description="Model version the reference belongs to")


def to_columns(instances: list[dict[str, float | None]], names: list[str]) -> dict[str, list[float]]:
    """One list per feature; a null or absent feature is NaN, as in the predictor."""
    return {name: [np.nan if row.get(name) is None else row[name] for row in instances] for name in names}


class LiveWindow:
    """The newest `size` values of every column.

    shortcut: kept in the memory of each replica, so a replica sees its share of the traffic and starts empty after a
    restart; Grafana averages the replicas. Move it to Redis if one exact global window is needed.
    """

    def __init__(self, reference: dict[str, Any], size: int):
        self.reference = reference
        self.columns = {name: deque(maxlen=size) for name in reference}

    def add(self, columns: dict[str, list[float]]) -> None:
        """Append new values; the oldest ones drop out."""
        for name, values in columns.items():
            self.columns[name].extend(values)

    def psi(self) -> dict[str, float]:
        """PSI of the columns that already have enough values."""
        ready = {name: values for name, values in self.columns.items() if len(values) >= MIN_ROWS}
        return drift.compare({name: self.reference[name] for name in ready}, ready)


def build(settings: Settings | None = None) -> FastAPI:
    """App factory. A missing or unreadable profile fails the start, so helm --atomic keeps the previous release."""
    settings = settings or Settings()
    reference = json.loads(Path(settings.profile_path).read_text(encoding="utf-8"))
    features = [name for name in reference if name != PREDICTION]
    window = LiveWindow(reference, settings.window_rows)
    # Only the features of the model are accepted as names, and /openapi.json lists them.
    Instance = dict[Literal[*features], Number | None]

    class Batch(BaseModel):
        """Model inputs to check, in the format of a KServe V1 request."""

        instances: list[Instance] = Field(min_length=MIN_ROWS, max_length=MAX_ROWS)

    class InferenceRequest(BaseModel):
        """Body of a request event: what the model was asked."""

        instances: list[Instance] = Field(min_length=1)

    def report(rows: int, psi: dict[str, float]) -> Report:
        return Report(rows=rows, drifted=any(v > drift.THRESHOLD for v in psi.values()), threshold=drift.THRESHOLD,
                      psi=psi, model_version=settings.model_version)

    # Computed when Prometheus scrapes, not on every event.
    LIMIT.set(drift.THRESHOLD)
    WINDOW.set_function(lambda: len(window.columns[features[0]]))
    for column in reference:
        PSI.labels(column).set_function(lambda column=column: window.psi().get(column, np.nan))

    app = create_app(settings)

    @app.exception_handler(RequestValidationError)
    async def invalid_body(request: Request, exc: RequestValidationError) -> JSONResponse:
        # The default handler repeats the input: that is a 500 for NaN (not valid JSON), and up to 10,000 rows otherwise.
        return JSONResponse({"detail": [{key: e[key] for key in ("type", "loc", "msg")} for e in exc.errors()[:10]]}, 422)

    @app.post("/v1/drift", responses={400: {"description": "The body is not readable text"}})
    async def check_batch(batch: Batch) -> Report:
        columns = to_columns(batch.instances, features)
        return report(len(batch.instances), drift.compare({name: reference[name] for name in features}, columns))

    @app.get("/v1/drift")
    async def live_drift() -> Report:
        return report(len(window.columns[features[0]]), window.psi())

    @app.post("/events", status_code=204, include_in_schema=False)  # for Knative inside the cluster, not for callers
    async def inference_event(request: Request, ce_type: Annotated[EventType, Header()]) -> Response:
        # A body that can never be read gets 422: Knative retries on 5xx only, so the event is dropped, not repeated.
        body = await request.body()
        try:
            if ce_type.endswith("request"):
                window.add(to_columns(InferenceRequest.model_validate_json(body).instances, features))
                EVENTS.labels("request").inc()
            else:
                answer = InferenceResponse.model_validate_json(body)
                same = answer.model_version == settings.model_version
                if same:
                    window.add({PREDICTION: answer.predictions})
                EVENTS.labels("response" if same else "other_version").inc()
        except ValidationError as exc:
            EVENTS.labels("invalid").inc()
            raise HTTPException(422, exc.errors(include_url=False, include_input=False, include_context=False)) from exc
        return Response(status_code=204)

    return app
