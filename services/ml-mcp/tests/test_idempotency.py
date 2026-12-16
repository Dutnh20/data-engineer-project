"""Property-based tests (R31): the model input builder is idempotent and deterministic, and repeated calls agree.

The builder properties run twice: with Hypothesis' own search, and with CrossHair (symbolic execution) as the
Hypothesis backend, which looks for inputs by solving the branches instead of sampling.
"""

import json
import math

import pytest
from hypothesis import given, settings, strategies as st
from pydantic import ValidationError

from app.main import KServeReply, to_instance
from conftest import NAMES, mcp_session

values = st.none() | st.integers(min_value=-(2**63), max_value=2**63 - 1) | st.floats()
rows = st.dictionaries(st.sampled_from([*NAMES, "customer_id", "views_1h"]), values)


def check_builder(row):
    once = to_instance(row, NAMES)
    assert to_instance(once, NAMES) == once  # idempotent: rebuilding a built instance changes nothing
    assert to_instance(dict(reversed(row.items())), NAMES) == once  # deterministic, whatever the row's key order
    assert list(once) == NAMES  # always every feature, in training order; extra columns dropped
    for name in NAMES:
        value = row.get(name)
        assert once[name] == (value if value is not None and math.isfinite(value) else None)
    json.dumps(once, allow_nan=False)  # always valid JSON for KServe


@given(rows)
def test_builder(row):
    check_builder(row)


@settings(backend="crosshair", max_examples=50, deadline=None)
@given(rows)
def test_builder_crosshair(row):
    check_builder(row)


@given(st.floats(allow_nan=False, allow_infinity=False))
def test_reply_accepts_exactly_the_unit_interval(p):
    body = json.dumps({"predictions": [p], "model_version": "1"})
    if 0 <= p <= 1:
        assert KServeReply.model_validate_json(body).predictions == [p]
    else:
        with pytest.raises(ValidationError):
            KServeReply.model_validate_json(body)


async def test_repeated_calls_send_and_return_the_same(app, kserve):
    async with mcp_session(app) as session:
        results = [(await session.call_tool("ml_predict_purchase", {"customer_id": 9})).structured_content
                   for _ in range(3)]
    requests = {call.request.content for call in kserve["predict"].calls}
    assert len(requests) == 1 and results[0] == results[1] == results[2]
