"""Property-based tests: the drift report depends only on the data, not on repetition or order.

The column builder runs twice: with Hypothesis' own search, and with CrossHair (symbolic execution) as its backend.
"""

import math

from hypothesis import HealthCheck, given, settings, strategies as st

from app.main import to_columns
from conftest import NAMES, rows, running

numbers = st.none() | st.integers(min_value=-(2**53), max_value=2**53) | st.floats(allow_nan=False, allow_infinity=False)
instances = st.lists(st.dictionaries(st.sampled_from(NAMES), numbers), min_size=1, max_size=5)


def check_columns(batch):
    columns = to_columns(batch, NAMES)
    assert list(columns) == NAMES  # always every feature, in the order of the profile
    for name in NAMES:
        assert len(columns[name]) == len(batch)
        for row, value in zip(batch, columns[name]):
            assert math.isnan(value) if row.get(name) is None else value == row[name]


@given(instances)
def test_columns(batch):
    check_columns(batch)


@settings(backend="crosshair", max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instances)
def test_columns_crosshair(batch):
    check_columns(batch)


@settings(max_examples=20, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(st.randoms(use_true_random=False), st.floats(min_value=1, max_value=60))
async def test_same_batch_gives_the_same_report_in_any_order(app, random, days):
    batch = rows(250, days=days)
    shuffled = random.sample(batch, len(batch))
    async with running(app) as client:
        first, again, other = [(await client.post("/v1/drift", json={"instances": b})).json()
                               for b in (batch, batch, shuffled)]
    assert first == again
    assert first == other
