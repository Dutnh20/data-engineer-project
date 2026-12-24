"""Cổng Ragas (T63, R56): so điểm với baseline, biên đúng tại baseline - 0,05 (R29 EP/BVA). Không cần Ragas."""

import math

import pytest

from pipelines.rag.eval.gate import check, mean

BASELINE = {"faithfulness": 0.9, "context_recall": 0.95}


def scores(faithfulness=0.9, context_recall=0.95):
    return {"faithfulness": faithfulness, "context_recall": context_recall}


@pytest.mark.parametrize(("faithfulness", "passed"), [
    pytest.param(0.9, True, id="ep-equal-baseline"),
    pytest.param(1.0, True, id="ep-above-baseline"),
    pytest.param(0.85, True, id="bva-exactly-baseline-minus-tolerance"),
    pytest.param(0.8499, False, id="bva-just-below"),
    pytest.param(0.8501, True, id="bva-just-above"),
    pytest.param(0.0, False, id="ep-zero"),
])
def test_threshold_boundary(faithfulness, passed):
    result = check(scores(faithfulness=faithfulness), BASELINE, errors=0, questions=50)
    assert result["metrics"]["faithfulness"]["passed"] is passed
    assert result["passed"] is passed
    assert result["metrics"]["faithfulness"]["min"] == 0.85


def test_every_gated_metric_counts():
    assert not check(scores(context_recall=0.89), BASELINE, errors=0, questions=50)["passed"]


@pytest.mark.parametrize("score", [None, math.nan], ids=["ep-missing", "ep-nan"])
def test_missing_score_fails(score):
    assert not check(scores(faithfulness=score), BASELINE, errors=0, questions=50)["passed"]


@pytest.mark.parametrize(("errors", "passed"), [
    pytest.param(5, True, id="bva-error-rate-at-max"),
    pytest.param(6, False, id="bva-error-rate-above-max"),
])
def test_too_many_unscored_questions_fail(errors, passed):
    result = check(scores(), BASELINE, errors=errors, questions=50)
    assert result["errors"]["passed"] is passed and result["passed"] is passed


def test_no_questions_fails():
    assert not check(scores(), BASELINE, errors=0, questions=0)["passed"]


def test_mean_skips_unscored():
    assert mean([1.0, None, math.nan, 0.5]) == 0.75
    assert mean([None, math.nan]) is None
