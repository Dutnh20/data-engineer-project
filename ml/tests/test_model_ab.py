"""ml/model_ab.py: the rule that decides whether the candidate of an A/B test may replace the current model."""

import pytest

from ml import model_ab


def answers(current=240, candidate=60, failed=0, slow=0.02, shift=0.0):
    """Simulated answers: (model version or None on failure, probability, seconds)."""
    return ([("12", 0.30, 0.02)] * current + [("13", 0.30 + shift, slow)] * candidate + [(None, None, 1.0)] * failed)


def test_healthy_candidate_passes():
    report = model_ab.verdict(answers(), "13", 20)
    assert report["passed"] is True and report["problems"] == []
    assert report["versions"]["13"] == {"requests": 60, "share": 0.2, "mean_probability": 0.3, "p95_ms": 20.0}
    assert report["versions"]["12"]["requests"] == 240


@pytest.mark.parametrize(("case", "word"), [
    pytest.param(answers(failed=4), "failed", id="bva-errors-above-1-percent"),
    pytest.param(answers(current=300, candidate=0), "share", id="ep-candidate-gets-no-traffic"),
    pytest.param(answers(current=0, candidate=300), "share", id="ep-current-gets-no-traffic"),
    pytest.param(answers(current=200, candidate=100), "share", id="ep-split-not-applied"),
    pytest.param(answers(slow=0.5), "p95", id="ep-candidate-slow"),
    pytest.param(answers(shift=0.11), "probability", id="bva-predictions-shifted"),
    pytest.param([], "share", id="ep-no-answer-at-all"),
])
def test_unhealthy_candidate_is_rejected(case, word):
    report = model_ab.verdict(case, "13", 20)
    assert report["passed"] is False
    assert any(word in problem for problem in report["problems"])


def test_limits_are_inclusive():
    assert model_ab.verdict(answers(current=238, candidate=59, failed=3), "13", 20)["passed"]  # exactly 1 %
    assert model_ab.verdict(answers(current=210, candidate=90), "13", 20)["passed"]            # 30 %: 10 points off
