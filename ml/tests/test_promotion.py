"""ml/promotion.py: the gate (equivalence classes and boundaries of its three conditions) and the aliases/tags it sets,
with a fake MlflowClient."""

import math
from types import SimpleNamespace

import pytest

from ml import promotion

MIN = 0.65
EPS = 1e-9
BASE = 0.4157  # log-loss of always predicting the training positive rate


def m(auc=0.70, log_loss=0.37, baseline=BASE):
    return {promotion.AUC: auc, promotion.LOG_LOSS: log_loss, promotion.BASELINE: baseline}


@pytest.mark.parametrize("new, production, expected", [
    pytest.param(m(), None, True, id="ep-first-version-good"),
    pytest.param(m(auc=MIN), None, True, id="bva-auc-at-min"),
    pytest.param(m(auc=MIN - EPS), None, False, id="bva-auc-just-below-min"),
    pytest.param(m(log_loss=BASE - EPS), None, True, id="bva-log-loss-just-under-baseline"),
    pytest.param(m(log_loss=BASE), None, False, id="bva-log-loss-equal-baseline"),
    pytest.param(m(log_loss=0.36), m(log_loss=0.37), True, id="ep-better-probabilities-than-production"),
    pytest.param(m(log_loss=0.37), m(log_loss=0.37), True, id="bva-equal-to-production"),
    pytest.param(m(log_loss=0.37 + EPS), m(log_loss=0.37), False, id="bva-just-worse-than-production"),
    pytest.param(m(auc=0.6971, log_loss=0.4054), m(auc=0.6964, log_loss=0.3708), False,
                 id="ep-higher-auc-worse-probabilities"),  # the 1-tree model that AUC alone promoted
    # Each version has its own test set. A set with more buyers has a higher baseline and a higher log-loss for the same skill.
    pytest.param(m(log_loss=0.45, baseline=0.60), m(log_loss=0.37, baseline=0.41), True, id="ep-harder-test-set-better-skill"),
    pytest.param(m(log_loss=0.30, baseline=0.31), m(log_loss=0.37, baseline=0.41), False, id="ep-easier-test-set-worse-skill"),
    pytest.param(m(auc=0.60, log_loss=0.30), m(log_loss=0.37), False, id="ep-better-than-production-but-auc-below-min"),
    pytest.param(m(auc=math.nan), None, False, id="ep-nan-auc"),
    pytest.param(m(log_loss=math.nan), m(), False, id="ep-nan-log-loss"),
])
def test_should_promote(new, production, expected):
    assert promotion.should_promote(new, MIN, production) is expected


class FakeClient:
    """The MlflowClient calls promote() makes: version N was logged by run rN with the metrics given for N."""

    def __init__(self, metrics: dict, aliases: dict, latest: str | None = None):
        self.metrics, self.aliases = metrics, dict(aliases)
        self.tags = {(latest, "latest"): "true"} if latest else {}

    def get_registered_model(self, name):
        return SimpleNamespace(aliases=dict(self.aliases))

    def get_model_version(self, name, version):
        return SimpleNamespace(run_id=f"r{version}")

    def get_run(self, run_id):
        return SimpleNamespace(data=SimpleNamespace(metrics=self.metrics[run_id[1:]]))

    def search_model_versions(self, filter_string):
        assert filter_string == "name = 'm' and tags.latest = 'true'"
        return [SimpleNamespace(version=v) for (v, k), value in self.tags.items() if k == "latest" and value == "true"]

    def delete_model_version_tag(self, name, version, key):
        del self.tags[(version, key)]

    def set_registered_model_alias(self, name, alias, version):
        self.aliases[alias] = version

    def set_model_version_tag(self, name, version, key, value):
        self.tags[(version, key)] = value

    def latest(self):
        return [v for (v, k) in self.tags if k == "latest"]


def test_first_version_passing_gets_latest_and_production():
    client = FakeClient({"2": m(log_loss=0.3708)}, {})
    decision = promotion.promote(client, "m", 2, MIN)  # KFP passes the version as a string; an int must work too
    assert client.aliases == {"production": "2"} and client.latest() == ["2"]
    assert decision["gate"] == "passed" and decision["previous_production"] is None
    assert client.tags[("2", "gate")] == "passed"
    assert client.tags[("2", "gate_detail")] == ("test_log_loss 0.3708 vs baseline 0.4157 and production none; "
                                                 "test_roc_auc 0.7000 vs min_auc 0.65")


def test_worse_version_moves_latest_only():
    client = FakeClient({"2": m(log_loss=0.3708), "3": m(auc=0.71, log_loss=0.3922)}, {"production": "2"}, latest="2")
    decision = promotion.promote(client, "m", "3", MIN)
    assert client.aliases == {"production": "2"} and client.latest() == ["3"]
    assert decision["gate"] == "failed" and decision["production"] == "2"
    assert decision["previous_production_log_loss"] == 0.3708
    assert client.tags[("3", "gate_detail")].startswith("test_log_loss 0.3922 vs baseline 0.4157 and production v2 0.3708")


def test_better_version_moves_both():
    metrics = {"2": m(log_loss=0.3708), "3": m(log_loss=0.3922), "4": m(log_loss=0.3650)}
    client = FakeClient(metrics, {"production": "2"}, latest="3")
    assert promotion.promote(client, "m", "4", MIN)["gate"] == "passed"
    assert client.aliases == {"production": "4"} and client.latest() == ["4"]


def test_rerun_on_production_version_is_idempotent():
    client = FakeClient({"2": m()}, {"production": "2"}, latest="2")
    first = promotion.promote(client, "m", "2", MIN)
    assert promotion.promote(client, "m", "2", MIN) == first
    assert client.aliases == {"production": "2"} and client.latest() == ["2"]
