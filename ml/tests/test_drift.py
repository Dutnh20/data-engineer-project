"""ml/drift.py: reference profile and PSI (sheet final, F05 and F49)."""

import json
import math

import numpy as np
import pytest

from ml import drift

RNG = np.random.default_rng(0)
BASE = RNG.normal(100, 15, 20_000)


def test_same_distribution_is_far_below_the_threshold():
    profile = drift.profile({"x": BASE})
    assert drift.compare(profile, {"x": RNG.normal(100, 15, 1_000)})["x"] < 0.05


@pytest.mark.parametrize("shifted", [
    RNG.normal(115, 15, 1_000),                                    # mean moved by one standard deviation
    RNG.normal(100, 45, 1_000),                                    # same mean, wider
    np.where(RNG.random(1_000) < 0.3, np.nan, RNG.normal(100, 15, 1_000)),  # 30 % became missing
], ids=["mean", "spread", "missing"])
def test_a_changed_distribution_crosses_the_threshold(shifted):
    assert drift.compare(drift.profile({"x": BASE}), {"x": shifted})["x"] > drift.THRESHOLD


def test_psi_matches_a_hand_computed_value():
    """Two bins, 50/50 in the reference and 75/25 now: (0.25)ln(1.5) + (-0.25)ln(0.5)."""
    reference = {"x": {"edges": [1.0], "shares": [0.5, 0.5, 0.0]}}
    value = drift.compare(reference, {"x": [0, 0, 0, 1]})["x"]
    assert value == pytest.approx(0.25 * math.log(1.5) + 0.25 * math.log(2))


def test_a_value_equal_to_an_edge_belongs_to_the_upper_bin():
    assert drift.shares([0, 1, 2], [1.0]).tolist() == pytest.approx([1 / 3, 2 / 3, 0])


def test_repeated_quantiles_of_a_count_feature_give_unique_edges():
    counts = RNG.poisson(0.5, 20_000)
    profile = drift.profile({"orders": counts})
    assert profile["orders"]["edges"] == sorted(set(profile["orders"]["edges"]))
    assert sum(profile["orders"]["shares"]) == pytest.approx(1)
    assert drift.compare(profile, {"orders": RNG.poisson(0.5, 2_000)})["orders"] < 0.05
    assert drift.compare(profile, {"orders": RNG.poisson(1.5, 2_000)})["orders"] > drift.THRESHOLD


def test_all_missing_reference_column():
    profile = drift.profile({"x": [math.nan] * 100})
    assert profile["x"]["edges"] == []
    assert drift.compare(profile, {"x": [math.nan] * 10})["x"] == pytest.approx(0)
    assert drift.compare(profile, {"x": [1.0] * 10})["x"] > drift.THRESHOLD


def test_profile_survives_json():
    profile = drift.profile({"x": BASE, "y": [1, None, 3]})
    assert json.loads(json.dumps(profile)) == profile


def test_empty_sample_rejected():
    with pytest.raises(ValueError):
        drift.shares([], [1.0])


def test_compare_requires_every_profiled_column():
    with pytest.raises(KeyError):
        drift.compare(drift.profile({"x": BASE, "y": BASE}), {"x": BASE})
