"""EP/BVA cho cửa sổ materialize (plan) và cách lấy nguồn theo feat_version; không cần PostgreSQL hay MinIO."""

import json
from datetime import UTC, datetime, timedelta

import pytest
import s3fs

import definitions as d
from materialize import plan

D2, D3, D4 = (datetime(2025, 1, day, tzinfo=UTC) for day in (2, 3, 4))
NOW = datetime(2026, 12, 16, tzinfo=UTC)
US = timedelta(microseconds=1)


@pytest.mark.parametrize(("last_end", "requested", "first", "last", "expected"), [
    pytest.param(None, NOW, D2, D4, ("initial", D2, D4), id="ep-first-run-loads-history"),
    pytest.param(None, NOW, D2, D2, ("initial", D2, D2), id="bva-first-run-single-snapshot"),
    pytest.param(None, D2 - US, D2, D4, ("up_to_date", D2, D2 - US), id="bva-first-run-before-data"),
    pytest.param(D2, NOW, D2, D4, ("incremental", D2, D4), id="ep-new-snapshots"),
    pytest.param(D2, NOW, D2, D2 + US, ("incremental", D2, D2 + US), id="bva-one-microsecond-newer"),
    pytest.param(D4, NOW, D2, D4, ("up_to_date", D4, D4), id="bva-nothing-new"),
    pytest.param(D4, NOW, D2, D3, ("up_to_date", D4, D3), id="ep-source-older-than-mark"),
    pytest.param(D2, D3, D2, D4, ("incremental", D2, D3), id="ep-interval-ends-before-newest-snapshot"),
])
def test_plan(last_end, requested, first, last, expected):
    assert plan(last_end, requested, first, last) == expected


def test_end_never_passes_the_data():
    # Giờ thật (2026) không được thành mốc: snapshot 2025 đến sau sẽ không bao giờ được nạp.
    assert plan(D2, NOW, D2, D4)[2] == D4


def test_published_path_reads_the_dp3_marker(monkeypatch):
    calls = []

    class FakeFS:
        def __init__(self, **kwargs):
            calls.append(kwargs)

        def cat(self, key):
            calls.append(key)
            return json.dumps({"tables": {"feat_customer_orders_90d": "s3a://gold/_features/feat_v4/runs/r1/t"}})

    monkeypatch.setattr(s3fs, "S3FileSystem", FakeFS)
    assert d.published_features_path("feat_v4") == "s3://gold/_features/feat_v4/runs/r1/t"
    assert calls[1] == "gold/_features/feat_v4/_SUCCESS.json"


@pytest.mark.parametrize("bad", ["", "../feat_v3", "feat v3", "feat_v3;id", "feat/v3"])
def test_published_path_rejects_unsafe_versions(monkeypatch, bad):
    monkeypatch.setattr(s3fs, "S3FileSystem", None)  # không được chạm tới S3
    with pytest.raises(ValueError):
        d.published_features_path(bad)
