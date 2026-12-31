"""ml/data_version.py with a local directory as the DVC remote: only changed snapshots are stored again (F26)."""

import shutil
from datetime import timedelta

import pandas as pd
import pytest

from ml import data_version, training
from ml.tests.test_training import weekly

pytestmark = pytest.mark.skipif(shutil.which("dvc") is None, reason="dvc is only in the edai/ml image")


def stored_files(remote):
    return {p.relative_to(remote).as_posix() for p in remote.rglob("*") if p.is_file()}


def test_second_version_stores_only_the_changed_snapshot(tmp_path):
    remote = tmp_path / "remote"
    remote.mkdir()
    frame = weekly(6)
    first = data_version.push(frame, str(remote))
    assert (first["files"], first["pushed"]) == (6, 7)  # 6 snapshots and the list of files
    before = stored_files(remote)

    again = data_version.push(frame.copy(), str(remote))
    assert again["version"] == first["version"] and again["pushed"] == 0

    changed = frame.copy()
    changed.loc[changed.index[-1], "f_x"] += 1  # one row of the last snapshot
    second = data_version.push(changed, str(remote))
    assert second["version"] != first["version"] and second["pushed"] == 2
    assert before < stored_files(remote) and len(stored_files(remote)) == len(before) + 2


def test_a_new_snapshot_adds_one_file(tmp_path):
    remote = tmp_path / "remote"
    remote.mkdir()
    frame = weekly(6)
    older = frame[frame["event_timestamp"] < frame["event_timestamp"].max()]
    data_version.push(older, str(remote))
    assert data_version.push(frame, str(remote))["pushed"] == 2


def test_every_version_can_be_restored(tmp_path):
    remote = tmp_path / "remote"
    remote.mkdir()
    frame = weekly(4).sort_values(training.KEYS).reset_index(drop=True)  # the order load_frame returns
    first = data_version.push(frame, str(remote))
    changed = frame.assign(event_timestamp=frame["event_timestamp"] + timedelta(days=1))
    second = data_version.push(changed, str(remote))
    for version, expected in ((first, frame), (second, changed)):
        restored = data_version.pull(version["pointer"], str(remote))
        pd.testing.assert_frame_equal(restored, expected)
