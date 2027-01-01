"""Checkpoint cutover must fail closed on concurrent writes, partial copies or existing state."""
from unittest.mock import Mock

import pytest

import fork_stream_checkpoint as job


def storage():
    fs = Mock()
    fs.exists.return_value = False
    objects = {f"{job.SOURCE}/{key}": {"size": 1, "ETag": key, "type": "file"}
               for key in ("commits/4", "metadata", "state/part-0")}
    fs.find.side_effect = lambda root, detail: {k: v for k, v in objects.items() if k.startswith(root + "/")}
    fs.cp_file.side_effect = lambda src, dst: objects.update({dst: objects[src]})
    return fs, objects


def test_dry_run_and_consistent_fork():
    fs, _ = storage()
    job.fork(fs)
    fs.cp_file.assert_not_called()
    fs.touch.assert_not_called()
    job.fork(fs, copy=True)
    assert fs.cp_file.call_count == 6
    assert [call.args[0] for call in fs.touch.call_args_list] == [f"{p}/_FORK_COMPLETE" for p in job.TARGETS]


def test_never_overwrite():
    fs, _ = storage()
    fs.exists.return_value = True
    with pytest.raises(FileExistsError):
        job.fork(fs, copy=True)
    fs.cp_file.assert_not_called()


@pytest.mark.parametrize("mode", ["partial", "concurrent"])
def test_incomplete_or_changed_source_keeps_both_sinks_blocked(mode):
    fs, objects = storage()

    def copy(src, dst):
        if mode == "concurrent":
            objects[dst] = objects[src]
            objects[f"{job.SOURCE}/commits/5"] = objects[src]

    fs.cp_file.side_effect = copy
    with pytest.raises(RuntimeError):
        job.fork(fs, copy=True)
    fs.touch.assert_not_called()
