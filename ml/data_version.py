"""Incremental versions of the training data with DVC (sheet final, F26).

The frame is written as one Parquet file per snapshot. DVC stores files by content hash, so a new version uploads only
the snapshots that changed plus the list of files; older versions stay readable. MLflow keeps the small pointer
(training_frame.dvc) of each run, and `pull` turns it back into the exact frame.
"""

import re
import subprocess
import tempfile
from pathlib import Path

import pandas as pd
import yaml

NAME = "training_frame"
ORDER = ["customer_id", "event_timestamp"]


def _dvc(cwd: str, *args: str) -> str:
    """Run one DVC command and return its output; DVC's own message is in the error when it fails."""
    done = subprocess.run(["dvc", *args], cwd=cwd, capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f"dvc {args[0]} failed: {done.stderr.strip()}")
    return done.stdout


def _workspace(cwd: str, remote: str, endpoint: str | None) -> None:
    """A throwaway DVC project without Git: the version pointer is kept by MLflow, not by a commit."""
    _dvc(cwd, "init", "--no-scm", "-q")
    _dvc(cwd, "remote", "add", "-q", "-d", "store", remote)
    if endpoint:
        _dvc(cwd, "remote", "modify", "store", "endpointurl", endpoint)


def push(frame: pd.DataFrame, remote: str, endpoint: str | None = None) -> dict:
    """Store `frame` as a version in `remote`. Returns the pointer text, the version and how many files were uploaded."""
    with tempfile.TemporaryDirectory() as tmp:
        _workspace(tmp, remote, endpoint)
        data = Path(tmp) / NAME
        data.mkdir()
        for t, part in frame.groupby("event_timestamp"):
            part.to_parquet(data / f"as_of={t:%Y-%m-%d}.parquet", index=False)
        _dvc(tmp, "add", "-q", NAME)
        pushed = re.search(r"(\d+) files? pushed", _dvc(tmp, "push"))
        pointer = (Path(tmp) / f"{NAME}.dvc").read_text()
    out = yaml.safe_load(pointer)["outs"][0]
    return {"pointer": pointer, "version": out["md5"], "files": out["nfiles"], "pushed": int(pushed[1]) if pushed else 0}


def pull(pointer: str, remote: str, endpoint: str | None = None) -> pd.DataFrame:
    """The exact frame behind a pointer returned by `push`, in the row order of training.load_frame."""
    with tempfile.TemporaryDirectory() as tmp:
        _workspace(tmp, remote, endpoint)
        (Path(tmp) / f"{NAME}.dvc").write_text(pointer)
        _dvc(tmp, "pull", "-q")
        parts = [pd.read_parquet(path) for path in sorted((Path(tmp) / NAME).glob("*.parquet"))]
    return pd.concat(parts).sort_values(ORDER).reset_index(drop=True)
