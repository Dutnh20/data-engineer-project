"""Label table with exactly two columns, (customer_id, label): did the customer complete an order in (t, t + horizon]?

One Parquet file per prediction time t, in a Hive-style directory, so the time is in the path and not a third column:
    <run>/labels/<version>/as_of=YYYY-MM-DD/labels.parquet
Training joins it with the DP3 features on customer_id, at the same t.
"""

from datetime import datetime, time, timedelta, timezone
import json
from pathlib import Path
import re
import shutil

import duckdb

from .common import dump_json, sha256_file
from .offline import load_completed_run
from .validate import sql_string

VERSION = re.compile(r"[A-Za-z0-9_-]+")


def label_times(last_order, snapshots, step_days, horizon_days):
    """Prediction times, by the DP3 rule (midnight after the last order, then back by step_days).

    A time is dropped when its window ends after the last order: that label is not observable yet, and calling
    it 0 would teach the model that the most recent customers never buy.
    """
    last = datetime.combine(last_order.date() + timedelta(days=1), time(), timezone.utc)
    times = [last - timedelta(days=k * step_days) for k in reversed(range(snapshots))]
    return [t for t in times if t + timedelta(days=horizon_days) <= last_order]


def write_labels(root, version, snapshots, step_days=7, horizon_days=7):
    """Write one label version for a completed run; the same request again returns the existing one."""
    if not VERSION.fullmatch(version):
        raise ValueError("label version may hold only letters, digits, _ and -")
    if min(snapshots, step_days, horizon_days) < 1:
        raise ValueError("snapshots, step_days and horizon_days must be positive")
    root, cfg, _ = load_completed_run(root)
    out = root / "labels" / version
    request = {"label_version": version, "snapshots_requested": snapshots, "step_days": step_days,
               "horizon_days": horizon_days, "source_fingerprint": cfg.fingerprint()}
    if out.exists():
        existing = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        if any(existing.get(key) != value for key, value in request.items()):
            raise ValueError(f"label version {version!r} was written with other parameters; choose a new one")
        return existing

    offline = root / "source" / "offline"
    partial = out.with_name(f".{version}.partial")
    shutil.rmtree(partial, ignore_errors=True)
    with duckdb.connect() as db:
        db.execute("SET TimeZone='UTC'")
        for table in ("customers", "orders"):
            db.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet({sql_string((offline / table / '*.parquet').as_posix())})")
        last_order = db.execute("SELECT max(order_ts) FROM orders").fetchone()[0].astimezone(timezone.utc)
        times = label_times(last_order, snapshots, step_days, horizon_days)
        if not times:
            raise ValueError("no snapshot has a fully observed label window; ask for more snapshots")
        files = []
        for t in times:
            path = partial / f"as_of={t:%Y-%m-%d}" / "labels.parquet"
            path.parent.mkdir(parents=True)
            db.execute(f"""COPY (
                SELECT customer_id, CAST(customer_id IN (
                    SELECT customer_id FROM orders WHERE status = 'completed'
                    AND order_ts > TIMESTAMPTZ '{t.isoformat()}'
                    AND order_ts <= TIMESTAMPTZ '{(t + timedelta(days=horizon_days)).isoformat()}') AS TINYINT) AS label
                FROM customers ORDER BY customer_id) TO {sql_string(path.as_posix())} (FORMAT parquet)""")
            rows, positives = db.execute(f"SELECT count(*), sum(label) FROM read_parquet({sql_string(path.as_posix())})").fetchone()
            files.append({"path": path.relative_to(partial).as_posix(), "sha256": sha256_file(path),
                          "rows": rows, "positive_rate": round(positives / rows, 4)})
    report = {"passed": True, **request, "snapshots": len(times), "as_of": [t.isoformat() for t in times],
              "observed_until": last_order.isoformat(), "files": files}
    dump_json(partial / "manifest.json", report)
    partial.rename(out)
    return report


def upload_labels(root, version, endpoint, bucket="gold"):
    """Publish a label version to s3://<bucket>/_labels/<version>/, files first and _SUCCESS.json last."""
    from botocore.exceptions import ClientError

    from . import storage

    out = Path(root).resolve() / "labels" / version
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    for entry in manifest["files"]:
        if sha256_file(out / entry["path"]) != entry["sha256"]:
            raise ValueError(f"Label file changed after it was written: {entry['path']}")
    s3 = storage.s3_client(endpoint, bucket)
    prefix = f"_labels/{version}"
    marker_key = f"{prefix}/_SUCCESS.json"
    uploaded = 0
    try:
        if json.loads(s3.get_object(Bucket=bucket, Key=marker_key)["Body"].read()) != manifest:
            raise ValueError(f"s3://{bucket}/{prefix}/ already holds other labels; choose a new label version")
    except ClientError as exc:
        if not storage.not_found(exc):
            raise
        for entry in manifest["files"]:
            s3.upload_file(str(out / entry["path"]), bucket, f"{prefix}/{entry['path']}",
                           ExtraArgs={"Metadata": {"sha256": entry["sha256"]}})
            uploaded += 1
        s3.put_object(Bucket=bucket, Key=marker_key, ContentType="application/json",
                      Body=json.dumps(manifest).encode())
    return {"passed": True, "bucket": bucket, "marker_key": marker_key, "uploaded_files": uploaded}
