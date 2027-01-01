"""Verify that the DP3 publication, registered Feast source and online values agree."""
import argparse
import json
import math

import pyarrow.compute as pc
import pyarrow.dataset as ds
import s3fs
from feast import FeatureStore

import definitions as d


def verify(version):
    """Check the latest snapshot, reading online rows in bounded batches."""
    path = d.published_features_path(version)
    store = FeatureStore(repo_path="/repo")
    view = store.get_feature_view("customer_orders_90d")
    if view.batch_source.path != path:
        raise ValueError(f"Feast source {view.batch_source.path} differs from DP3 {path}")
    fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": d.S3_ENDPOINT})
    dataset = ds.dataset(path.removeprefix("s3://"), filesystem=fs, format="parquet")
    names = [feature.name for feature in view.features]
    latest = max((pc.max(batch.column(0)).as_py() for batch in dataset.to_batches(columns=["event_timestamp"])
                  if batch.num_rows), default=None)
    if latest is None:
        raise ValueError("No published snapshot")
    rows = dataset.to_batches(columns=["customer_id", *names], filter=ds.field("event_timestamp") == latest,
                              batch_size=256)
    count = mismatches = 0
    seen = set()
    for batch in rows:
        if not batch.num_rows:
            continue
        expected = {row["customer_id"]: row for row in batch.to_pylist()}
        if len(expected) != batch.num_rows or seen.intersection(expected):
            raise ValueError("Duplicate customer in the latest DP3 snapshot")
        seen.update(expected)
        online = store.get_online_features(features=[f"{view.name}:{n}" for n in names],
                                           entity_rows=[{"customer_id": i} for i in expected]).to_dict()
        if set(online["customer_id"]) != set(expected) or len(online["customer_id"]) != len(expected):
            raise ValueError("Feast did not return the requested customer set")
        for index, customer in enumerate(online["customer_id"]):
            for name in names:
                want, got = expected[customer][name], online[name][index]
                if isinstance(want, float) and got is not None:
                    mismatches += not math.isclose(want, got, rel_tol=1e-6, abs_tol=1e-8)
                else:
                    mismatches += want != got
                count += 1
    return {"source": path, "snapshot": latest.isoformat(), "customers": len(seen), "features": names,
            "comparisons": count, "mismatches": mismatches, "passed": count > 0 and mismatches == 0}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    report = verify(parser.parse_args().version)
    print(json.dumps(report))
    raise SystemExit(0 if report["passed"] else 1)
