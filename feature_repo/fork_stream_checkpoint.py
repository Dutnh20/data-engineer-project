"""Fork a stopped combined Spark checkpoint into two new MinIO prefixes.

Run from the Feast image after stopping the combined and split writers. The default
is a read-only inventory. --copy creates new objects and never replaces an existing checkpoint.
"""
import argparse
import json

import s3fs

import definitions as d

SOURCE = "silver/_streaming/feature_push_v1/_checkpoint"
TARGETS = [f"silver/_streaming/feature_push_{t}_v1/_checkpoint" for t in ("online", "offline")]


def inventory(fs, root):
    """Use sizes and ETags to detect concurrent changes to the source."""
    return {path[len(root) + 1:]: (info["size"], info["ETag"])
            for path, info in fs.find(root, detail=True).items() if info["type"] == "file"}


def fork(fs, copy=False):
    """Copy a consistent stopped checkpoint and publish readiness only after both copies verify."""
    before = inventory(fs, SOURCE)
    if "metadata" not in before or not any(key.startswith("commits/") for key in before):
        raise ValueError("No committed source checkpoint")
    if any(fs.exists(target) for target in TARGETS):
        raise FileExistsError("Split checkpoint exists. Refusing to overwrite state.")
    print(json.dumps({"objects": len(before), "bytes": sum(x[0] for x in before.values()), "copy": copy}))
    if not copy:
        return
    for target in TARGETS:
        for key in before:
            fs.cp_file(f"{SOURCE}/{key}", f"{target}/{key}")
        fs.invalidate_cache()
        if inventory(fs, target) != before:
            raise RuntimeError("Checkpoint copy mismatch")
    if inventory(fs, SOURCE) != before:
        raise RuntimeError("Source changed during copy")
    for target in TARGETS:
        fs.touch(f"{target}/_FORK_COMPLETE")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--copy", action="store_true")
    fork(s3fs.S3FileSystem(client_kwargs={"endpoint_url": d.S3_ENDPOINT}, use_listings_cache=False),
         parser.parse_args().copy)
