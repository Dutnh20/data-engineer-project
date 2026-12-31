"""Run the full 100 GB profile on an empty volume with enough space for DuckDB spill."""

import argparse
import json
from pathlib import Path
import shutil
import time

from edai_generator.config import load_config
from edai_generator.offline import generate
from edai_generator.validate import validate_run


def benchmark(out):
    """Refuse undersized volumes before generating data, and verify every shard."""
    cfg = load_config(Path("configs/full_100gb.json"))
    if out.exists():
        raise FileExistsError(f"Select a new directory for the benchmark: {out}")
    free = shutil.disk_usage(out.parent).free
    # The previous run needed 30–40 GB spill. Retain another 10 GB for overhead.
    required = cfg.target_bytes + 50_000_000_000
    if free < required:
        raise OSError(f"Need {required:,} bytes including spill space, available {free:,} bytes")
    start = time.monotonic()
    generate(cfg, out)
    mid = time.monotonic()
    report = validate_run(out, checksums=True, chunks=16, memory_limit="4GB", threads=4)
    end = time.monotonic()
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf8"))
    if not report["passed"] or not manifest["target_reached"]:
        raise RuntimeError("Full profile did not meet validation or physical size requirements")
    result = {"passed": True, "generate_seconds": mid - start, "validate_seconds": end - mid,
              "checks": len(report["checks"]), "orders": manifest["orders_generated"]}
    (out / "benchmark.json").write_text(json.dumps(result, indent=2), encoding="utf8")
    print(json.dumps(result))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="New directory under an existing parent")
    benchmark(parser.parse_args().output)
