"""Measure the four warehouse queries on a private, disposable PostgreSQL 16 instance."""

import argparse
import json
from pathlib import Path
import re
from statistics import median
import subprocess
import time


def benchmark(export):
    """Load all five exported tables, verify counts and capture five warm timings per query."""
    report = json.loads((export / "export_report.json").read_text(encoding="utf8"))
    sql = Path(__file__).resolve().parents[1] / "warehouse_sql"
    db = subprocess.check_output([
        "docker", "run", "--rm", "--network", "none", "-d",
        "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-v", f"{export.resolve()}:/csv:ro",
        "-v", f"{sql}:/sql:ro", "postgres:16",
    ], text=True).strip()

    def psql(*args):
        return subprocess.check_output(["docker", "exec", db, "psql", "-X", "-v", "ON_ERROR_STOP=1",
                                        "-U", "postgres", "-At", *args], encoding="utf8")

    try:
        for _ in range(60):
            if not subprocess.run(["docker", "exec", db, "pg_isready", "-h", "127.0.0.1",
                                   "-U", "postgres"], stdout=subprocess.DEVNULL).returncode:
                break
            time.sleep(1)
        else:
            raise TimeoutError("PostgreSQL startup")
        psql("-f", "/csv/schema.sql", "-f", "/sql/load.sql")
        tables = ("dim_customer", "dim_product", "dim_date", "fact_orders", "fact_order_items")
        actual = {t: int(psql("-c", f"SELECT count(*) FROM {t}")) for t in tables}
        if actual != report["rows"]:
            raise ValueError(f"Row count mismatch: {actual}")
        psql("-c", "VACUUM ANALYZE")
        report["postgres"] = psql("-c", "SHOW server_version").strip()
        for stage in ("before", "after"):
            if stage == "after":
                psql("-f", "/sql/indexes.sql")
            psql("-f", "/sql/queries.sql")
            samples = []
            for _ in range(5):
                plan = psql("-f", "/sql/queries.sql")
                times = re.findall(r"Execution Time: ([0-9.]+) ms", plan)
                if len(times) != 4:
                    raise RuntimeError("Expected four EXPLAIN ANALYZE results")
                samples.append(list(map(float, times)))
            report[stage] = {
                "execution_ms": samples, "median_ms": list(map(median, zip(*samples))),
                "last_plan": plan.splitlines(),
                "index_bytes": int(psql("-c", "SELECT sum(pg_indexes_size(relid)) FROM pg_stat_user_tables")),
            }
        return report
    finally:
        subprocess.run(["docker", "stop", db], stdout=subprocess.DEVNULL, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("result", type=Path)
    args = parser.parse_args()
    result = benchmark(args.export)
    args.result.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf8")
    for label in ("before", "after"):
        print(label, result[label]["median_ms"], result[label]["index_bytes"])
