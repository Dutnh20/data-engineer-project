"""Check that every query of Grafana dashboard JSON files returns data from Prometheus (T58, T59; later T32, T61).

Usage: python scripts/dashboard_check.py http://127.0.0.1:9090 infra/k8s/monitoring/edai-web-api-dashboard.json ...
Prints one line per query: series count and the first value. Exit 1 if any query returns nothing.
"""
import json
import sys
import urllib.parse
import urllib.request


def query(prom, expr):
    """Prometheus instant query for one panel expression."""
    expr = expr.replace("$__range", "15m")  # Grafana variable; an instant query needs a fixed window
    url = f"{prom}/api/v1/query?query={urllib.parse.quote(expr)}"
    return json.load(urllib.request.urlopen(url, timeout=20))["data"]["result"]


def main(prom, *files):
    """Run every panel query of the dashboards, print the empty ones; returns 1 if any is empty."""
    empty = 0
    for path in files:
        board = json.load(open(path, encoding="utf-8"))
        print(f"== {board['title']} ({path})")
        for panel in board["panels"]:
            for target in panel.get("targets", []):
                result = query(prom, target["expr"])
                empty += not result
                first = f"{float(result[0]['value'][1]):.4g}" if result else "-"
                print(f"{'OK   ' if result else 'EMPTY'} {len(result):3d} series, first {first:>10} | {panel['title']}")
    return 1 if empty else 0


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")  # Vietnamese panel titles; Windows console defaults to cp1252
    sys.exit(main(*sys.argv[1:]))
