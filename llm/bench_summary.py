"""Gom kết quả `vllm bench serve` (dòng "RESULT {json}" trong log Job benchmark) thành bảng Markdown.

  kubectl -n llm logs job/llm-bench-optimized | python -m llm.bench_summary > docs/llm_benchmark_result.md
Trong Job, sau mỗi lần chạy: python -m llm.bench_summary --result r.json --label optimized/vllm (in một dòng RESULT).
"""
import argparse
import json
import sys

COLUMNS = [("label", "Cấu hình"), ("max_concurrency", "Đồng thời"), ("completed", "Xong"),
           ("request_throughput", "Req/s"), ("output_throughput", "Token ra/s"), ("mean_ttft_ms", "TTFT TB (ms)"),
           ("p99_ttft_ms", "TTFT p99 (ms)"), ("mean_tpot_ms", "TPOT TB (ms)"), ("mean_e2el_ms", "E2E TB (ms)")]


def result_line(result, label):
    """One log line with only the table columns: the saved result also holds every per-request latency."""
    return "RESULT " + json.dumps({key: result.get(key) for key, _ in COLUMNS} | {"label": label})


def parse(lines):
    """Result dicts from lines that start with RESULT, in input order."""
    return [json.loads(line.split("RESULT", 1)[1]) for line in lines if line.startswith("RESULT ")]


def table(results):
    """Markdown table; numbers rounded to 2 decimals, missing keys shown as '-'."""
    def cell(value):
        return "-" if value is None else f"{value:.2f}" if isinstance(value, float) else str(value)
    out = ["| " + " | ".join(title for _, title in COLUMNS) + " |", "|" + "---|" * len(COLUMNS)]
    out += ["| " + " | ".join(cell(r.get(key)) for key, _ in COLUMNS) + " |" for r in results]
    return "\n".join(out)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--result", help="File JSON của vllm bench serve --save-result; bỏ trống thì đọc log từ stdin")
    parser.add_argument("--label", default="")
    args = parser.parse_args()
    if args.result:
        with open(args.result, encoding="utf-8") as handle:
            print(result_line(json.load(handle), args.label))
    else:
        print(table(parse(sys.stdin.read().splitlines())))
