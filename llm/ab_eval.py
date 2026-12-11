"""Đánh giá A/B hai phiên bản LLM qua agentgateway: độ đúng khi chạy SQL thật, độ trễ, token, theo từng phiên bản.

Client chỉ gọi model ảo "edai-sql"; gateway chia traffic giữa edai-sql-v1 / edai-sql-v2 và trường "model" trong
response cho biết phiên bản nào đã trả lời. Mỗi câu hỏi eval được gửi --rounds lần để cả hai nhánh đều có mẫu.
SQL do model sinh ra là dữ liệu không tin cậy: chỉ chạy một câu SELECT/WITH, trong kết nối read-only có timeout.

  WAREHOUSE_DSN=postgresql://reader:...@warehouse/edai_dw LLM_API_KEY=... python -m llm.ab_eval \
      --gateway http://agentgateway-proxy.agentgateway-system/v1 --eval eval.jsonl --out ab_result.json
"""
import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import time
import urllib.error
import urllib.request

from llm.sql_dataset import SYSTEM_PROMPT

FENCE = re.compile(r"```(?:sql)?\s*(.*?)```", re.S | re.I)


def extract_sql(text):
    """The SQL inside a markdown fence if any, else the whole reply, without the trailing semicolon."""
    match = FENCE.search(text)
    return (match.group(1) if match else text).strip().rstrip(";").strip()


def is_single_select(sql):
    """Only one read query: starts with SELECT/WITH and has no other statement after a semicolon."""
    return bool(re.match(r"(?is)^\s*(select|with)\b", sql)) and ";" not in sql


def normalize(rows):
    """Order-insensitive, type-tolerant form of a result: numbers rounded to 2 decimals."""
    def cell(value):
        if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
            return f"{Decimal(str(value)):.2f}"
        return "" if value is None else str(value)
    return sorted(tuple(cell(v) for v in row) for row in rows)


def informative(rows):
    """A gold result that can tell right from wrong: not empty and not only NULL/0."""
    return any(cell not in ("", "0.00") for row in normalize(rows) for cell in row)


def chat(base_url, api_key, model, question, timeout=120):
    """One chat completion; returns (reply text, served model, usage dict, seconds, HTTP status)."""
    body = json.dumps({"model": model, "temperature": 0, "max_tokens": 256, "messages": [
        {"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": question}]}).encode()
    request = urllib.request.Request(f"{base_url.rstrip('/')}/chat/completions", data=body, method="POST", headers={
        "Content-Type": "application/json", "Authorization": f"Bearer {api_key}"})
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            data = json.load(response)
    except urllib.error.HTTPError as exc:
        return "", None, {}, time.perf_counter() - start, exc.code
    except (urllib.error.URLError, TimeoutError):
        return "", None, {}, time.perf_counter() - start, 0  # mạng/timeout: ghi nhận là lỗi, không dừng cả lượt
    return (data["choices"][0]["message"]["content"] or "", data.get("model"), data.get("usage") or {},
            time.perf_counter() - start, 200)


def percentile(values, q):
    """Nearest-rank percentile (q in 0..100); None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, max(0, round(q / 100 * len(ordered)) - 1))]


def summarize(records):
    """Per served model: samples, accuracy on informative questions, SQL error rate, latency, tokens."""
    summary = {}
    for variant in sorted({r["variant"] for r in records if r["variant"]}):
        rows = [r for r in records if r["variant"] == variant]
        scored = [r for r in rows if r["informative"]]
        latency = [r["seconds"] for r in rows]
        summary[variant] = {
            "samples": len(rows),
            "scored": len(scored),
            "accuracy": sum(r["correct"] for r in scored) / len(scored) if scored else None,
            "sql_error_rate": sum(r["error"] is not None for r in rows) / len(rows),
            "latency_mean_s": sum(latency) / len(latency),
            "latency_p95_s": percentile(latency, 95),
            "completion_tokens_mean": sum(r["completion_tokens"] for r in rows) / len(rows),
        }
    return summary


def push_metrics(url, summary):
    """Write the summary to Prometheus PushGateway (Grafana panel 'A/B'); text format, no extra library."""
    lines = []
    for metric, key in (("edai_llm_ab_accuracy", "accuracy"), ("edai_llm_ab_sql_error_rate", "sql_error_rate"),
                        ("edai_llm_ab_latency_p95_seconds", "latency_p95_s"), ("edai_llm_ab_samples", "samples")):
        lines.append(f"# TYPE {metric} gauge")
        lines += [f'{metric}{{variant="{v}"}} {s[key]}' for v, s in summary.items() if s[key] is not None]
    request = urllib.request.Request(f"{url.rstrip('/')}/metrics/job/llm_ab_eval", method="PUT",
                                     data=("\n".join(lines) + "\n").encode())
    urllib.request.urlopen(request, timeout=10).close()


def main():
    """Ask every eval question --rounds times through the gateway and score each answer by executing it."""
    import psycopg

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--gateway", required=True, help="Base URL OpenAI-compatible, ví dụ http://.../v1")
    parser.add_argument("--model", default="edai-sql")
    parser.add_argument("--eval", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--out", type=Path, default=Path("ab_result.json"))
    parser.add_argument("--pushgateway", help="URL PushGateway, ví dụ http://prometheus-pushgateway.monitoring:9091")
    args = parser.parse_args()

    items = [json.loads(line) for line in args.eval.read_text(encoding="utf-8").splitlines() if line.strip()]
    # Read-only + timeout ở mức kết nối: mọi transaction (kể cả SQL do model sinh) không ghi được, không chạy quá 5 giây.
    conn = psycopg.connect(os.environ["WAREHOUSE_DSN"], autocommit=True,
                           options="-c default_transaction_read_only=on -c statement_timeout=5000")

    def run(sql):
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchmany(1000)

    gold = {item["question"]: run(item["sql"]) for item in items}
    records = []
    for round_index in range(args.rounds):
        for item in items:
            text, variant, usage, seconds, status = chat(args.gateway, os.environ["LLM_API_KEY"], args.model,
                                                         item["question"])
            sql, error, correct = extract_sql(text), None, False
            if status != 200:
                error = f"http {status}"
            elif not is_single_select(sql):
                error = "not a single SELECT"
            else:
                try:
                    correct = normalize(run(sql)) == normalize(gold[item["question"]])
                except psycopg.Error as exc:
                    error = type(exc).__name__
            records.append({"round": round_index, "template": item["template"], "question": item["question"],
                            "variant": variant, "sql": sql, "correct": correct, "error": error,
                            "informative": informative(gold[item["question"]]), "seconds": seconds,
                            "completion_tokens": usage.get("completion_tokens", 0)})
    conn.close()
    summary = summarize(records)
    args.out.write_text(json.dumps({"summary": summary, "records": records}, ensure_ascii=False, indent=2),
                        encoding="utf-8")
    if args.pushgateway:
        push_metrics(args.pushgateway, summary)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
