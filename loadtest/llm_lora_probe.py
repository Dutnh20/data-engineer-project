"""T28 probe (runs in a pod of namespace llm, code of llm/ mounted at /app/llm): vLLM serves both LoRA adapters.

Lists /v1/models through the llm-d router, then asks the first N eval questions (parameter combinations unseen in
training) to the base model and to each adapter, and prints each answer with whether it equals the gold SQL text.
Execution accuracy against the warehouse is T33 (llm/ab_eval.py); this only shows that each adapter is really applied.
"""
import json
import os
import urllib.request

from llm.ab_eval import extract_sql
from llm.sql_dataset import SYSTEM_PROMPT, build

ROUTER = os.environ.get("ROUTER", "http://llm-d-router-epp.llm.svc.cluster.local/v1")
MODELS = ["edai-base", "edai-sql-v1", "edai-sql-v2"]


def call(path, body=None):
    """GET (body None) or POST JSON to the llm-d router; returns the JSON reply."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(ROUTER + path, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.load(response)


def same(a, b):
    """Two SQL texts are equal ignoring extra whitespace, a trailing ';' and case."""
    return " ".join(a.rstrip().rstrip(";").split()).lower() == " ".join(b.rstrip().rstrip(";").split()).lower()


served = sorted(model["id"] for model in call("/models")["data"])
print("/v1/models:", served)
missing = sorted(set(MODELS) - set(served))
matches = {model: 0 for model in MODELS}
questions = build()[1][: int(os.environ.get("N", "6"))]
for row in questions:
    print(f"\nQ: {row['question']}\n   gold:        {row['sql']}")
    for model in MODELS:
        answer = call("/chat/completions", {
            "model": model, "temperature": 0, "max_tokens": 256,
            "messages": [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": row["question"]}]})
        sql = extract_sql(answer["choices"][0]["message"]["content"])
        hit = same(sql, row["sql"])
        matches[model] += hit
        print(f"   {model:<12} {'=' if hit else '≠'} {' '.join(sql.split())}")
print(f"\nkhớp nguyên văn gold ({len(questions)} câu):", matches)
if missing:
    raise SystemExit(f"thiếu model: {missing}")
