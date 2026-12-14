"""Checks for the LLM platform code that runs without a GPU, model server or warehouse."""

from decimal import Decimal
import json
from pathlib import Path
import unittest

from llm import bench_summary
from llm.ab_eval import extract_sql, informative, is_single_select, normalize, percentile, summarize
from llm.sql_dataset import TEMPLATES, build
from llm.train_lora import tokenize_example

ROOT = Path(__file__).resolve().parents[1]


class DatasetTest(unittest.TestCase):
    def test_build_is_deterministic_and_eval_is_unseen(self):
        train, evaluation = build(seed=42)
        self.assertEqual((train, evaluation), build(seed=42))
        train_sql = {row["messages"][-1]["content"] for row in train}
        self.assertTrue(evaluation)
        self.assertFalse({item["sql"] for item in evaluation} & train_sql)  # eval = tổ hợp tham số chưa học
        self.assertEqual({item["template"] for item in evaluation}, {t[0] for t in TEMPLATES})
        for row in train:
            self.assertEqual([m["role"] for m in row["messages"]], ["system", "user", "assistant"])
            self.assertNotIn("{", row["messages"][1]["content"])  # mọi placeholder đã được thay


class ScoringTest(unittest.TestCase):
    def test_extract_sql(self):
        self.assertEqual(extract_sql("```sql\nSELECT 1;\n```"), "SELECT 1")
        self.assertEqual(extract_sql("Đây:\n```\nselect 2\n```\nxong"), "select 2")
        self.assertEqual(extract_sql(" SELECT 3 ; "), "SELECT 3")

    def test_is_single_select_rejects_writes_and_stacked_statements(self):
        self.assertTrue(is_single_select("SELECT count(*) FROM fact_orders"))
        self.assertTrue(is_single_select("with t as (select 1) select * from t"))
        self.assertFalse(is_single_select("DELETE FROM fact_orders"))
        self.assertFalse(is_single_select("SELECT 1; DROP TABLE fact_orders"))
        self.assertFalse(is_single_select(""))

    def test_normalize_ignores_row_order_and_numeric_type(self):
        self.assertEqual(normalize([("Ha Noi", Decimal("10.5")), ("Da Nang", 3)]),
                         normalize([("Da Nang", 3.0), ("Ha Noi", 10.50)]))
        self.assertNotEqual(normalize([(1,)]), normalize([(2,)]))
        self.assertEqual(normalize([(None, True)]), [("", "True")])

    def test_informative(self):
        self.assertFalse(informative([]))
        self.assertFalse(informative([(None,)]))
        self.assertFalse(informative([(0,)]))
        self.assertTrue(informative([(0,), (7,)]))

    def test_percentile_and_summarize(self):
        self.assertIsNone(percentile([], 95))
        self.assertEqual(percentile([1, 2, 3, 4], 50), 2)
        self.assertEqual(percentile([5], 95), 5)

        def record(variant, correct, error=None, informative_=True, seconds=1.0):
            return {"variant": variant, "correct": correct, "error": error, "informative": informative_,
                    "seconds": seconds, "completion_tokens": 10}

        summary = summarize([record("edai-sql-v1", True), record("edai-sql-v1", False, "SyntaxError", seconds=3.0),
                             record("edai-sql-v2", True, informative_=False), record(None, False, "http 451")])
        self.assertEqual(set(summary), {"edai-sql-v1", "edai-sql-v2"})  # request bị chặn không thuộc phiên bản nào
        self.assertEqual(summary["edai-sql-v1"]["accuracy"], 0.5)
        self.assertEqual(summary["edai-sql-v1"]["sql_error_rate"], 0.5)
        self.assertEqual(summary["edai-sql-v1"]["latency_mean_s"], 2.0)
        self.assertIsNone(summary["edai-sql-v2"]["accuracy"])  # không có câu chấm được


class FakeTokenizer:
    """One token per character; enough to check which positions carry loss."""
    eos_token = "$"

    def apply_chat_template(self, messages, tokenize, add_generation_prompt):
        return "".join(f"<{m['role']}>{m['content']}" for m in messages) + "<assistant>"

    def __call__(self, text, add_special_tokens):
        return {"input_ids": [ord(c) for c in text]}


class TrainTest(unittest.TestCase):
    def test_loss_only_on_answer(self):
        messages = [{"role": "system", "content": "s"}, {"role": "user", "content": "q"},
                    {"role": "assistant", "content": "SELECT 1"}]
        example = tokenize_example(FakeTokenizer(), messages, max_len=100)
        prompt_len = len("<system>s<user>q<assistant>")
        self.assertEqual(example["labels"][:prompt_len], [-100] * prompt_len)
        self.assertEqual(example["labels"][prompt_len:], [ord(c) for c in "SELECT 1$"])
        self.assertEqual(len(example["input_ids"]), len(example["labels"]))
        self.assertEqual(len(tokenize_example(FakeTokenizer(), messages, max_len=10)["labels"]), 10)


class BenchTest(unittest.TestCase):
    def test_result_line_roundtrip_to_table(self):
        saved = {"max_concurrency": 4, "completed": 64, "mean_ttft_ms": 12.345, "ttfts": [0.1] * 64}
        line = bench_summary.result_line(saved, "optimized/vllm")
        self.assertNotIn("ttfts", line)  # chỉ giữ cột của bảng, không in mảng từng request
        results = bench_summary.parse(["INFO bench done", line])
        self.assertEqual(results[0]["label"], "optimized/vllm")
        rows = bench_summary.table(results).splitlines()
        self.assertEqual(len(rows), 3)
        self.assertIn("| optimized/vllm | 4 | 64 | - | - | 12.35 |", rows[2])


class DashboardTest(unittest.TestCase):
    def test_dashboard_is_valid_json_with_queries(self):
        dashboard = json.loads((ROOT / "infra/k8s/llm/llm-telemetry-dashboard.json").read_text(encoding="utf-8"))
        panels = [p for p in dashboard["panels"] if p["type"] != "row"]
        self.assertTrue(panels)
        self.assertTrue(all(t["expr"] for p in panels for t in p["targets"]))


if __name__ == "__main__":
    unittest.main()
