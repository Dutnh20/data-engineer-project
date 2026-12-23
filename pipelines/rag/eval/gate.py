"""Cổng chất lượng RAG (T63, R56): điểm Ragas trung bình của lần chạy so với baseline đã commit (baseline.json).

Trượt khi một metric được gác thấp hơn baseline quá TOLERANCE, hoặc khi có quá MAX_ERROR_RATE câu không chấm được: câu lỗi
không được tính vào trung bình, nên nhiều lỗi sẽ che điểm thật.
"""

import math

TOLERANCE = 0.05
GATED = ("faithfulness", "context_recall")
MAX_ERROR_RATE = 0.1


def mean(values):
    """Trung bình các điểm chấm được (bỏ None và NaN); None nếu không còn điểm nào."""
    ok = [v for v in values if v is not None and not math.isnan(v)]
    return sum(ok) / len(ok) if ok else None


def check(scores, baseline, errors, questions, tolerance=TOLERANCE):
    """{"metrics": {tên: {score, baseline, min, passed}}, "errors": {...}, "passed"}. So sau khi làm tròn 4 chữ số,
    để đúng bằng baseline - tolerance vẫn qua dù số thực lệch ở chữ số cuối."""
    metrics = {}
    for name in GATED:
        floor = round(baseline[name] - tolerance, 4)
        score = scores.get(name)
        metrics[name] = {"score": score, "baseline": baseline[name], "min": floor,
                         "passed": score is not None and not math.isnan(score) and round(score, 4) >= floor}
    error_rate = errors / questions if questions else 1.0
    errors_ok = error_rate <= MAX_ERROR_RATE
    return {"metrics": metrics, "errors": {"count": errors, "rate": round(error_rate, 4), "max_rate": MAX_ERROR_RATE,
                                           "passed": errors_ok},
            "passed": errors_ok and all(m["passed"] for m in metrics.values())}
