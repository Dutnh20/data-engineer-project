"""So sánh kết quả các job Flink (baseline, tối ưu, phương án dự phòng) với dữ liệu thật trong Kafka.

Nguồn sự thật (chọn một):
- --bootstrap kafka:9092 : đọc hết hai topic từ Kafka (khuyên dùng; cần confluent_kafka, có sẵn trong image generator).
- --report <stream_report.json> : số liệu DP4 Spark đã đo (không có tổng tiền; Kafka phải chưa đổi từ lúc chạy DP4).

Đọc CSV Flink ở <flink-out>/<job>/<sink>/ (không header, bỏ file ẩn đang ghi dở) và tính cho mỗi job:
- events_counted, amount_counted : tổng cột đếm và cột tiền trong mọi cửa sổ.
- dropped_vs_kafka_rows : số dòng Kafka không vào cửa sổ nào. Với job không loại trùng = số event bị bỏ vì đến muộn.
- extra_vs_distinct     : số event bị đếm thừa so với số event_id duy nhất (bản trùng còn sót).
- correct               : đếm đúng số event duy nhất (và đúng tổng tiền nếu có).
Nếu một event_id clickstream xuất hiện nhiều lần (clickstream không có bản trùng cố ý), topic đang chứa nhiều lần replay:
so sánh baseline khi đó vô nghĩa, script báo `valid_comparison: false` và thoát mã 2.

Cách dùng (trong image generator, thư mục repo mount ở /work):
  python scripts/summarize_flink.py --bootstrap kafka:9092 --flink-out output/flink_out
"""
import argparse
import csv
import json
import sys
import uuid
from collections import Counter
from pathlib import Path

SINKS = {
    # sink: (topic suffix, cột đếm, cột tiền hoặc None)
    "click_windows": ("clickstream", 4, None),
    "callback_windows": ("payment_callbacks", 3, 4),
}


def window_totals(folder, count_col, amount_col=None):
    """Tổng cột đếm (và cột tiền) trong mọi file CSV của một sink; trả (số cửa sổ, tổng đếm, tổng tiền|None)."""
    windows = total = 0
    amount = 0 if amount_col is not None else None
    for path in sorted(Path(folder).rglob("*")):
        if not path.is_file() or path.name.startswith("."):
            continue
        with path.open(encoding="utf-8", newline="") as fh:
            for row in csv.reader(fh):
                if not row:
                    continue
                windows += 1
                total += int(row[count_col])
                if amount is not None:
                    if row[amount_col] == "":
                        amount = None  # job không tính tiền (ví dụ COUNT DISTINCT)
                    else:
                        amount += int(row[amount_col])
    return windows, total, amount


def kafka_truth(bootstrap, topic, timeout=30):
    """Đọc toàn bộ topic tới high watermark hiện tại: số dòng, event_id duy nhất, số lần lặp tối đa, tổng tiền."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "edai-summary-" + uuid.uuid4().hex,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    try:
        meta = consumer.list_topics(topic, timeout=timeout).topics.get(topic)
        if meta is None or meta.error is not None:
            raise RuntimeError(f"Không có topic {topic}")
        assignments, remaining = [], {}
        for partition in meta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=timeout)
            if high > low:
                assignments.append(TopicPartition(topic, partition, low))
                remaining[partition] = high
        if not assignments:
            raise RuntimeError(f"Topic {topic} không còn message nào (chưa produce, hoặc đã hết retention). "
                               "Chạy lại generator produce --fresh-topics.")
        consumer.assign(assignments)
        seen, rows, bad = Counter(), 0, 0
        amount_all = amount_distinct = 0
        while remaining:
            message = consumer.poll(timeout)
            if message is None:
                raise RuntimeError(f"Hết thời gian đọc {topic}; còn partition {sorted(remaining)}")
            if message.error():
                raise RuntimeError(str(message.error()))
            if message.offset() >= remaining.get(message.partition(), -1):
                remaining.pop(message.partition(), None)
                continue
            rows += 1
            try:
                event = json.loads(message.value())
                event_id = event["event_id"]
            except (ValueError, KeyError, TypeError):
                bad += 1
            else:
                amount = event.get("amount") or 0
                amount_all += amount
                if event_id not in seen:
                    amount_distinct += amount
                seen[event_id] += 1
            if message.offset() + 1 >= remaining.get(message.partition(), 0):
                remaining.pop(message.partition(), None)
        return {"kafka_rows": rows, "unparseable_rows": bad, "distinct_events": len(seen),
                "max_copies_of_one_event": max(seen.values(), default=0),
                "amount_all_rows": amount_all, "amount_distinct_events": amount_distinct}
    finally:
        consumer.close()


def report_truth(report_path, name):
    """Số liệu từ stream_report.json của DP4 (không có tổng tiền)."""
    info = json.loads(Path(report_path).read_text(encoding="utf-8"))["topics"][name]
    return {"kafka_rows": info["kafka_rows"], "unparseable_rows": info.get("unparseable_rows", 0),
            "distinct_events": info["distinct_event_ids_in_kafka"], "max_copies_of_one_event": None,
            "duplicate_rows": info["duplicate_rows_in_kafka"],
            "amount_all_rows": None, "amount_distinct_events": None}


def summarize(truth, flink_out):
    """Ghép số thật với output của từng job Flink có trong flink_out."""
    jobs = sorted(p.name for p in Path(flink_out).iterdir() if p.is_dir()) if Path(flink_out).exists() else []
    result = {}
    for sink, (name, count_col, amount_col) in SINKS.items():
        expected = truth[name]
        row = {"expected": expected, "jobs": {}}
        for job in jobs:
            folder = Path(flink_out) / job / sink
            if not folder.exists():
                continue
            windows, counted, amount = window_totals(folder, count_col, amount_col)
            job_row = {"windows": windows, "events_counted": counted,
                       "dropped_vs_kafka_rows": expected["kafka_rows"] - expected["unparseable_rows"] - counted,
                       "extra_vs_distinct": counted - expected["distinct_events"]}
            correct = counted == expected["distinct_events"]
            if amount_col is not None:
                job_row["amount_counted"] = amount
                if amount is not None and expected["amount_distinct_events"] is not None:
                    job_row["amount_extra_vs_distinct"] = amount - expected["amount_distinct_events"]
                    correct = correct and amount == expected["amount_distinct_events"]
            job_row["correct"] = correct
            row["jobs"][job] = job_row
        result[sink] = row
    clicks = truth["clickstream"]
    replays = clicks["max_copies_of_one_event"]
    if replays is None:  # từ báo cáo DP4: clickstream không có bản trùng cố ý
        replays = 1 if clicks.get("duplicate_rows", 0) == 0 else 2
    valid = replays == 1
    result["valid_comparison"] = valid
    if not valid:
        result["warning"] = ("Kafka đang chứa nhiều lần replay (cùng event_ts, cùng event_id). Baseline bỏ gần hết lần "
                             "replay sau vì coi là đến muộn, nên số baseline không đo đúng late arrival. Chạy lại "
                             "`produce --fresh-topics` rồi chạy lại các job Flink.")
    return result


def main():
    """Đối chiếu CSV của từng job Flink với Kafka (hoặc báo cáo DP4), ghi báo cáo JSON và in ra màn hình."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--bootstrap", help="Kafka bootstrap, ví dụ kafka:9092 (trong network compose)")
    source.add_argument("--report", help="stream_report.json của DP4")
    parser.add_argument("--topic-prefix", default="edai")
    parser.add_argument("--flink-out", default="output/flink_out")
    parser.add_argument("--json-out", help="Ghi kết quả ra file (mặc định flink_summary.json cạnh <flink-out>)")
    args = parser.parse_args()
    if args.bootstrap:
        truth = {name: kafka_truth(args.bootstrap, f"{args.topic_prefix}.{name}") for name, _, _ in SINKS.values()}
    else:
        truth = {name: report_truth(args.report, name) for name, _, _ in SINKS.values()}
    result = summarize(truth, args.flink_out)
    text = json.dumps(result, indent=2, ensure_ascii=False)
    # Thư mục flink_out thuộc user của container Flink nên ghi kết quả ra cạnh nó.
    out = Path(args.json_out or Path(args.flink_out).parent / "flink_summary.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text + "\n", encoding="utf-8")
    print(text)
    sys.exit(0 if result["valid_comparison"] else 2)


if __name__ == "__main__":
    main()
