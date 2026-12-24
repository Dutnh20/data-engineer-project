"""Materialize tăng dần customer_orders_90d: offline (Parquet DP3 trên MinIO) -> online store (T19, R11).

Dùng: python materialize.py --end <ISO 8601> --report <file.json>   (Airflow truyền data_interval_end)
- Mốc là thời gian của dữ liệu: end = min(--end, event_timestamp mới nhất của nguồn). Dữ liệu giả lập nằm ở 2025, nên
  lấy giờ thật làm end sẽ đẩy mốc của Feast vượt qua mọi snapshot đến sau, và chúng không bao giờ được nạp.
- Lần đầu (Feast chưa có mốc) nạp cả lịch sử bằng materialize(): lúc đó materialize_incremental() lấy
  start = giờ thật - TTL và bỏ sót mọi dòng cũ hơn. Các lần sau dùng materialize_incremental(): Feast tự lấy
  start = end của lần trước, nên chỉ đọc dòng mới. Cửa sổ của Dask gồm cả hai đầu [start, end].
- Nguồn đổi sang bản DP3 khác (Variable edai_feat_version) thì nạp lại cả lịch sử, kể cả khi mốc snapshot không đổi, rồi xóa
  khách mà bản mới không còn. Nhận ra bằng cột created: mỗi lần chạy DP3 ghi một giá trị, online giữ nguyên giá trị đó.
- Báo cáo: số dòng/khách được nạp, và số khách trong online store có event_ts = end (phải bằng số khách của snapshot đó).
"""

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg
from feast import FeatureStore
from feast.infra.online_stores.postgres_online_store.postgres import compute_table_id
from feast.utils import make_tzaware
from psycopg import sql

NAME = "customer_orders_90d"


def plan(last_end: datetime | None, requested_end: datetime, first_ts: datetime, last_ts: datetime,
         same_source: bool) -> tuple[str, datetime, datetime]:
    """(mode, start, end) của lần chạy; mode là initial, reload, incremental hoặc up_to_date."""
    end = min(requested_end, last_ts)
    if last_end is None or not same_source:
        mode = "initial" if last_end is None else "reload"
        return (mode if end >= first_ts else "up_to_date"), first_ts, end
    return ("incremental" if end > last_end else "up_to_date"), last_end, end


def online(store: FeatureStore, fv, query: str, *params) -> psycopg.Cursor:
    """Chạy một câu SQL trên bảng online của fv; {} trong câu là tên bảng."""
    cfg = store.config.online_store
    with psycopg.connect(host=cfg.host, port=cfg.port, dbname=cfg.database, user=cfg.user, password=cfg.password,
                         sslmode=cfg.sslmode) as conn:
        return conn.execute(sql.SQL(query).format(sql.Identifier(compute_table_id(store.project, fv))), params)


def main(argv: list[str] | None = None) -> int:
    """Đọc tham số, chạy materialize tăng dần tới --end và ghi báo cáo JSON; trả mã thoát."""
    parser = argparse.ArgumentParser(description="Feast materialize tăng dần cho customer_orders_90d")
    parser.add_argument("--end", required=True, type=datetime.fromisoformat, help="mốc cuối tối đa, ISO 8601")
    parser.add_argument("--report", required=True, type=Path)
    args = parser.parse_args(argv)

    store = FeatureStore(repo_path=str(Path(__file__).resolve().parent))
    fv = store.get_feature_view(NAME)
    source = fv.batch_source
    df = pd.read_parquet(source.path, columns=["customer_id", source.timestamp_field, source.created_timestamp_column],
                         storage_options={"client_kwargs": {"endpoint_url": source.s3_endpoint_override}})
    ts = pd.to_datetime(df[source.timestamp_field], utc=True)
    last_end = make_tzaware(fv.most_recent_end_time) if fv.most_recent_end_time else None
    created = pd.to_datetime(df[source.created_timestamp_column], utc=True).max().to_pydatetime()
    # So mọi giá trị, không chỉ giá trị lớn nhất: lần nạp lại bị ngắt giữa chừng để lại cả hai bản.
    same_source = online(store, fv, "SELECT DISTINCT created_ts FROM {}").fetchall() == [(created,)]
    mode, start, end = plan(last_end, make_tzaware(args.end), ts.min().to_pydatetime(), ts.max().to_pydatetime(),
                            same_source)

    loaded = df.iloc[0:0]
    if mode == "reload":
        # Feast chỉ ghi đè dòng online khi event_ts mới không cũ hơn, mà bản mới có thể kết thúc ở mốc sớm hơn bản cũ.
        # Hạ mốc thay vì xóa trước: khách vẫn có giá trị cũ trong lúc nạp.
        online(store, fv, "UPDATE {} SET event_ts = %s WHERE event_ts > %s", start, start)
    if mode in ("initial", "reload"):
        store.materialize(start_date=start, end_date=end, feature_views=[NAME])
        online(store, fv, "DELETE FROM {} WHERE created_ts <> %s", created)  # khách chỉ có ở bản nguồn cũ
        loaded = df[(ts >= start) & (ts <= end)]
    elif mode == "incremental":
        store.materialize_incremental(end_date=end, feature_views=[NAME])
        loaded = df[(ts > start) & (ts <= end)]  # dòng đúng mốc start đã nạp ở lần trước
    expected = int(df.loc[ts == end, "customer_id"].nunique())
    at_end = None if mode == "up_to_date" else online(
        store, fv, "SELECT count(DISTINCT entity_key) FROM {} WHERE event_ts = %s", end).fetchone()[0]

    report = {
        "feature_view": NAME, "source": source.path, "mode": mode,
        "window": {"start": start.isoformat(), "end": end.isoformat()},
        "source_rows": len(df), "rows_loaded": len(loaded), "entities_loaded": int(loaded["customer_id"].nunique()),
        "online_entities_at_end": at_end, "expected_entities_at_end": expected,
        "passed": mode == "up_to_date" or at_end == expected,
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
