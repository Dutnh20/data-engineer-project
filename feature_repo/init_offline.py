"""Chuẩn bị chỗ ghi offline của Feast trên MinIO; chạy trước lần push đầu tiên, chạy lại nhiều lần vẫn an toàn.

Dask offline store ghi push ONLINE_AND_OFFLINE bằng cách đọc file Parquet đích để lấy schema rồi ghi lại cả file,
nên file clickstream phải có sẵn (rỗng, đúng schema, đúng thứ tự cột của job push). Dùng: python init_offline.py
"""

import pyarrow as pa
import pyarrow.parquet as pq
import s3fs

import definitions as d

fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": d.S3_ENDPOINT})
if not fs.exists(d.OFFLINE_BUCKET):
    fs.mkdir(d.OFFLINE_BUCKET)
target = d.clickstream_offline.path.removeprefix("s3://")
# ns: cast từ timestamp của pandas (ns hoặc us) sang ns không bao giờ mất dữ liệu.
ts = pa.timestamp("ns", tz="UTC")
schema = pa.schema([("customer_id", pa.int64()), ("event_timestamp", ts), ("created", ts)]
                   + [(f.name, pa.int64()) for f in d.customer_clickstream_live.features])
if fs.exists(target):
    with fs.open(target, "rb") as f:
        current = pq.ParquetFile(f)
        old_schema, rows = current.schema_arrow, current.metadata.num_rows
    if old_schema.equals(schema):
        raise SystemExit(0)
    if rows:  # không bao giờ xoá dữ liệu đã push; đổi schema khi đã có dữ liệu thì phải migrate tay
        raise SystemExit(f"s3://{target} có {rows} dòng với schema cũ, không tự ghi đè")
with fs.open(target, "wb") as out:
    pq.write_table(schema.empty_table(), out)
print(f"created s3://{target}")
