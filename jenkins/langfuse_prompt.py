"""Prompt của agent trong Langfuse (T54, R34): CI lấy bản có nhãn production để deploy, cluster.sh langfuse tạo bản đầu.

    python langfuse_prompt.py get <name> <out-file>    ghi nội dung prompt ra file, in {"name", "version", "sha256"}
    python langfuse_prompt.py seed <name> <file>       tạo prompt từ file với nhãn production nếu Langfuse chưa có
Env: LANGFUSE_HOST, LANGFUSE_PUBLIC_KEY, LANGFUSE_SECRET_KEY. Chỉ dùng thư viện chuẩn: chạy được trong python:3.12-slim.
"""

import base64
import hashlib
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

LABEL = "production"


def call(method, path, body=None):
    """Public API của Langfuse, xác thực Basic bằng cặp key của project."""
    token = base64.b64encode(f"{os.environ['LANGFUSE_PUBLIC_KEY']}:{os.environ['LANGFUSE_SECRET_KEY']}".encode()).decode()
    request = urllib.request.Request(os.environ["LANGFUSE_HOST"].rstrip("/") + path, method=method,
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": f"Basic {token}", "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as reply:
        return json.loads(reply.read())


def production(name):
    """Bản prompt có nhãn production của `name` (HTTPError 404 nếu chưa có)."""
    return call("GET", f"/api/public/v2/prompts/{urllib.parse.quote(name, safe='')}?label={LABEL}")


def get(name, out):
    """Ghi prompt production của `name` ra file `out`, in name/version/sha256 để log build truy được bản đã deploy."""
    prompt = production(name)
    text = prompt["prompt"]
    if prompt.get("type") != "text" or not isinstance(text, str) or not text.strip():
        raise SystemExit(f"{name}: prompt {LABEL} rỗng hoặc không phải dạng text")
    with open(out, "w", encoding="utf-8", newline="") as f:
        f.write(text)
    info = {"name": name, "version": prompt["version"], "sha256": hashlib.sha256(text.encode()).hexdigest()}
    print(json.dumps(info))
    return info


def seed(name, path):
    """Tạo version đầu của prompt từ file `path` nếu Langfuse chưa có bản production; đã có thì giữ nguyên."""
    try:
        print(f"{name}: đã có version {production(name)['version']}")
        return
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
    with open(path, encoding="utf-8", newline="") as f:
        text = f.read()
    created = call("POST", "/api/public/v2/prompts", {"name": name, "type": "text", "prompt": text, "labels": [LABEL]})
    print(f"{name}: tạo version {created['version']}")


if __name__ == "__main__":
    command, name, path = sys.argv[1:4]
    {"get": get, "seed": seed}[command](name, path)
