#!/bin/sh
# pytest + coverage (ngưỡng 90% ở addopts của pyproject) của một service, chạy trong image của service đó, thư mục làm việc
# là services/<svc>. Gói test lấy từ extra "test" của pyproject; bỏ mutmut vì mutation test không chạy ở bước này.
set -eu
packages=$(python - <<'PY'
import tomllib
extras = tomllib.load(open("pyproject.toml", "rb"))["project"]["optional-dependencies"]["test"]
print(" ".join(p for p in extras if not p.startswith("mutmut")))
PY
)
pip install -q --user $packages
exec python -m pytest -q -p no:cacheprovider
