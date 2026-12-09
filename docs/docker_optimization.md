# Tối ưu Docker image của generator

Image `generator` dùng cho mọi bước phía nguồn: sinh Parquet, validate, upload lên MinIO, phát stream vào Kafka
(service `generator` trong `compose.yaml` dùng image `edai-synthetic-generator:1.1.0`).
Có hai Dockerfile để so sánh. Cả hai dùng cùng `requirements.lock`, cùng mã nguồn, cùng entrypoint, cùng user không phải root.
Khác biệt duy nhất là cách build:

| | Baseline | Tối ưu |
|---|---|---|
| File | [`Dockerfile.baseline`](../Dockerfile.baseline) | [`Dockerfile`](../Dockerfile) |
| Số stage | 1 | 2: `wheels` → `runtime` |
| Base image của image cuối | `python:3.12.12-bookworm` (bản đầy đủ) | `python:3.12.12-slim-bookworm` |
| Tag | `edai-generator:baseline` | `edai-synthetic-generator:1.1.0` |

## 1. Kết quả đo

Đo ngày 08/12/2026 trên Docker Desktop (Windows) bằng `docker image inspect --format '{{.Size}}'`.
File bằng chứng: [`evidence/image_sizes.csv`](../evidence/image_sizes.csv).

| Image | Byte | MiB |
|---|---:|---:|
| Baseline | 1.813.766.615 | 1.729,74 |
| Tối ưu | 533.954.403 | 509,22 |
| **Giảm** | **1.279.812.212** | **−70,56%** |

![Kích thước hai image](images/docker/01_sizes.png)
*Ảnh 1: `docker images`. Image tối ưu khoảng 509 MiB, image baseline khoảng 1,73 GiB.*

## 2. Dung lượng giảm ở phần nào

Cộng kích thước từng layer trong `docker history` rồi chia theo nguồn gốc của layer (đơn vị MiB):

| Phần của image | Baseline | Tối ưu | Chênh lệch |
|---|---:|---:|---:|
| Base image (hệ điều hành + Python), kể cả layer apt của bản tối ưu | 1.039,5 | 137,4 | −902,1 |
| Thư viện Python (`pip install`) | 244,8 | 244,8 | 0 |
| Mã nguồn, config, user | 0,3 | 0,3 | 0 |
| **Tổng các layer** | **1.284,7** | **382,6** | **−70,2%** |

`docker history` và `docker image inspect` đo theo hai cách khác nhau, nên số tuyệt đối không bằng nhau.
Tỷ lệ giảm của hai cách gần như trùng nhau (70,2% và 70,6%).

**Kết luận:** toàn bộ phần giảm đến từ việc đổi base image của image cuối sang bản `slim`.
Layer thư viện Python giống hệt nhau ở hai image vì cả hai cùng chỉ cài wheel dựng sẵn (`--only-binary=:all:`) và không giữ cache pip (`--no-cache-dir`).

![docker history của baseline](images/docker/02_history_baseline.png)
*Ảnh 2: `docker history edai-generator:baseline`. Các layer của `python:3.12.12-bookworm` chiếm phần lớn dung lượng; layer `pip install` khoảng 257 MB.*

![docker history của bản tối ưu](images/docker/03_history_optimized.png)
*Ảnh 3: `docker history edai-synthetic-generator:1.1.0`. Base `slim` nhỏ hơn nhiều; layer `pip install` vẫn khoảng 257 MB; không có layer nào chứa file wheel.*

## 3. Các kỹ thuật trong `Dockerfile` và tác dụng của từng kỹ thuật

| # | Kỹ thuật | Vị trí | Tác dụng | Ảnh hưởng kích thước ở lần đo này |
|---|---|---|---|---|
| 1 | Image cuối dùng base `slim` | [Dockerfile:7](../Dockerfile#L7) | Bỏ compiler, header, tài liệu và các gói hệ thống mà bản `bookworm` đầy đủ có sẵn nhưng lúc chạy không dùng | **−902 MiB**, toàn bộ phần giảm |
| 2 | Multi-stage build | [Dockerfile:2-5](../Dockerfile#L2-L5) | Stage `wheels` dùng image đầy đủ để tải (và nếu cần thì biên dịch) wheel. Stage `runtime` cài offline từ wheel (`--no-index`), không cần Internet hay compiler | 0 với bộ thư viện hiện tại, vì mọi package đều có wheel dựng sẵn. Khi thêm một package phải biên dịch, compiler và file build chỉ nằm ở stage `wheels`, không vào image cuối |
| 3 | Bind mount thư mục wheel | [Dockerfile:13-14](../Dockerfile#L13-L14) | `/wheels` chỉ được gắn vào trong lúc `pip install`, nên file wheel không thành một layer. Nếu dùng `COPY --from=wheels`, các file wheel sẽ nằm lại trong image cuối | Không có layer wheel nào (xem ảnh 3) |
| 4 | `pip install --no-cache-dir` | [Dockerfile:14](../Dockerfile#L14) | Không lưu cache tải về của pip trong layer | Cả hai Dockerfile đều dùng, nên không tạo chênh lệch |
| 5 | Chỉ cài đúng thư viện hệ thống cần | [Dockerfile:9-10](../Dockerfile#L9-L10) | Bản slim thiếu `libgomp1`; cài thêm `libstdc++6`, `libgomp1` cho các wheel biên dịch sẵn (pyarrow, duckdb) và `ca-certificates`. Dùng `--no-install-recommends` và xóa `/var/lib/apt/lists` | +3,5 MiB, phần phải trả để dùng bản slim |
| 6 | `.dockerignore` | [.dockerignore](../.dockerignore) | Loại `output/` (dữ liệu sinh ra, có thể tới hàng trăm GB), `.env`, `.git`, `evidence`, `docs` khỏi build context | Build không gửi dữ liệu thừa và không lộ `.env`; không thay đổi kích thước image vì mọi lệnh `COPY` đều chỉ định thư mục cụ thể |
| 7 | User không phải root (uid 10001) | [Dockerfile:15,21](../Dockerfile#L15) | Container không chạy bằng root | Tối ưu bảo mật, không phải kích thước |

## 4. Image tối ưu vẫn chạy đúng

Hai image in ra cùng một danh sách lệnh:

![Hai image chạy --help](images/docker/04_help.png)
*Ảnh 4: `--help` của hai image cho cùng các lệnh `offline, validate, plan-stream, produce, consume, upload, preview`.*

Mọi bước sinh dữ liệu, upload MinIO và phát Kafka trong [BAT_DAU_O_DAY.md](../BAT_DAU_O_DAY.md) đều chạy bằng image tối ưu.
Kết quả nằm trong `output/smoke` (`evidence/validation.json` có `passed: true`, `stream/delivery_report.json` có `passed: true`).

## 5. Cách đo lại

```powershell
docker build -f Dockerfile.baseline -t edai-generator:baseline .
docker build -f Dockerfile -t edai-synthetic-generator:1.1.0 .
"=== baseline ==="; docker run --rm edai-generator:baseline --help | Select-Object -First 3
"=== optimized ==="; docker run --rm edai-synthetic-generator:1.1.0 --help | Select-Object -First 3
$before = [long](docker image inspect edai-generator:baseline --format '{{.Size}}')
$after = [long](docker image inspect edai-synthetic-generator:1.1.0 --format '{{.Size}}')
[pscustomobject]@{
    baseline_bytes = $before
    optimized_bytes = $after
    baseline_MiB = [math]::Round($before / 1MB, 2)
    optimized_MiB = [math]::Round($after / 1MB, 2)
    reduction_percent = [math]::Round(100 * ($before - $after) / $before, 2)
} | Export-Csv -Path evidence\image_sizes.csv -NoTypeInformation -Encoding UTF8
docker history edai-generator:baseline
docker history edai-synthetic-generator:1.1.0
```

## 6. Giới hạn

- Kích thước ở đây là số `docker image inspect` trên máy local, không phải kích thước nén khi push lên registry.
- Phần còn lại lớn nhất của image tối ưu là thư viện Python (khoảng 245 MiB, chủ yếu pyarrow và duckdb). Phần này chỉ giảm được nếu bỏ bớt thư viện.
- Chỉ image generator được so sánh baseline/tối ưu. Các image Spark, Airflow và Flink dùng base chính thức của từng công cụ.
- Các tag image cố định phục vụ lab local, không phải khuyến nghị bảo mật cho production.
