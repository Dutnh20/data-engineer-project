# Nền tảng agent EDAI-2 (T44–T51)

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T44: kagent 1.x + Agent Substrate, sandbox gVisor có egress mặc định bị chặn (R20) | Xong ngày 2026-12-21 (k3d local) | Mục 1, [evidence/sandbox_egress_v1.txt](evidence/sandbox_egress_v1.txt) |
| T51: kagent UI qua NGINX, basic auth + rate limit (R40, R42) | Xong ngày 2026-12-21 (k3d local) | Mục 2, [evidence/agents_ui_v1.txt](evidence/agents_ui_v1.txt) |
| T48: KEDA scale WorkerPool 2..6 (R19, R25) | Xong ngày 2026-12-21 (k3d local) | Mục 3, [evidence/keda_scale_v1.txt](evidence/keda_scale_v1.txt) |
| T45–T47, T49, T50: agent, coordinator, fleet, registry | Chưa làm | |

## 1. T44: kagent và sandbox

```bash
bash infra/local/cluster.sh kagent          # kagent 1.0.1 + Substrate 1.0.0, Postgres đi kèm, WorkerPool kagent-default
bash infra/local/cluster.sh sandbox-check   # R20: 8 kiểm tra egress, exit 1 nếu có kiểm tra hỏng
```

**Cài đặt.** `kagent install` (binary chính thức, chạy trong image tools vì `helm.exe` bị Windows Application Control
chặn) tạo 7 release Helm: `kagent`, `kagent-crds`, `substrate`, `substrate-crds`, `substrate-podcert`,
`substrate-atelet`, cùng Postgres. Agent chạy dưới dạng actor trên WorkerPool `kagent-default`, SandboxConfig
`gvisor-default` (runsc). Sau khi install, `cluster.sh` đặt thêm `config.sandboxes.guestImage`, vì chart để trống
giá trị này và sandbox độc lập (SandboxTemplate) cần guest image ghim digest.

**Egress (R20).** Mọi kết nối ra ngoài của actor đi qua `atenet-egress` (namespace `ate-system`). Mặc định không có
gì được phép. Một `EgressPolicy` (namespace của agent) liệt kê các origin `scheme://host[:port]` được cấp; workload
tham chiếu nó qua `egressPolicyRefs`. Hành vi đo được:

| Đích | Kết quả |
|---|---|
| Origin đã cấp (`https://pypi.org`) | HTTP 200 |
| Hostname ngoài allow-list, cả service trong cluster | Không phân giải được tên (DNS chỉ trả tên đã cấp) |
| HTTP thường tới IP bất kỳ, kể cả ClusterIP của API server | Proxy trả 403 `actor egress policy denied` |
| TLS tới IP bất kỳ | Bị cắt ở bước bắt tay |
| `169.254.169.254` (metadata cloud) | Không kết nối được |

Kernel trong sandbox là gVisor (`dmesg`), process chạy bằng user không phải root.

**Cách kiểm.** [loadtest/sandbox_egress_check.sh](../../loadtest/sandbox_egress_check.sh) apply
[infra/k8s/agents/sandbox-egress-probe.yaml](../../infra/k8s/agents/sandbox-egress-probe.yaml). File này gồm
EgressPolicy chỉ cấp `https://pypi.org` và SandboxTemplate chạy image curl ghim digest. Script tạo sandbox bằng
`kagent sandbox create`, chạy curl bên trong bằng `kagent sandbox exec`, rồi xoá sandbox.

Kế hoạch cho T45+: agent dùng cùng cơ chế. EgressPolicy của agent chỉ cấp origin của agentgateway (MCP, LLM, A2A),
nên agent không gọi thẳng được MCP server hay Internet.

## 2. T51: kagent UI qua NGINX

```bash
bash infra/local/cluster.sh routes   # thêm VirtualServer agents, chứng chỉ agents-tls
UI_PW=<mật khẩu Vault secret/edai/ingress> python loadtest/agents_ui_check.py kagent/spike-assistant \
  "What is 6 + 7? Answer in one short sentence." 13 shot.png
```

`https://agents.edai.localhost` → NGINX (Policy `basic-auth`, `ui-rate-limit` của namespace `ingress`) → Service
`kagent-ui:8080`. Nginx của UI tự chuyển `/api/` và `/a2a/` xuống `kagent-controller:8083`. Chat dùng gRPC-web
streaming (`A2AService/SendStreamingMessage`), nên upstream tắt buffering và đặt read-timeout 300 s.

**Xác thực.** kagent chạy `server.auth.mode: insecure` (mọi request là `admin@kagent.dev`), nên basic auth của NGINX là
lớp chặn duy nhất. Route xoá header `Authorization` trước khi chuyển tiếp. Nếu để header Basic đi tiếp, controller từ
chối gửi tin nhắn (`FailedPrecondition`, UI báo "input was not accepted"). Chat qua port-forward không có header này
nên vẫn chạy.

**Kiểm.** [loadtest/agents_ui_check.py](../../loadtest/agents_ui_check.py) dùng Playwright điều khiển Edge đã cài trên
máy (headless), đăng nhập basic auth, mở chat mới, gửi câu hỏi và chờ câu trả lời có chuỗi mong đợi. Kết quả: trả lời
"6 + 7 equals 13." sau 7 s ([ảnh](evidence/agents_ui_chat_v1.png)). Rate limit: 300 request trong 1,1 s cho 116 × 200 và 184 × 429.

## 3. T48: WorkerPool và KEDA

```bash
bash infra/local/cluster.sh agents                      # KEDA 2.21.2 + hai WorkerPool + ScaledObject
bash infra/local/cluster.sh scale-check wp-specialists  # 2 -> 4 -> 2 worker, khoảng 90 giây
```

| WorkerPool | Agent chạy trên đó | Worker |
|---|---|---|
| `wp-specialists` | Agent 1, Agent 2 | 2 đến 6 |
| `wp-coordinator` | Coordinator | 2 đến 6 |

**Sức chứa.** Actor của kagent cần 1 CPU / 1 GiB. Worker đặt limits 2 CPU / 2304 MiB (Substrate giữ lại 64 MiB) nên nhận
2 actor. Worker rảnh chỉ dùng khoảng 30 MiB.

**Tín hiệu scale.** `ate-api-server` xuất `ate_workerpool_workers{ate_worker_state}`; PodMonitor `ate-api-server` đưa vào
Prometheus. KEDA lấy số worker đang có actor (`partial` + `at_capacity`) với ngưỡng 0,5, nên số worker mong muốn gấp đôi
số worker bận: mỗi worker bận luôn có một worker rảnh đã khởi động sẵn. Thêm worker rảnh không làm đổi số worker bận nên
không dao động. Mất metric thì ScaledObject báo lỗi và HPA giữ nguyên số worker (`ignoreNullValues: "false"`).

**Scale xuống.** Chờ ổn định 60 giây. Worker có `terminationGracePeriodSeconds: 3600` để actor đang chạy kịp xong việc.

Kết quả 2026-12-21 (4 actor): lên 4 worker sau 8–15 giây, về 2 worker sau khoảng 75 giây kể từ khi bỏ tải, ở cả hai pool.
