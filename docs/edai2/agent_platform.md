# Nền tảng agent EDAI-2 (T44–T51)

## Tóm tắt kết quả

| Task | Trạng thái | Bằng chứng |
|---|---|---|
| T44: kagent 1.x + Agent Substrate, sandbox gVisor có egress mặc định bị chặn (R20) | Xong ngày 2026-12-21 (k3d local) | Mục 1, [evidence/sandbox_egress_v1.txt](evidence/sandbox_egress_v1.txt) |
| T51: kagent UI qua NGINX, basic auth + rate limit (R40, R42) | Xong ngày 2026-12-21 (k3d local) | Mục 2, [evidence/agents_ui_v1.txt](evidence/agents_ui_v1.txt) |
| T48: KEDA scale WorkerPool 2..6 (R19, R25) | Xong ngày 2026-12-21 (k3d local) | Mục 3, [evidence/keda_scale_v1.txt](evidence/keda_scale_v1.txt) |
| T45: Agent 1 `data-agent` (R19) | Chạy ngày 2026-12-21, golden 5/5; trace trong Jaeger ([observability.md](observability.md) mục 5) | Mục 4, [evidence/agents_golden_v1.txt](evidence/agents_golden_v1.txt) |
| T46: Agent 2 `ml-rag-agent` (R22) | Xong ngày 2026-12-21 (k3d local), golden 4/4 | Mục 4, cùng file |
| T47: coordinator + A2A gateway (R24, R25) | Chạy ngày 2026-12-21, golden 3/3; hai chặng A2A trong một trace ([observability.md](observability.md) mục 5) | Mục 5, [evidence/a2a_gateway_v1.txt](evidence/a2a_gateway_v1.txt) |
| T49: warm-up và agent fleet (R27) | Xong ngày 2026-12-21 (k3d local) | Mục 6, [evidence/fleet_v1.txt](evidence/fleet_v1.txt) |
| T50: agentregistry (R08, R21, R26, R41) | Xong ngày 2026-12-21 (k3d local) | Mục 7, [evidence/agentregistry_v1.txt](evidence/agentregistry_v1.txt) |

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

**Scale xuống.** Chờ ổn định 60 giây. Pod có `terminationGracePeriodSeconds: 3600`, nhưng worker của Substrate 1.0.0 vẫn thoát
sau chưa đầy 1 giây và bỏ dở câu hỏi đang trả lời; người gọi nhận lỗi JSON-RPC `-32603`. `WorkerPool` không có tuỳ chọn nào để
chờ. Lỗi này gặp thật trong thử nghiệm A/B (T62), khi câu hỏi mới đến đúng lúc pool rảnh đang thu nhỏ. Cách xử lý:
- `a2a-delegate` hỏi lại một lần, vì các agent chỉ đọc dữ liệu. Xoá worker giữa chừng: người gọi vẫn có câu trả lời đúng sau
  9,6 giây.
- Câu hỏi gửi thẳng tới một agent (kagent UI, CLI) không được hỏi lại tự động; người dùng phải gửi lại.

Kết quả 2026-12-21 (4 actor): lên 4 worker sau 8–15 giây, về 2 worker sau khoảng 75 giây kể từ khi bỏ tải, ở cả hai pool.

## 4. T45, T46: Agent 1 và Agent 2

```bash
bash infra/local/cluster.sh agents               # WorkerPool, KEDA, ba agent, A2A gateway
bash infra/local/cluster.sh golden data-agent    # mỗi câu trong loadtest/golden/<agent>.tsv là một phiên mới
bash infra/local/cluster.sh golden ml-rag-agent
```

| Agent | Tool | Khoá ở MCP gateway |
|---|---|---|
| `data-agent` ([manifest](../../infra/k8s/agents/data-agent.yaml)) | `feature_get_user_features`, `feature_get_chunk`, `rag_search_chunks` | `data-agent` |
| `ml-rag-agent` ([manifest](../../infra/k8s/agents/ml-rag-agent.yaml)) | `feature_get_user_features`, `ml_predict_purchase`, `rag_search_chunks` | `ml-rag-agent` |

Mỗi agent có một `RemoteMCPServer` riêng trỏ vào cùng MCP gateway. Khoá lấy từ Vault qua ExternalSecret; egress gateway của
Substrate gắn khoá vào request, nên actor và model không thấy khoá. Hai agent dùng chung Harness `specialists`.

**Golden test.** Agent phải gọi đúng tập tool ghi trong file và câu trả lời phải khớp mọi regex. Đáp án lấy từ dữ liệu gốc
(Feast, ml-mcp), không lấy từ câu trả lời của agent. Kết quả: Agent 1 5/5, Agent 2 4/4, gồm một câu dùng cả ba tool và câu
hỏi về khách hàng không tồn tại. Ảnh chat: [Agent 1](evidence/agent1_ui_chat_v1.png), [Agent 2](evidence/agent2_ui_chat_v1.png).

**Model bịa kết quả tool.** Với prompt đầu tiên, model bỏ qua `rag_search_chunks` ở 3/6 lượt và tự viết "30 ngày, chunk_id
12345" (đúng là 7 ngày). Thêm quy tắc "Luôn gọi tool trước rồi mới trả lời" thì 12/12 lượt gọi tool. Golden test phải chạy
lại mỗi khi đổi prompt hoặc model.

**Model.** Tới khi có vLLM (T34), agent dùng `qwen3:4b-instruct` trên Ollama của máy host. Đây là Qwen3-4B-Instruct-2507,
cùng model vLLM sẽ chạy. Bản `qwen3:4b` sinh khoảng 500 token suy nghĩ mỗi bước và mất 9–80 giây một câu; bản instruct mất
3–9 giây.

**Hạn chế đã biết.** Ở câu hỏi gộp, Agent 1 đôi khi gắn `chunk_id` của tài liệu vào cả con số lấy từ feature store. Số liệu vẫn
đúng, trích dẫn thì thừa.

## 5. T47: coordinator và A2A gateway

```bash
bash infra/local/cluster.sh golden coordinator
bash infra/local/cluster.sh a2a-check   # 9 kiểm tra quyền gọi agent, khoảng 5 giây, không cần LLM
```

```mermaid
flowchart LR
    C[coordinator] -->|"a2a_delegate, khoá coordinator"| G[agentgateway-mcp]
    G -->|"/mcp"| D[a2a-delegate]
    D -->|"A2A SendMessage, khoá coordinator"| G
    G -->|"/a2a/data-agent, /a2a/ml-rag-agent"| K[kagent-controller]
    K --> A1[data-agent]
    K --> A2[ml-rag-agent]
```

kagent 1.x không có loại tool gọi agent A2A ở xa, nên coordinator gọi MCP tool `a2a_delegate(agent, task)` của service
[a2a-delegate](../../services/a2a-delegate/app/main.py). Service gửi A2A 1.0 `SendMessage` tới
[A2A gateway](../../infra/k8s/agents/a2a-gateway.yaml). Lỗi của agent con trả về dạng `upstream_timeout` hoặc
`upstream_5xx`, để coordinator nói rõ phần nào chưa có câu trả lời. Lỗi khác hết hạn thì hỏi lại một lần (mục 3). Test: 34 ca,
coverage 100%.

| Đường gọi | Kết quả |
|---|---|
| Không khoá, sai khoá tới `/a2a/*` | 401 |
| Khoá của `data-agent` hoặc `ml-rag-agent` | 403: hai agent không gọi được nhau |
| Khoá của `coordinator` | 200 với hai agent chuyên môn; 404 với agent khác |
| Pod ở namespace `mcp` hoặc `kagent` gọi thẳng `kagent-controller:8083` | Bị NetworkPolicy chặn |

Coordinator chạy trên WorkerPool riêng `wp-coordinator`. Nó chờ agent con trong lúc agent con cần worker; nếu dùng chung pool,
các coordinator có thể chiếm hết worker rồi chờ nhau mãi.

Kết quả: 3/3 golden, gồm câu hỏi hai phần giao cho cả hai agent song song (khoảng 10 giây,
[ảnh](evidence/coordinator_ui_chat_v1.png)). Metric `agentgateway_requests_total` ghi các lời gọi này ở route
`a2a-data-agent` và `a2a-ml-rag-agent`.

**Thời hạn của một lần giao việc (sửa ở T55).** MCP gateway mặc định chỉ chờ mỗi target 10 giây. Một lần giao việc phải chờ agent
con trả lời xong, nên lần nào quá 10 giây thì gateway trả 500 `upstream call timeout`. Coordinator nhận lỗi đó và trả lời "chưa
có thông tin", dù agent con đã trả lời đúng sau khoảng 11 giây. Policy `a2a-delegate-timeout` trong
[gateway.yaml](../../infra/k8s/mcp/gateway.yaml) cho riêng target `a2a` 160 giây, khớp với `timeout` của RemoteMCPServer
(160 s) và `EDAI_A2A_TIMEOUT_S` (150 s). Các tool dữ liệu vẫn giữ 10 giây.

**Giới hạn của NetworkPolicy.** Policy phải mở cho `atenet-egress`, vì runtime trong actor lưu task về controller qua đó; chặn
thì agent không khởi động được. EgressPolicy chỉ lọc theo origin, không theo đường dẫn. Agent không có tool gửi HTTP tuỳ ý nên
model không dùng được đường này, nhưng mã độc chạy trong actor thì có thể gọi thẳng endpoint A2A của controller.

## 6. T49: warm-up và agent fleet

```bash
bash infra/local/cluster.sh fleet-check   # 20 phiên chat với Agent 1, khoảng 45 giây; cần model của agent
```

Mỗi phiên chat là một actor riêng. Substrate tạm dừng actor sau mỗi lượt trả lời và trả lại chỗ trên worker; lượt sau, actor được
khôi phục trên worker bất kỳ còn chỗ. Vì vậy số phiên không bị giới hạn bởi số worker, và phiên đang nghỉ không tốn RAM hay CPU.

| Kiểu khởi động | Substrate làm gì | Thời gian trung bình |
|---|---|---|
| Lạnh (`boot`) | Chạy container của agent từ image rồi chụp snapshot, một lần cho mỗi phiên bản agent | 2,80 s (12 lần) |
| Ấm (`latest`) | Khôi phục snapshot trên worker đang chạy sẵn | 0,35 s (105 lần), p95 0,88 s |

Ấm nhanh hơn khoảng 8 lần. Số đo là histogram `ate_actor_lifecycle_operation_duration_seconds` của Substrate, chỉ tính các lần
thành công. Nếu pool chưa có worker nào thì khởi động lạnh còn cộng thêm 8–15 s để có pod worker (mục 3); KEDA giữ tối thiểu 2
worker nên phiên mới không phải chờ bước đó.

**Fleet.** 20 phiên trả lời xong trong 18 s, tối đa 6 worker, 4 lượt cùng lúc. Lượt hỏi thứ hai trong phiên cũ vẫn chạy được
sau khi actor bị tạm dừng. [Trang Substrate trong UI](evidence/fleet_substrate_ui_v1.png) lúc đó có 107 actor trên 9 worker,
1 worker bận.

## 7. T50: agentregistry

```bash
bash infra/local/cluster.sh registry   # database, chart 0.5.0, rồi arctl apply infra/agentregistry/*.yaml
bash infra/local/cluster.sh routes     # https://registry.edai.localhost
```

agentregistry 0.5.0 giữ catalog của 4 MCP server và 3 agent ([infra/agentregistry/](../../infra/agentregistry/)); mỗi agent tham
chiếu các MCP server nó dùng. Ảnh UI: [MCP server](evidence/agentregistry_ui_v1.png), [agent](evidence/agentregistry_ui_agents_v1.png).

- **Chỉ là catalog.** Bản 0.5.0 chưa hỗ trợ deploy lên kagent 1.x, nên agent được deploy bằng manifest trong
  `infra/k8s/agents/`. RBAC của chart tắt: nút Deploy trong UI không tạo được gì trong cluster.
- **Dữ liệu.** Database `agentregistry` trên Postgres; chuỗi kết nối lấy từ Vault `secret/edai/agentregistry-db`.
- **Quyền truy cập.** Bản OSS cho mọi người đọc và ghi. NGINX basic auth là lớp xác thực duy nhất (401 khi không có hoặc sai mật
  khẩu), NetworkPolicy chặn pod khác gọi thẳng. CI đăng bằng `arctl` qua `kubectl port-forward`.
- **URL của MCP server** trong catalog là MCP gateway, vì agent chỉ tới được các server qua gateway.
