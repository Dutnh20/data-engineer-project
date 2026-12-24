# Bảo mật EDAI-2

Tài liệu này gom các biện pháp bảo mật đang có trong EDAI-2 và trỏ tới chỗ kiểm chứng. Cấu hình chi tiết nằm ở tài liệu của
từng phần. Không có giá trị secret nào trong tài liệu và trong repo: chỉ có đường dẫn Vault.

## 1. Secret

| Biện pháp | Cách làm | Kiểm chứng |
|---|---|---|
| Một nơi giữ secret (R54) | Vault, KV v2 tại `secret/edai/*`. Local: Vault trong cluster, khóa unseal ở `~/.edai` ngoài repo. AWS: Vault trên VM ops, tự unseal bằng KMS | [infrastructure.md](infrastructure.md) mục 5, 7; [aws_ops_vm_v1.txt](evidence/aws_ops_vm_v1.txt) |
| Pod nhận secret | External Secrets Operator đăng nhập Vault bằng Kubernetes auth (role `external-secrets`, chỉ đọc), tạo Secret Kubernetes cho từng namespace | [infrastructure.md](infrastructure.md) mục 5 |
| Secret sinh trong cluster | Mật khẩu Grafana, basic auth, khóa API của LLM gateway, MCP gateway và Web API được tạo ngẫu nhiên một lần rồi ghi thẳng vào Vault, không in ra | [infra/local/cluster.sh](../../infra/local/cluster.sh) |
| Jenkins | AppRole chỉ đọc `secret/edai/jenkins/*`, token sống 20 phút. Pipeline đọc bằng `withVault`, mọi giá trị bị che thành `****` trong log | [cicd.md](cicd.md) mục 2 |
| Không lọt vào log | Sau mỗi đợt build, quét log của mọi build tìm từng giá trị secret: 0 lần xuất hiện | [jenkins_stream_features_v1.txt](evidence/jenkins_stream_features_v1.txt), [ragas_gate_v1.txt](evidence/ragas_gate_v1.txt) |
| Prompt của agent | Lấy từ Langfuse (nhãn `production`) lúc deploy, ghi version và SHA256 vào annotation của ConfigMap prompt để truy được bản đang chạy | [cicd.md](cicd.md) mục 5 |

## 2. Xác thực và phân quyền ở gateway

Mọi đường vào đều qua một gateway có kiểm khóa. Mỗi client hoặc agent có khóa riêng, nên metric và log biết ai gọi.

| Đường vào | Xác thực | Phân quyền và giới hạn | Kiểm chứng |
|---|---|---|---|
| NGINX: Grafana, Kibana, Jaeger, kagent UI, agentregistry (R37–R42) | HTTPS (cert-manager), basic auth với htpasswd từ Vault | Rate limit 20 request/s, burst 400 theo IP; 300 request vào UI: 116 × 200, 184 × 429 | [infrastructure.md](infrastructure.md) mục 6, [agents_ui_v1.txt](evidence/agents_ui_v1.txt) |
| NGINX: Web API (R43) | HTTPS, header `X-API-Key` | Chỉ mở `/v1/`; `/mcp`, `/metrics`, `/docs` không ra ngoài | [ingress_https_v1.txt](evidence/ingress_https_v1.txt), [public_domain_v1.txt](evidence/public_domain_v1.txt) |
| LLM gateway (R05) | Khóa API theo client; thiếu hoặc sai khóa: 401 | 600 request và 300 000 token mỗi phút mỗi client; prompt có email hoặc số điện thoại: 451, chặn trước khi tới model | [llm_platform.md](llm_platform.md) mục 2 |
| MCP gateway (R23) | Khóa theo agent, chế độ `Strict`; gateway ghi đè header caller bằng tên trong khóa, client không tự khai được | Tool theo agent bằng biểu thức CEL (`data-agent` chỉ `feature_*`, `rag_*`; Job `rag-eval` chỉ `rag_search_chunks`); 600 request mỗi phút mỗi agent | [mcp_services.md](mcp_services.md) mục 8, [mcp_gateway_v1.txt](evidence/mcp_gateway_v1.txt) |
| A2A gateway (R24) | Khóa theo agent | Chỉ khóa của coordinator gọi được hai agent chuyên môn (200); hai agent chuyên môn gọi nhau: 403 | [agent_platform.md](agent_platform.md) mục 5 |

## 3. Chặn đường tắt trong cluster

| Thành phần | NetworkPolicy | Kiểm chứng |
|---|---|---|
| MCP server | Chỉ nhận vào cổng 8080 từ `agentgateway-system`, `ingress` và `monitoring`: agent không gọi thẳng được | [mcp_services.md](mcp_services.md) mục 6, [mcp_gateway_v1.txt](evidence/mcp_gateway_v1.txt) |
| kagent controller (endpoint A2A) | Pod ở `mcp`, `kagent` không gọi thẳng được cổng 8083 | [a2a_gateway_v1.txt](evidence/a2a_gateway_v1.txt) |
| Elasticsearch, Jaeger | Chỉ namespace cần dùng mới tới được; user Elasticsearch theo vai trò (Fluent Bit chỉ ghi `logs-k8s-*`, Kibana chỉ đọc) | [observability.md](observability.md) mục 3, 4 |
| Job `rag-eval` | Egress chỉ tới dải địa chỉ nội bộ: câu hỏi và tài liệu không ra khỏi máy; telemetry của Ragas tắt | [novel-ideas.md](novel-ideas.md) mục 2 |

## 4. Sandbox của agent (R20)

Agent chạy trong sandbox gVisor của Agent Substrate. Egress mặc định bị chặn; `EgressPolicy` chỉ cấp từng origin. Kiểm 8/8:
origin đã cấp trả 200; tên ngoài danh sách không phân giải được; IP bất kỳ (kể cả API server) bị proxy trả 403; địa chỉ
metadata cloud không kết nối được; process không chạy bằng root. Chi tiết và giới hạn đã biết: [agent_platform.md](agent_platform.md)
mục 1 và mục 5 ("Giới hạn của NetworkPolicy"); bằng chứng [sandbox_egress_v1.txt](evidence/sandbox_egress_v1.txt).

## 5. Quyền tối thiểu

- **Deploy:** Jenkins deploy bằng ServiceAccount [jenkins-deployer](../../infra/k8s/ci/jenkins-deployer.yaml), chỉ có quyền ở các
  namespace có RoleBinding (ví dụ ở `ci` chỉ tạo, xem, xóa Job và đọc log pod).
- **MinIO:** mỗi service một user với policy riêng. Khóa `mlflow` chỉ thấy bucket `mlflow`; `gold`, `feast-offline` trả
  `AccessDenied` ([ml_platform.md](ml_platform.md) mục 1). Job `rag-eval` chỉ có `s3:GetObject` trên `rag-raw`.
- **Container:** chart MCP server chạy non-root (`runAsUser: 10001`), bỏ mọi capability; Job `rag-eval` và predictor KServe cũng chạy non-root.
- **agentregistry:** RBAC của chart tắt, nút Deploy trong UI không tạo được gì trong cluster; CI đăng bằng `arctl`
  ([agent_platform.md](agent_platform.md) mục 7).

## 6. Rủi ro đã biết

- Jenkins dùng Docker socket của máy: ai sửa được Jenkinsfile thì có quyền ngang root trên máy. UI Jenkins chỉ mở ở `127.0.0.1`.
- Chứng chỉ local do CA tự ký `edai-local-ca` cấp; trình duyệt và test phải tin CA này. Domain công khai dùng
  chứng chỉ Let's Encrypt (`cluster.sh domain`), không cần cài CA.
- Vault local dùng một khóa unseal (key share 1) và phải unseal tay sau mỗi lần khởi động lại; bản AWS dùng KMS.
- Không có service mesh (mTLS giữa pod). Thay vào đó là NetworkPolicy cộng xác thực ở gateway, như quyết định trong
  [docs/plan/08](../plan/08-gateway-and-security-plan.md).
