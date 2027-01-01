# CI/CD bằng Jenkins (EDAI-2, R33–R36)

Mỗi pipeline của rubric là một Jenkinsfile trong [jenkins/](../../jenkins/). Jenkins, danh sách plugin và job đều cấu hình bằng code,
dùng chung một bộ file cho máy dev và VM: [infra/ansible/roles/jenkins/files/](../../infra/ansible/roles/jenkins/files/).

## 1. Chạy trên máy dev

```bash
bash infra/local/cluster.sh jenkins     # khoảng 1 phút; chạy lại được, mỗi lần cấp lại khoá đọc Vault
```

UI ở `http://localhost:8088`, user `admin`, mật khẩu trong Vault `secret/edai/jenkins/admin`. Dừng bằng
`docker compose -p edai-ci stop`.

```mermaid
flowchart LR
  git[(Lịch sử commit<br/>.git, chỉ đọc)] -->|"1. quét mỗi 2 phút"| jenkins[Jenkins]
  vault[Vault] -->|"2. secret, che trong log"| jenkins
  jenkins -->|"3. image, tag = commit"| registry[Registry<br/>localhost:5000]
  jenkins -->|"4. deploy bằng ServiceAccount<br/>jenkins-deployer"| k8s[Cluster k3d]
  registry -->|"5. node kéo image"| k8s
```

| Phần | Máy dev | VM (T05) |
|---|---|---|
| Nguồn code | Thư mục `.git` của máy, gắn chỉ đọc, nhánh đang làm việc | GitHub, nhánh `main` |
| Vault | Trong cluster, qua NodePort chỉ mở trong mạng Docker | Cùng VM |
| Registry | Container `registry:3` | Chưa cấu hình (ECR) |
| Trạng thái | Đã chạy | Chưa chạy: role mới qua syntax-check, còn thiếu biến Vault, registry và kubeconfig |

## 2. Secret và quyền

- Jenkins đăng nhập Vault bằng AppRole, chỉ đọc được `secret/edai/jenkins/*`. Token sống 20 phút, khoá AppRole 30 ngày.
  Khoá này và mật khẩu admin nằm ở `~/.edai/jenkins.env` (ngoài repo).
- Pipeline đọc secret lúc chạy bằng `withVault`; giá trị hiện trong log là `****`.
- Deploy bằng ServiceAccount [jenkins-deployer](../../infra/k8s/ci/jenkins-deployer.yaml), chỉ có quyền ở namespace có RoleBinding.
- Jenkins dùng Docker socket của máy, tức là ai sửa được Jenkinsfile thì có quyền ngang root trên máy đó. Vì vậy UI chỉ mở ở
  `127.0.0.1` (máy dev) hoặc IP nội bộ (VM), và không build code từ nguồn lạ.

## 3. Các pipeline

| Job | Rubric | Trạng thái |
|---|---|---|
| `base-check` | Nền cho R33–R36 | Chạy xanh: [jenkins_base_v1.txt](evidence/jenkins_base_v1.txt) |
| `unit-tests` | Test của EDAI-1, repo Feast và chart Helm chung | `tests/`, `tests_spark/`, `feature_repo/tests`, `scripts/check_serving.sh`; chỉ báo xanh/đỏ, không deploy ([unit-tests.Jenkinsfile](../../jenkins/unit-tests.Jenkinsfile)). Chạy xanh: [jenkins_review_batch2.txt](evidence/jenkins_review_batch2.txt) |
| `rag-pipeline` | R33, R56 | Chạy xanh, rollback đã thử: [jenkins_rag_pipeline_v1.txt](evidence/jenkins_rag_pipeline_v1.txt); cổng Ragas chặn cấu hình chunk xấu: [ragas_gate_v1.txt](evidence/ragas_gate_v1.txt) |
| `data-agent` | R34 | Chạy xanh, rollback và prompt mới từ Langfuse đã thử: [jenkins_data_agent_v1.txt](evidence/jenkins_data_agent_v1.txt) |
| `ml-rag-agent` | Agent 2 (R22) | Cùng Jenkinsfile với `data-agent`: ml-mcp, prompt Langfuse, golden check. Chạy xanh, rollback đã thử: [jenkins_review_batch2.txt](evidence/jenkins_review_batch2.txt) |
| `coordinator` | R35 | Chạy xanh, prompt mới từ Langfuse đã thử: [jenkins_coordinator_v1.txt](evidence/jenkins_coordinator_v1.txt) |
| `stream-features` | R36 | Chạy xanh, rollback đã thử: [jenkins_stream_features_v1.txt](evidence/jenkins_stream_features_v1.txt) |
| `ml-model` | Tùy chọn (T57) | Chạy xanh, rollback đã thử: [jenkins_ml_model_v1.txt](evidence/jenkins_ml_model_v1.txt) |
| `dp1`, `dp2`, `dp3`, `drift-api` | Sheet final (F29–F31, F34) | [final/cicd.md](../final/cicd.md) |

Chạy lại trên commit nộp (3ecfbf9): `rag-pipeline` xanh toàn bộ kể cả cổng Ragas; golden check của `coordinator` trượt
vì MCP tool timeout do máy dev thiếu RAM, rollback chạy đúng. Chi tiết và số đo: [jenkins_rerun_t65.txt](evidence/jenkins_rerun_t65.txt).

Sau đợt rà soát code (commit 1d943ff; `unit-tests` ở 2e920e9), cả bảy job đều chạy xanh. Hủy build giữa chừng đã thử ở
`rag-pipeline`, `ml-rag-agent` và `stream-features`: rollback chạy trọn, sau khi sửa lỗi Jenkins cắt nó sớm (mục 8). Golden check của
ba agent chạy lúc đã tạm tắt các phần khác để có RAM và có một lời gọi giữ ấm `rag-mcp` mỗi 10 giây:
[jenkins_review_batch2.txt](evidence/jenkins_review_batch2.txt).

Job chỉ chạy khi commit đụng tới đường dẫn của nó (danh sách trong
[jenkins.yaml](../../infra/ansible/roles/jenkins/files/jenkins.yaml)). Bước dùng chung nằm ở
[common.groovy](../../jenkins/common.groovy).

## 4. T53: RAG pipeline (R33)

[rag-pipeline.Jenkinsfile](../../jenkins/rag-pipeline.Jenkinsfile) chạy khi commit đụng tới code RAG, DAG, repo Feast hoặc test của chúng.

| Stage | Làm gì | Trượt thì |
|---|---|---|
| Build image | Build `feature-repo` rồi `rag-tasks` (dựa trên bản `feature-repo` vừa build), tag là commit, đẩy lên registry | Dừng, chưa deploy |
| Test (song song) | Test chunking và governance chạy trong image vừa build. Test DAG chạy trên bản DAG của commit, trong container Airflow | Dừng, chưa deploy |
| Deploy + chạy DAG | Ghi lại image đang chạy, đặt Variable `edai_rag_image` và `edai_feast_image` sang image mới, chạy `edai_rag_pipeline` rồi đợi kết quả. Task `validate` của DAG kiểm golden recall@5 ≥ 0,9 trên index vừa ghi | Rollback |
| Smoke rag-mcp | Gọi thật `rag_search_chunks` trong pod rag-mcp ([rag_smoke.py](../../jenkins/rag_smoke.py)), cần đủ 5 kết quả hợp lệ | Rollback |
| Ragas gate (T63) | Job `rag-eval` ([rag-eval.sh](../../jenkins/rag-eval.sh)): 50 câu golden qua MCP gateway và LLM gateway; faithfulness, context recall không thấp hơn baseline quá 0,05 ([novel-ideas.md](novel-ideas.md) mục 2) | Rollback |

**Rollback.** Jenkins trả Variable về image cũ, hoặc xoá Variable để DAG dùng image mặc định, rồi chạy lại DAG. Lý do phải chạy lại:
`write_online` đã thay chunk trong online store, nên phải ghi lại index của bản cũ.

**Deploy chọn image thế nào.** DAG RAG đọc Variable `edai_rag_image`, DAG `edai_feast_materialize` đọc `edai_feast_image`; chưa có
Variable thì dùng env `EDAI_RAG_IMAGE`, `EDAI_FEAST_IMAGE`. Jenkins luôn đổi cả hai cùng lúc: `feast apply` xoá khỏi registry mọi
object không có trong repo của nó, nên hai DAG chạy hai bản `definitions.py` khác nhau sẽ xoá object của nhau. Form Trigger không
có Param để đổi image, vì chọn image là chọn code sẽ chạy. Airflow chỉ chạy trên Docker của máy dev, nên Jenkins điều khiển
nó bằng `docker exec`. Lên cloud thì thay bằng REST API của Airflow.

Kết quả 2026-12-23:
- Build 1 do Jenkins tự chạy khi thấy commit, cố ý để rag-mcp tắt. Smoke trượt, Jenkins trả image mặc định và chạy lại DAG.
  Log Airflow cho thấy cả 6 task của lần chạy lại dùng `edai/rag-tasks:dev`.
- Build 2 xanh trong 119 s. Câu hỏi về đổi trả nhận top-5 đều là tài liệu đổi trả.
- T63 thêm stage Ragas gate. Build 3 xanh. Build 4 dùng chunk 16 token: `validate` vẫn qua (recall@5 0,96) nhưng cổng Ragas trượt
  (context recall 0,76), Jenkins chạy lại DAG với image cũ. Build 5 (revert) xanh lại
  ([ragas_gate_v1.txt](evidence/ragas_gate_v1.txt)).

## 5. T54: MCP server + data-agent + prompt từ Langfuse (R34)

[agent.Jenkinsfile](../../jenkins/agent.Jenkinsfile) dùng chung cho ba job. Tên job là tên agent: `data-agent` gồm feature-mcp và
rag-mcp, `ml-rag-agent` gồm ml-mcp (feature-mcp và rag-mcp mà agent này cũng gọi do job `data-agent` deploy), `coordinator` (T55)
gồm a2a-delegate.

| Stage | Làm gì | Trượt thì |
|---|---|---|
| Build image | Image nền rồi từng MCP server, tag là commit | Dừng |
| Test (song song) | pytest + coverage ≥ 90 % của từng service, chạy trong image vừa build ([test-service.sh](../../jenkins/test-service.sh)) | Dừng |
| Deploy MCP server | `helm upgrade --install --atomic --wait`: pod mới không Ready thì Helm tự trả bản cũ | Helm tự trả bản cũ |
| Prompt từ Langfuse | Lấy bản có nhãn `production` ([langfuse_prompt.py](../../jenkins/langfuse_prompt.py)), ghi lại version và sha256 | Rollback |
| Deploy agent | Apply manifest agent, nhưng bỏ ConfigMap prompt trong file (nhãn `edai.dev/prompt`). Prompt khác bản đang chạy thì ghi vào ConfigMap rồi đợi kagent dựng xong revision mới. Cuối cùng so sha256 của prompt trong cluster với Langfuse | Rollback |
| Golden check | Hội thoại mẫu của agent ([agent_golden_check.sh](../../loadtest/agent_golden_check.sh)): đúng tool, câu trả lời khớp regex. Xác suất mua phải khớp là số `ml-mcp` đang trả lúc đó, nên đưa model mới lên không làm CI của agent trượt | Rollback |
| Đăng agentregistry | `arctl apply` MCP server và agent | Rollback |

**Rollback.** Jenkins chạy `helm rollback` cho các MCP server đã deploy trong lượt đó và apply lại manifest agent của bản trước
(lấy bằng `kubectl apply view-last-applied` ngay trước khi deploy). Nếu lượt đó đã ghi prompt mới thì trả lại
prompt cũ rồi đợi kagent dựng lại revision của nó.

**Đổi prompt.** Sửa prompt trong Langfuse rồi gắn nhãn `production`, sau đó bấm Build Now. Việc đổi prompt không tạo commit, nên
Jenkins không tự chạy. ConfigMap ghi nguồn gốc của prompt trong annotation: `edai.dev/langfuse-version` và
`edai.dev/prompt-sha256`.

Kết quả 2026-12-23:
- Build 4 do Jenkins tự chạy khi thấy commit. Golden đạt 4/5: tool tìm tài liệu quá thời hạn 2 s vì máy đang thiếu RAM, agent trả
  lời "chưa có dữ liệu". Jenkins rollback cả hai MCP server.
- Build 5 xanh.
- Build 6 dùng prompt v2 cố tình sai: golden 2/5. Jenkins rollback MCP server, trả prompt v1 và kagent quay về revision cũ.
- Build 7 dùng prompt v3 đúng: xanh. sha256 của prompt trong cluster khớp với v3 trong Langfuse.

Kết quả job `coordinator` (T55):
- Build 1 do Jenkins tự chạy khi thấy commit, build 2 chạy tay; cả hai trượt golden và Jenkins rollback a2a-delegate. Build 2 làm
  lộ một lỗi thật: MCP gateway cắt mọi lời gọi tool sau 10 giây, trong khi một lần giao việc mất khoảng 11 giây
  ([agent_platform.md](agent_platform.md) mục 5).
- Sau khi sửa gateway, build 3 xanh với prompt v1. Build 4 dùng prompt v2 từ Langfuse: kagent dựng revision mới và golden đạt 3/3.

Chạy local: `bash infra/local/cluster.sh langfuse` dựng Langfuse từ template của VM, ghi khoá API vào Vault và đưa prompt hiện tại
của ba agent thành version 1. Langfuse tốn khoảng 2 GB RAM. Trong lúc CI chạy có thể dừng worker, ClickHouse và silo, vì lấy và tạo
prompt chỉ cần web, Postgres và Redis.

## 6. T56: job streaming push (R36)

[stream-features.Jenkinsfile](../../jenkins/stream-features.Jenkinsfile) build, test và deploy job Spark
[stream_features_push.py](../../spark_jobs/stream_features_push.py). Job đọc clickstream từ Kafka và đẩy số đếm 1 giờ vào Feast,
cả online lẫn offline (T20). Job chạy thành container `edai-stream-push` trên Docker của máy, cùng mạng với Kafka và feast-server
của Compose ([stream-push.sh](../../jenkins/stream-push.sh)). Job lỗi thì Docker khởi động lại tối đa 5 lần; dừng bằng `docker stop` hay tắt Docker
thì job nằm yên tới khi `docker start edai-stream-push`. Lên cloud thì thành Deployment ở namespace feature-store.

| Stage | Làm gì | Trượt thì |
|---|---|---|
| Build image | Image Spark, tag là commit | Dừng |
| Test | [test_stream_push.py](../../tests_spark/test_stream_push.py) chạy bằng `spark-submit` trong image vừa build: cửa sổ, lọc cửa sổ tương lai, sự kiện thiếu `customer_id`, thứ tự cột của body push | Dừng |
| Deploy | Ghi lại image đang chạy, thay container bằng image mới, đợi job in `query_id`, tức là query đã khởi động. Không đợi batch đầu tiên, vì Kafka không có sự kiện mới thì Spark không chạy batch nào | Rollback |
| Smoke | Gửi 5 sự kiện cho một khách chưa có dữ liệu, trong đó có một sự kiện trùng `event_id`. Online store phải trả đúng số đếm trong 150 s (SLA của T20 là 2 phút) | Rollback |

**Rollback.** Jenkins chạy lại container với image đã ghi lại ở bước Deploy. Checkpoint nằm trên MinIO nên query của image cũ đọc
tiếp từ offset đã ghi.

**Secret.** Container dùng user MinIO `stream-push`, chỉ có quyền trên bucket `silver`, nơi có checkpoint. Secret key nằm ở Vault
`secret/edai/jenkins/stream-push`. Chỉ secret key đi qua `withVault`: nếu access key cũng lấy từ Vault thì Jenkins che mọi chuỗi
`stream-push` trong log, kể cả tên container. Dựng Kafka, feast-server, user MinIO và secret bằng `bash infra/local/cluster.sh stream`.

Kết quả 2026-12-23:
- Build 1 do Jenkins tự chạy khi thấy commit. Deploy trượt vì đợi batch đầu tiên, trong khi Kafka không có sự kiện mới.
- Build 2 xanh: online đúng sau 65 s.
- Build 3 và 5 là Replay, cố ý dùng access key sai ở bước Deploy. Query không khởi động được (403 `InvalidAccessKeyId` khi đọc
  checkpoint), Jenkins chạy lại container cũ. Smoke chạy tay sau đó đúng sau 15 s.
- Build 4 xanh: online đúng sau 10 s.

## 7. T57: model ML (tùy chọn)

[ml-model.Jenkinsfile](../../jenkins/ml-model.Jenkinsfile) train lại model khi commit đụng tới `ml/` hoặc repo Feast, và chỉ deploy
khi cổng promotion chọn version mới. Cần KFP, MLflow và predictor đang chạy; mỗi lần khoảng 8 phút, phần lớn là train.

| Stage | Làm gì | Trượt thì |
|---|---|---|
| Build image | `feature-repo` rồi `ml` dựa trên bản vừa build | Dừng |
| Test | `ml/tests` trong image vừa build | Dừng |
| Train (KFP) | Ghi lại version đang phục vụ, chạy pipeline KFP bằng image của commit, rồi tải model mang alias `production` ([ml-fetch.sh](../../jenkins/ml-fetch.sh)) | Trả alias |
| Build predictor | Chỉ khi `production` đã đổi: đóng model vào image `purchase-model:<commit>-v<version>`, chạy test predictor trong đó | Trả alias |
| A/B test | Version mới chạy cạnh version cũ, nhận 20% request ([mesh_ab.md](../final/mesh_ab.md)) | Bỏ version mới, trả alias |
| Deploy | Đổi image của InferenceService, đợi rollout xong đúng image đó | Rollback |
| Smoke | Gửi input mẫu của model tới predictor ([ml_smoke.py](../../jenkins/ml_smoke.py)): xác suất trong [0, 1] và đúng version vừa promote | Rollback |

**Rollback.** Jenkins trả InferenceService về image cũ và alias `production` về version đang phục vụ trước đó, cả khi build bị hủy
hoặc quá giờ. Giới hạn: hủy lúc đang train không dừng workflow KFP. Workflow đó vẫn có thể promote một version; build kế tiếp
thấy alias khác version đang phục vụ thì sẽ deploy. Muốn dừng hẳn thì Terminate run trong UI của KFP.

## 8. Lỗi đã gặp

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| Checkout báo `detected dubious ownership in repository at '/repo.git'` | `.git` gắn vào thuộc uid khác. Git không chuyển cấu hình `GIT_CONFIG_*` cho tiến trình con | Khai báo `safe.directory` trong `/etc/gitconfig` |
| Bước kiểm quyền không bao giờ trượt | Trong bash, `! lệnh && echo` không làm script dừng khi sai | Hàm `expect` so kết quả và `exit 1`; đã thử với kỳ vọng sai |
| Job mới không có sau khi bật Jenkins (API 404), log không báo lỗi | Job DSL ghi job lúc khởi động, rồi Jenkins nạp danh sách job từ đĩa mà không có nó | `cluster.sh jenkins` khởi động lại Jenkins một lần sau khi bật |
| Build đầu của `rag-tasks` mất 6 phút | Checkout của Jenkins là LF, image `:dev` build từ thư mục Windows (CRLF), nên cache trượt và lớp torch phải cài lại | Chỉ build đầu chậm; các build sau dùng cache (5 s) |
| Container khác không gọi được Langfuse (connection refused), nhưng `localhost:3000` vẫn trả lời | Next.js bind vào `$HOSTNAME`. Docker đặt biến này là ID container, ứng với IP của mạng đầu tiên, nên nối thêm mạng `k3d-edai` cũng không vào được | `HOSTNAME: 0.0.0.0` trong template Compose |
| Pipeline coi prompt là đã đổi, rồi đợi một revision không bao giờ đổi | File prompt cũ do `ci.tools` ghi (root, umask 077); user jenkins không đọc được nên `cmp -s` trượt mà không báo | `chmod 644` sau khi ghi; `cmp` trả 2 thì dừng pipeline |
| `withVault` báo ConnectException sau khi node k3d khởi động lại | Vault bị seal nên pod không Ready, NodePort không có endpoint | Unseal (đoạn unseal của `cluster.sh base`) |
| `helm upgrade` báo đang có thao tác khác | Lần upgrade trước bị cắt giữa chừng, release kẹt ở `pending-upgrade` | `helm rollback <release> <revision tốt cuối>` |
| Coordinator trả lời "chưa có thông tin" dù agent con trả lời đúng | MCP gateway chỉ chờ mỗi target 10 giây; giao việc mất khoảng 11 giây nên gateway trả 500 | Policy `a2a-delegate-timeout`: 160 s cho riêng target `a2a`. Gắn vào Service a2a-delegate thì không có tác dụng |
| Deploy job streaming đợi 5 phút rồi trượt, dù container vẫn chạy | Deploy đợi dòng `batch_id`, mà Kafka không có sự kiện mới thì Spark không chạy batch nào | Job in `query_id` sau khi query khởi động; deploy đợi dòng đó, còn smoke kiểm dữ liệu |
| Log hiện `edai-****` thay cho tên container | Access key `stream-push` lấy từ Vault, nên Jenkins che mọi chỗ có chuỗi đó | Chỉ secret key đi qua `withVault` |
| Deploy trượt nhưng log không có lỗi | Container đã bị khởi động lại, 30 dòng log cuối chỉ là lúc khởi động lần sau | In thêm dòng lỗi của mọi lần chạy |
| Mọi thay đổi cấu hình chunk đều trượt ở unit test, không tới được cổng chất lượng | Test BVA của cửa sổ chunk gọi `windows()` với cấu hình mặc định | Test truyền rõ 256/32: test kiểm thuật toán, cổng Ragas kiểm cấu hình |
| Chạy lại cùng commit nhưng predictor vẫn là model cũ (`ml-model`) | Tag image chỉ có commit nên trùng tag, KServe không thấy gì đổi | Tag có cả version model; smoke so version với alias vừa promote |
| Hủy build giữa chừng thì không rollback | `post { failure }` không chạy khi build là `ABORTED` | Mọi job có rollback dùng `post { unsuccessful }` |
| Hủy build thì rollback chạy được nửa chừng rồi bị cắt (`Forcibly terminating running steps`) | Sau khi bấm Stop, Jenkins tự dừng cưỡng bức sau 15 giây, còn rollback chạy lại DAG mất vài phút | `termGracePeriod=30m` trong [Dockerfile](../../infra/ansible/roles/jenkins/files/Dockerfile) của Jenkins |
| Build quá giờ thì rollback bị cắt sau 60 giây | `timeout` ở `options` cấp pipeline bao cả khối `post`; 60 giây này không chỉnh được | Đặt `timeout` ở stage `CI` bọc các stage; khối `post` có `timeout` riêng 30 phút |
| Job `ml-model` trượt ở Deploy: `no endpoints available for service "kserve-webhook-server-service"` | Chart KServe giới hạn controller ở 0,1 CPU. Máy bận thì nó trượt liveness probe và khởi động lại (31 lần), webhook mất theo | Nâng giới hạn lên 1 CPU ([kserve.yaml](../../infra/helm/values/kserve.yaml)) |
