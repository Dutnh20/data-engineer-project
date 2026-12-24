// CI/CD của MCP server + agent, một file cho ba job (jenkins.yaml): data-agent (T54, R34), ml-rag-agent (Agent 2, R22) và
// coordinator (T55, R35). Tên job là tên agent. Build + test các MCP server agent dùng -> helm upgrade --atomic -> prompt production của Langfuse vào
// ConfigMap của agent -> manifest agent -> golden check -> đăng agentregistry.
// Golden trượt thì trả tất cả về bản trước: helm rollback cho MCP server, manifest và prompt cũ cho agent.
// Prompt đổi trong Langfuse không tạo commit, nên muốn deploy prompt mới thì bấm Build Now (chạy lại từ commit hiện tại).
def rendered
def deployed = []
def manifestApplied = false
def promptApplied = false
// Không có def: hàm bên dưới chỉ thấy biến của binding.
AGENT = env.JOB_NAME
// ml-rag-agent dùng cả feature-mcp và rag-mcp, nhưng hai service đó do job data-agent deploy.
SERVICES = ['data-agent': ['feature-mcp', 'rag-mcp'], 'ml-rag-agent': ['ml-mcp'], 'coordinator': ['a2a-delegate']][AGENT]
ci = null
images = [:]

/** pytest + coverage >= 90% của một MCP server (jenkins/test-service.sh), chạy trong chính image vừa build. */
def test(String svc) {
    sh """docker run --rm --volumes-from "\$HOSTNAME" -w "\$WORKSPACE/services/${svc}" -e PYTHONPATH="\$WORKSPACE/services/${svc}:/app:/repo" \
            -e COVERAGE_FILE=/tmp/.coverage -e PYTHONDONTWRITEBYTECODE=1 --entrypoint sh '${images[svc]}' ../../jenkins/test-service.sh"""
}

/** Ghi một file prompt vào ConfigMap của agent kèm nguồn gốc (annotation), rồi đợi kagent dựng lại snapshot của agent. */
def applyPrompt(String file, String source) {
    ci.tools """
        before=\$(kubectl -n kagent get agents.api.kagent.dev ${AGENT} -o jsonpath='{.status.desiredRevision}')
        kubectl -n kagent create configmap prompt-${AGENT} --from-file=prompt=${file} --dry-run=client -o yaml |
          kubectl annotate --local -f - ${source} -o yaml | kubectl apply -f -
        for _ in \$(seq 90); do
          desired=\$(kubectl -n kagent get agents.api.kagent.dev ${AGENT} -o jsonpath='{.status.desiredRevision}')
          latest=\$(kubectl -n kagent get agents.api.kagent.dev ${AGENT} -o jsonpath='{.status.latestSuccessfulRevision}')
          if [[ \$desired != "\$before" && \$desired == "\$latest" ]]; then echo "agent ${AGENT}: revision \${desired:0:12} sẵn sàng"; exit 0; fi
          sleep 5
        done
        echo "agent ${AGENT} chưa dựng xong snapshot cho prompt mới"; exit 1
    """
}

pipeline {
    agent any
    options { timestamps() }
    stages { stage('CI') {
    options { timeout(time: 60, unit: 'MINUTES') } // không đặt ở cấp pipeline: khi quá giờ, Jenkins cắt cả khối post sau 60 giây
    stages {
        stage('Nạp bước dùng chung') { steps { script { ci = load 'jenkins/common.groovy' } } }
        stage('Build image') {
            steps {
                script {
                    if (!SERVICES) { error "Job ${AGENT} không có trong SERVICES của jenkins/agent.Jenkinsfile" }
                    // Image nền của MCP server (FROM ${ARG}); ARG thừa chỉ bị Docker cảnh báo.
                    def bases = [:]
                    if (!SERVICES.contains('a2a-delegate')) { // mọi service khác dựa trên image repo Feast
                        bases.FEATURE_REPO_IMAGE = ci.buildPush('feature-repo', 'feature_repo/Dockerfile', 'feature_repo')
                    }
                    if (SERVICES.contains('rag-mcp')) {
                        bases.RAG_TASKS_IMAGE = ci.buildPush('rag-tasks', 'pipelines/rag/Dockerfile', 'pipelines', [FEATURE_REPO_IMAGE: bases.FEATURE_REPO_IMAGE])
                    }
                    for (svc in SERVICES) { images[svc] = ci.buildPush(svc, "services/${svc}/Dockerfile", 'services', bases) }
                }
            }
        }
        stage('Test') {
            steps { script { parallel SERVICES.collectEntries { svc -> [(svc): { test(svc) }] } } }
        }
        stage('Deploy MCP server') {
            steps {
                script {
                    // --atomic: pod mới không Ready thì Helm tự trả bản cũ. --reset-then-reuse-values giữ tham số lúc cài (replicas).
                    images.each { svc, ref ->
                        ci.tools """helm upgrade --install ${svc} helm/mcp-server -n mcp --reset-then-reuse-values \
                            -f helm/mcp-server/values/${svc}.yaml --set image.repository=${ref.substring(0, ref.lastIndexOf(':'))} \
                            --set image.tag=${ci.tag()} --atomic --wait --timeout 5m"""
                        deployed << svc
                    }
                }
            }
        }
        stage('Prompt từ Langfuse') {
            steps {
                script {
                    withVault(vaultSecrets: [[path: 'secret/edai/jenkins/langfuse', secretValues: [
                            [envVar: 'LANGFUSE_HOST', vaultKey: 'host'], [envVar: 'LANGFUSE_PUBLIC_KEY', vaultKey: 'public_key'],
                            [envVar: 'LANGFUSE_SECRET_KEY', vaultKey: 'secret_key']]]]) {
                        sh """mkdir -p .ci && docker run --rm --network "\$EDAI_NETWORK" --volumes-from "\$HOSTNAME" -w "\$WORKSPACE" \
                                -e LANGFUSE_HOST -e LANGFUSE_PUBLIC_KEY -e LANGFUSE_SECRET_KEY python:3.12-slim \
                                python jenkins/langfuse_prompt.py get ${AGENT} .ci/prompt.txt > .ci/prompt.json && cat .ci/prompt.json"""
                    }
                    rendered = sh(returnStdout: true, script: '''sed -E 's/.*"version": ([0-9]+), "sha256": "([0-9a-f]+)".*/edai.dev\\/langfuse-version=\\1 edai.dev\\/prompt-sha256=\\2/' .ci/prompt.json''').trim()
                    // ci.tools chạy root với umask 077: chmod để bước cmp (user jenkins) đọc được.
                    ci.tools "kubectl -n kagent get configmap prompt-${AGENT} -o jsonpath='{.data.prompt}' > .ci/prompt-previous.txt && chmod 644 .ci/prompt-previous.txt"
                }
            }
        }
        stage('Deploy agent') {
            steps {
                script {
                    // Bản đang chạy của các object trong manifest, để rollback. Object mới của commit này chưa có bản cũ nên bỏ qua;
                    // bỏ cả ConfigMap prompt, vì applyPrompt đợi revision đổi: prompt đã về bản cũ trước đó thì nó đợi mãi.
                    ci.tools """kubectl get -f infra/k8s/agents/${AGENT}.yaml --ignore-not-found -o name | sed '/^configmap\\//d' |
                        xargs -r kubectl -n kagent apply view-last-applied -o json > .ci/agent-previous.json"""
                    manifestApplied = true
                    // ConfigMap prompt trong file là bản ban đầu (nhãn edai.dev/prompt): bỏ qua, prompt đi từ Langfuse.
                    ci.tools "kubectl apply -f infra/k8s/agents/${AGENT}.yaml -l '!edai.dev/prompt'"
                    def cmp = sh(returnStatus: true, script: 'cmp -s .ci/prompt.txt .ci/prompt-previous.txt')
                    if (cmp > 1) { error 'cmp không đọc được file prompt' } // 0 = giống, 1 = khác, 2 = lỗi
                    if (cmp == 0) {
                        echo 'Prompt production không đổi so với bản đang chạy'
                        ci.tools "kubectl -n kagent annotate configmap prompt-${AGENT} --overwrite edai.dev/langfuse-prompt=${AGENT} ${rendered}"
                    } else {
                        promptApplied = true
                        applyPrompt('.ci/prompt.txt', "edai.dev/langfuse-prompt=${AGENT} ${rendered}")
                    }
                    // R34: prompt agent đang dùng phải đúng bản production trong Langfuse.
                    ci.tools """
                        want=\$(sed -n 's/.*"sha256": "\\([0-9a-f]*\\)".*/\\1/p' .ci/prompt.json)
                        have=\$(kubectl -n kagent get configmap prompt-${AGENT} -o jsonpath='{.data.prompt}' | sha256sum | cut -d' ' -f1)
                        echo "Langfuse ${AGENT} (${rendered}) -> cluster sha256 \$have"
                        [[ \$have == "\$want" ]]
                    """
                }
            }
        }
        stage('Golden check') {
            steps { script { ci.tools "bash loadtest/agent_golden_check.sh ${AGENT}" } }
        }
        stage('Đăng agentregistry') {
            steps {
                script {
                    ci.tools """
                        kubectl -n agentregistry port-forward svc/agentregistry 12121:12121 >/dev/null & trap 'kill \$!' EXIT
                        sleep 3
                        arctl apply -f infra/agentregistry/mcp-servers.yaml
                        arctl apply -f infra/agentregistry/${AGENT}.yaml
                        arctl get agents
                    """
                }
            }
        }
    }
    } }
    post {
        unsuccessful { // cả khi bị hủy hoặc quá giờ (ABORTED), không chỉ FAILURE
            timeout(time: 30, unit: 'MINUTES') { script {
                deployed.each { svc -> ci.tools "helm rollback ${svc} -n mcp --wait --timeout 5m" }
                if (manifestApplied) { ci.tools 'if [[ -s .ci/agent-previous.json ]]; then kubectl apply -f .ci/agent-previous.json; fi' }
                if (promptApplied) { applyPrompt('.ci/prompt-previous.txt', 'edai.dev/langfuse-prompt=rollback') }
            } }
        }
    }
}
