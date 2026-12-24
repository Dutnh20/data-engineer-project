// CI/CD của RAG pipeline (T53, R33): build image -> test -> deploy vào Airflow -> chạy DAG -> smoke rag-mcp -> cổng Ragas (T63, R56).
// Deploy = đổi Variable edai_rag_image (DAG edai_rag_pipeline) và edai_feast_image (DAG edai_feast_materialize): cả hai chạy
// feast apply nên phải cùng bản feature_repo. Lỗi sau bước đó thì trả image cũ và chạy lại DAG, để online store về đúng index
// của bản trước.
// shortcut: Airflow là container Compose trên cùng Docker với Jenkins (docker exec), chỉ có ở máy dev; lên cloud thì đổi sang REST API.
def ci, ref, evalRef
def images = [:], previous = [:] // Variable của Airflow -> image
def deployed = false
AIRFLOW = 'edai-synthetic-airflow-1' // không có def: hàm bên dưới chỉ thấy biến của binding
DAG = 'edai_rag_pipeline'

def airflow(String args) { return sh(returnStdout: true, script: "docker exec ${AIRFLOW} airflow ${args}").trim() }

/** Chạy DAG với run_id cho trước, chờ tới khi xong; thất bại thì in trạng thái từng task rồi báo lỗi. */
def runDag(String runId) {
    airflow "dags unpause ${DAG}"
    airflow "dags trigger ${DAG} -r '${runId}'"
    def status = sh(returnStatus: true, script: """
        while sleep 15; do
            state=\$(docker exec ${AIRFLOW} airflow dags list-runs -d ${DAG} -o plain | awk '\$2 == "${runId}" { print \$3 }')
            echo "${runId}: \$state"
            case "\$state" in success) exit 0 ;; failed) exit 1 ;; esac
        done""")
    if (status != 0) {
        echo airflow("tasks states-for-dag-run ${DAG} '${runId}' -o plain")
        error "DAG ${DAG} run ${runId} failed"
    }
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
                    def base = ci.buildPush('feature-repo', 'feature_repo/Dockerfile', 'feature_repo')
                    images.edai_feast_image = base
                    ref = ci.buildPush('rag-tasks', 'pipelines/rag/Dockerfile', 'pipelines', [FEATURE_REPO_IMAGE: base])
                    images.edai_rag_image = ref
                    evalRef = ci.buildPush('rag-eval', 'pipelines/rag/eval/Dockerfile', 'pipelines')
                }
            }
        }
        stage('Test') {
            parallel {
                stage('Chunking + governance') {
                    steps {
                        sh """docker run --rm --volumes-from "\$HOSTNAME" -w "\$WORKSPACE" -e PYTHONPATH="\$WORKSPACE:/repo" \
                                -e PYTHONDONTWRITEBYTECODE=1 --entrypoint sh '${ref}' -c 'pip install -q --user pytest==9.2.0 hypothesis==6.173.3 &&
                                python -m pytest -q -p no:cacheprovider tests/test_rag_chunk.py tests/test_rag_governance.py tests/test_rag_eval_gate.py'"""
                    }
                }
                stage('DAG') {
                    steps {
                        script {
                            def dir = "/tmp/ci-dags-${env.BUILD_NUMBER}"
                            sh "docker cp airflow/dags ${AIRFLOW}:${dir} && docker cp tests_airflow/test_dags.py ${AIRFLOW}:${dir}.py"
                            try {
                                // PYTHONPATH: DAG import edai_common của commit này, không phải bản đang chạy trong /opt/airflow/dags
                                sh "docker exec -e DAGS_DIR=${dir} -e PYTHONPATH=${dir} ${AIRFLOW} python ${dir}.py"
                            } finally {
                                sh "docker exec -u 0 ${AIRFLOW} rm -rf ${dir} ${dir}.py"
                            }
                        }
                    }
                }
            }
        }
        stage('Deploy + chạy DAG') {
            steps {
                script {
                    images.each { name, image ->
                        previous[name] = sh(returnStdout: true, script: "docker exec ${AIRFLOW} airflow variables get ${name} 2>/dev/null || true").trim()
                    }
                    deployed = true
                    images.each { name, image ->
                        echo "${name}: ${previous[name] ?: '(mặc định của DAG)'} -> ${image}"
                        airflow "variables set ${name} '${image}'"
                    }
                    runDag "ci-${ci.tag()}-${env.BUILD_NUMBER}"
                }
            }
        }
        stage('Smoke rag-mcp') {
            steps { script { ci.tools 'kubectl -n mcp exec -i deploy/rag-mcp -- python - < jenkins/rag_smoke.py' } }
        }
        stage('Ragas gate') {
            // 50 câu golden qua rag-mcp và LLM gateway: faithfulness, context recall không thấp hơn baseline quá 0,05
            // (pipelines/rag/eval). Bắt được thay đổi chunking làm mất đáp án khỏi top-5 mà recall@5 theo tài liệu không thấy.
            steps { script { ci.tools "bash jenkins/rag-eval.sh '${evalRef}'" } }
        }
    }
    } }
    post {
        unsuccessful { // cả khi bị hủy hoặc quá giờ (ABORTED), không chỉ FAILURE
            timeout(time: 30, unit: 'MINUTES') { script {
                if (deployed) {
                    previous.each { name, image ->
                        echo "${name}: trả về ${image ?: '(mặc định của DAG)'}"
                        airflow(image ? "variables set ${name} '${image}'" : "variables delete ${name}")
                    }
                    runDag "rollback-${ci.tag()}-${env.BUILD_NUMBER}"
                }
            } }
        }
    }
}
