// CI/CD của ba pipeline dữ liệu, một file cho ba job (jenkins.yaml): dp1 (nguồn -> Bronze), dp2 (Bronze -> Silver -> Gold),
// dp3 (Gold -> bảng feature). Sheet final, F29-F31. Tên job là tên pipeline.
// Test trong chính image vừa build -> kiểm DAG -> đổi Variable edai_<dp>_image của Airflow -> chạy DAG thật trên bộ smoke, ghi ra
// version ci_<commit>_<build> (task validate của DAG kiểm marker, checksum, chất lượng) -> xóa version thử đó.
// Lỗi sau khi đổi Variable thì trả image cũ. Các version đang dùng không bị đụng tới: mỗi version chỉ được ghi một lần.
// shortcut: Airflow là container Compose trên cùng Docker với Jenkins (docker exec), chỉ có ở máy dev; lên cloud thì đổi sang REST API.
def ci, ref, previous
def deployed = false
// Không có def: hàm bên dưới chỉ thấy biến của binding.
AIRFLOW = 'edai-synthetic-airflow-1'
MINIO = 'edai-synthetic-minio-1'
DP = env.JOB_NAME
SPARK_TEST = '''cd /opt/app; for t in %s; do echo "== $t"
    /opt/spark/bin/spark-submit --master "local[2]" "tests_spark/$t.py" 2>&1 | grep -E "^(Ran|OK|FAILED|ERROR|FAIL|Traceback|[A-Za-z]*Error)" | tee /tmp/out
    grep -q "^OK" /tmp/out; done'''
// versions: tham số của DAG nhận tên version thử; outputs: nơi version đó nằm trên MinIO, %s là tên version.
CONF = [
    dp1: [dag: 'edai_dp1_ingest_bronze', image: 'generator', dockerfile: 'Dockerfile', versions: ['bronze_version'], outputs: ['bronze/%s'],
          test: 'pip install -q --user pytest==9.2.0 && cd /app && python -m pytest -q -p no:cacheprovider tests/test_bronze_pipeline.py tests/test_generator.py tests/test_drift_labels.py'],
    dp2: [dag: 'edai_dp2_bronze_to_gold', image: 'spark', dockerfile: 'infra/spark/Dockerfile', versions: ['silver_version', 'gold_version'],
          outputs: ['silver/%s', 'gold/%s'], test: String.format(SPARK_TEST, 'test_silver test_gold')],
    dp3: [dag: 'edai_dp3_feature_table', image: 'spark', dockerfile: 'infra/spark/Dockerfile', versions: ['feat_version'],
          outputs: ['gold/_features/%s'], test: String.format(SPARK_TEST, 'test_features')],
][DP]

def airflow(String args) { return sh(returnStdout: true, script: "docker exec ${AIRFLOW} airflow ${args}").trim() }

/** Chạy DAG của pipeline, ghi ra `version`, chờ tới khi xong; thất bại thì in trạng thái từng task rồi báo lỗi. */
def runDag(String version) {
    def conf = (CONF.versions.collect { "\"${it}\":\"${version}\"" } + ['"run_next":"false"']).join(',')
    airflow "dags unpause ${CONF.dag}"
    airflow "dags trigger ${CONF.dag} -r '${version}' -c '{${conf}}'"
    def status = sh(returnStatus: true, script: """
        while sleep 10; do
            state=\$(docker exec ${AIRFLOW} airflow dags list-runs -d ${CONF.dag} -o plain | awk '\$2 == "${version}" { print \$3 }')
            echo "${version}: \$state"
            case "\$state" in success) exit 0 ;; failed) exit 1 ;; esac
        done""")
    echo airflow("tasks states-for-dag-run ${CONF.dag} '${version}' -o plain")
    if (status != 0) { error "DAG ${CONF.dag} run ${version} failed" }
}

pipeline {
    agent any
    options { timestamps() }
    stages { stage('CI') {
    options { timeout(time: 45, unit: 'MINUTES') } // không đặt ở cấp pipeline: khi quá giờ, Jenkins cắt cả khối post sau 60 giây
    stages {
        stage('Build image') {
            steps {
                script {
                    if (!CONF) { error "Job ${DP} không có trong CONF của jenkins/data-pipeline.Jenkinsfile" }
                    ci = load 'jenkins/common.groovy'
                    ref = ci.buildPush(CONF.image, CONF.dockerfile, '.')
                }
            }
        }
        stage('Test') {
            parallel {
                stage('Pipeline') { steps { sh "docker run --rm --entrypoint sh '${ref}' -c 'set -e; ${CONF.test}'" } }
                stage('DAG') {
                    steps {
                        script {
                            def dir = "/tmp/ci-dags-${DP}-${env.BUILD_NUMBER}"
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
                    previous = sh(returnStdout: true, script: "docker exec ${AIRFLOW} airflow variables get edai_${DP}_image 2>/dev/null || true").trim()
                    echo "edai_${DP}_image: ${previous ?: '(mặc định của DAG)'} -> ${ref}"
                    deployed = true
                    airflow "variables set edai_${DP}_image '${ref}'"
                    runDag "ci_${ci.tag()}_${env.BUILD_NUMBER}"
                }
            }
        }
    }
    } }
    post {
        always { // version thử chỉ để kiểm; tên luôn có tiền tố ci_ nên không thể trùng version đang dùng
            script {
                if (deployed) {
                    def paths = CONF.outputs.collect { "ci/" + String.format(it, "ci_${ci.tag()}_${env.BUILD_NUMBER}") + '/' }.join(' ')
                    sh """docker exec ${MINIO} sh -c 'mc alias set ci http://127.0.0.1:9000 "\$MINIO_ROOT_USER" "\$MINIO_ROOT_PASSWORD" >/dev/null &&
                            { mc rm --recursive --force ${paths} | wc -l; mc alias remove ci >/dev/null; }'"""
                }
            }
        }
        unsuccessful { // cả khi bị hủy hoặc quá giờ (ABORTED), không chỉ FAILURE
            script {
                if (deployed) {
                    echo "edai_${DP}_image: trả về ${previous ?: '(mặc định của DAG)'}"
                    airflow(previous ? "variables set edai_${DP}_image '${previous}'" : "variables delete edai_${DP}_image")
                }
            }
        }
    }
}
