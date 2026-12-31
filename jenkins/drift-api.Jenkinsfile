// CI/CD của drift-api (sheet final, F34): lấy phân phối tham chiếu của model production từ MLflow -> build image chứa nó
// -> test -> helm upgrade --atomic -> smoke qua đường thật KServe logger -> Knative broker -> Trigger -> drift-api.
// Smoke trượt thì helm rollback. Job ml-model gọi job này sau khi deploy model mới, để profile luôn đi cùng model.
def ci, mlRef, driftRef, version
def deployed = false

pipeline {
    agent any
    options { timestamps() }
    stages { stage('CI') {
    options { timeout(time: 40, unit: 'MINUTES') } // không đặt ở cấp pipeline: khi quá giờ, Jenkins cắt cả khối post sau 60 giây
    stages {
        stage('Nạp bước dùng chung') { steps { script { ci = load 'jenkins/common.groovy' } } }
        stage('Profile của model production') {
            steps {
                script {
                    def base = ci.buildPush('feature-repo', 'feature_repo/Dockerfile', 'feature_repo')
                    mlRef = ci.buildPush('ml', 'ml/Dockerfile', 'ml', [FEATURE_REPO_IMAGE: base])
                    ci.tools "bash jenkins/drift-fetch.sh '${mlRef}' > .ci/drift-version.txt; chmod 644 .ci/drift-version.txt"
                    version = readFile('.ci/drift-version.txt').trim()
                }
            }
        }
        stage('Build image') {
            steps {
                script {
                    // Tag có version model: cùng commit nhưng model production khác thì profile khác, image phải khác tag.
                    def built = ci.buildPush('drift-api', 'services/drift-api/Dockerfile', 'services', [ML_IMAGE: mlRef, MODEL_VERSION: version])
                    driftRef = "${built}-v${version}".toString()
                    sh "docker tag '${built}' '${driftRef}' && docker push -q '${driftRef}'"
                }
            }
        }
        stage('Test') {
            steps {
                sh """docker run --rm --volumes-from "\$HOSTNAME" -w "\$WORKSPACE/services/drift-api" -e PYTHONPATH="\$WORKSPACE/services/drift-api:/app:/repo" \
                        -e COVERAGE_FILE=/tmp/.coverage -e PYTHONDONTWRITEBYTECODE=1 --entrypoint sh '${driftRef}' ../../jenkins/test-service.sh"""
            }
        }
        stage('Deploy') {
            steps {
                script {
                    ci.tools """helm upgrade --install drift-api helm/mcp-server -n mcp --reset-then-reuse-values \
                        -f helm/mcp-server/values/drift-api.yaml --set image.repository=${driftRef.substring(0, driftRef.lastIndexOf(':'))} \
                        --set image.tag=${driftRef.substring(driftRef.lastIndexOf(':') + 1)} --atomic --wait --timeout 5m"""
                    deployed = true
                }
            }
        }
        stage('Smoke') { steps { script { ci.tools "bash jenkins/drift-smoke.sh '${version}'" } } }
    }
    } }
    post {
        unsuccessful { // cả khi bị hủy hoặc quá giờ (ABORTED), không chỉ FAILURE
            timeout(time: 10, unit: 'MINUTES') { script {
                if (deployed) { ci.tools 'helm rollback drift-api -n mcp --wait --timeout 5m' }
            } }
        }
    }
}
