// Test của phần dữ liệu EDAI-1 và repo Feast: tests/, tests_spark/, feature_repo/tests. Chỉ báo xanh/đỏ, không đẩy image, không deploy.
// tests/test_rag_governance.py cần image rag-tasks nên chạy ở job rag-pipeline.

/** Chạy `script` bằng sh trong `image`, trên code của workspace. */
def run(String image, String pythonPath, String script) {
    sh """docker run --rm --volumes-from "\$HOSTNAME" -w "\$WORKSPACE" -e PYTHONPATH="${pythonPath}" -e PYTHONDONTWRITEBYTECODE=1 \
            --entrypoint sh '${image}' -c '${script}'"""
}

pipeline {
    agent any
    options { timestamps(); timeout(time: 45, unit: 'MINUTES') }
    stages {
        stage('Test') {
            parallel {
                stage('Serving manifests') {
                    steps {
                        script {
                            run('alpine/helm:3.22.2', env.WORKSPACE, 'sh scripts/check_serving.sh')
                        }
                    }
                }
                stage('Python') {
                    steps {
                        script {
                            run('python:3.12-slim', env.WORKSPACE, '''pip install -q --root-user-action=ignore -r requirements.lock pytest==9.2.0 hypothesis==6.173.3 &&
                                python -m pytest -q -p no:cacheprovider tests --ignore=tests/test_rag_governance.py''')
                        }
                    }
                }
                stage('Feast') {
                    steps {
                        script {
                            sh 'docker build -q -t edai/feature-repo:unit-tests feature_repo'
                            run('edai/feature-repo:unit-tests', "${env.WORKSPACE}/feature_repo", '''pip install -q --user pytest==9.2.0 &&
                                python -m pytest -q -p no:cacheprovider feature_repo/tests''')
                        }
                    }
                }
                stage('Spark') {
                    steps {
                        script {
                            sh 'docker build -q -t edai/spark:unit-tests -f infra/spark/Dockerfile .'
                            run('edai/spark:unit-tests', env.WORKSPACE, '''set -e; for t in tests_spark/test_*.py; do echo "== $t"
                                /opt/spark/bin/spark-submit --master "local[2]" "$t" 2>&1 | grep -E "^(Ran|OK|FAILED|ERROR|FAIL|Traceback|[A-Za-z]*Error)" | tee /tmp/out
                                grep -q "^OK" /tmp/out; done''')
                        }
                    }
                }
            }
        }
    }
}
