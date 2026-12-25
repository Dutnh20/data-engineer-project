// CI/CD của model ML (T57, tùy chọn): build image edai/ml -> test -> pipeline KFP (train, MLflow, cổng promotion T25)
// -> có version production mới thì build image predictor chứa model (T26) -> A/B: version mới chạy cạnh version cũ và nhận
// AB_PERCENT% request (jenkins/model-ab.sh) -> đạt thì cập nhật InferenceService chính -> smoke -> xóa bản B.
// Cổng promotion giữ nguyên production thì không deploy gì. Lỗi sau khi đã train: trả InferenceService về image cũ và
// alias production về version đang phục vụ trước đó.
def ci, mlRef, predRef, served, production, previousImage
def trained = false, deployed = false, testing = false
AB_PERCENT = 20
ISVC = 'infra/k8s/ml/purchase-propensity-isvc.yaml' // không có def: hàm bên dưới chỉ thấy biến của binding
SMOKE = 'kubectl -n kserve-models exec -i deploy/purchase-propensity-predictor -- python - < jenkins/ml_smoke.py'

/** Script cập nhật InferenceService sang `image` rồi chờ Deployment của predictor chạy xong đúng image đó. */
def rollout(String image) {
    return """sed 's#edai/purchase-model:MODEL_VERSION#${image}#' ${ISVC} | kubectl apply -f -
        kubectl -n kserve-models wait --for=condition=Ready isvc/purchase-propensity --timeout=5m
        # Khi cập nhật, isvc vẫn Ready trên pod cũ: chờ controller đặt image mới rồi mới chờ rollout.
        kubectl -n kserve-models wait deploy/purchase-propensity-predictor --timeout=3m \\
            --for=jsonpath='{.spec.template.spec.containers[0].image}'='${image}'
        kubectl -n kserve-models rollout status deploy/purchase-propensity-predictor --timeout=5m"""
}

pipeline {
    agent any
    options { timestamps() }
    stages { stage('CI') {
    options { timeout(time: 90, unit: 'MINUTES') } // không đặt ở cấp pipeline: khi quá giờ, Jenkins cắt cả khối post sau 60 giây
    stages {
        stage('Nạp bước dùng chung') { steps { script { ci = load 'jenkins/common.groovy' } } }
        stage('Build image') {
            steps {
                script {
                    def base = ci.buildPush('feature-repo', 'feature_repo/Dockerfile', 'feature_repo')
                    mlRef = ci.buildPush('ml', 'ml/Dockerfile', 'ml', [FEATURE_REPO_IMAGE: base])
                }
            }
        }
        stage('Test') {
            steps {
                sh """docker run --rm --volumes-from "\$HOSTNAME" -w "\$WORKSPACE" -e PYTHONPATH="\$WORKSPACE:/repo" \
                        -e PYTHONDONTWRITEBYTECODE=1 --entrypoint sh '${mlRef}' -c 'pip install -q --user pytest==9.2.0 &&
                        python -m pytest -q -p no:cacheprovider ml/tests'"""
            }
        }
        stage('Train (KFP)') {
            steps {
                script {
                    ci.tools "${SMOKE} > .ci/served.json; chmod 644 .ci/served.json"
                    served = sh(returnStdout: true, script: '''sed -E 's/.*"model_version": "([0-9]+)".*/\\1/' .ci/served.json''').trim()
                    trained = true
                    // Các bước KFP chạy trong image của commit (EDAI_ML_IMAGE), kéo từ registry.
                    ci.tools """kubectl -n kubeflow run 'ml-submit-${ci.tag()}-${env.BUILD_NUMBER}' --rm -i --restart=Never --quiet \\
                        --image='${mlRef}' --env='EDAI_ML_IMAGE=${mlRef}' --command -- python -m ml.pipelines.purchase_propensity submit"""
                    ci.tools "bash jenkins/ml-fetch.sh '${mlRef}' > .ci/production.txt; chmod 644 .ci/production.txt"
                    production = readFile('.ci/production.txt').trim()
                    echo "Đang phục vụ v${served}; alias production sau cổng promotion: v${production}"
                }
            }
        }
        stage('Build predictor') {
            when { expression { production != served } }
            steps {
                script {
                    // Tag có cả version model: chạy lại cùng commit ra model khác thì image phải khác tag, nếu không
                    // KServe không rollout và rollback trỏ về chính image mới.
                    def built = ci.buildPush('purchase-model', 'ml/serving/Dockerfile', 'ml/serving', [MODEL_VERSION: production])
                    predRef = "${built}-v${production}".toString()
                    sh "docker tag '${built}' '${predRef}' && docker push -q '${predRef}'"
                    sh """docker run --rm --volumes-from "\$HOSTNAME" -w "\$WORKSPACE" -e PYTHONPATH="\$WORKSPACE" -e HOME=/tmp \
                            -e PYTHONDONTWRITEBYTECODE=1 --entrypoint sh '${predRef}' -c 'pip install -q --user pytest==9.2.0 &&
                            python -m pytest -q -p no:cacheprovider ml/tests/test_predictor.py'"""
                }
            }
        }
        stage('A/B test') {
            when { expression { production != served } }
            steps {
                script {
                    testing = true
                    ci.tools """bash jenkins/model-ab.sh start '${predRef}' ${AB_PERCENT}
                        bash jenkins/model-ab.sh check ${production} ${AB_PERCENT}"""
                }
            }
        }
        stage('Deploy') {
            when { expression { production != served } }
            steps {
                script {
                    ci.tools "kubectl -n kserve-models get isvc purchase-propensity -o jsonpath='{.spec.predictor.containers[0].image}' > .ci/previous-image.txt; chmod 644 .ci/previous-image.txt"
                    previousImage = readFile('.ci/previous-image.txt').trim()
                    echo "Image đang chạy: ${previousImage} -> ${predRef}"
                    deployed = true
                    ci.tools rollout(predRef)
                }
            }
        }
        stage('Smoke') {
            when { expression { production != served } }
            steps {
                script {
                    ci.tools "${SMOKE} | tee .ci/smoke.json; grep -q '\"model_version\": \"${production}\"' .ci/smoke.json"
                    ci.tools '''kubectl -n kserve-models get deploy purchase-propensity-predictor \
                        -o jsonpath='revision {.metadata.annotations.deployment\\.kubernetes\\.io/revision}, image {.spec.template.spec.containers[0].image}{"\\n"}' '''
                }
            }
        }
    }
    } }
    post {
        always { // đạt thì A đã là version mới; không đạt thì A chưa bị đụng tới: cả hai đều chỉ cần trả hết request về A
            script { if (testing) { ci.tools 'bash jenkins/model-ab.sh stop' } }
        }
        success { // profile drift phải đi cùng model đang phục vụ; job kia dùng executor này nên không chờ nó
            script { if (deployed) { build job: 'drift-api', wait: false } }
        }
        unsuccessful { // cả khi bị hủy hoặc quá giờ (ABORTED), không chỉ FAILURE
            timeout(time: 30, unit: 'MINUTES') { script {
                if (deployed && previousImage) {
                    echo "Trả InferenceService về ${previousImage}"
                    ci.tools rollout(previousImage)
                }
                if (trained && served) {
                    echo "Trả alias production về v${served}"
                    ci.tools """kubectl -n kubeflow run 'ml-alias-${ci.tag()}-${env.BUILD_NUMBER}' --rm -i --restart=Never --quiet \\
                        --image='${mlRef}' --env=MLFLOW_TRACKING_URI=http://mlflow.ml.svc.cluster.local --command -- \\
                        python -c 'import sys; from mlflow import MlflowClient; MlflowClient().set_registered_model_alias("purchase-propensity", "production", sys.argv[1])' '${served}'"""
                }
            } }
        }
    }
}
