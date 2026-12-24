// CI/CD của job streaming push clickstream -> Feast online + offline (T56, R36): build image Spark -> test -> deploy container
// edai-stream-push -> smoke: sự kiện mới phải lên online đúng số đếm trong 2 phút. Smoke trượt thì chạy lại image cũ.
// shortcut: job chạy trên Docker của máy, cạnh Kafka và feast-server của Compose (như T20). Đẩy image Spark 2,9 GB vào node
// k3d sẽ tốn thêm khoảng 4 GB đĩa. Lên cloud thì thành Deployment ở namespace feature-store.
def ci, ref, previous
def deployed = false
// Chỉ secret key đi qua withVault. Access key là tên user MinIO (cluster.sh stream); nếu cũng lấy từ Vault thì Jenkins che
// mọi chỗ có chuỗi "stream-push" trong log, kể cả tên container.
def s3 = [[path: 'secret/edai/jenkins/stream-push', secretValues: [[envVar: 'AWS_SECRET_ACCESS_KEY', vaultKey: 'secret_key']]]]
def s3Env = ['AWS_ACCESS_KEY_ID=stream-push']

pipeline {
    agent any
    options { timestamps() }
    stages { stage('CI') {
    options { timeout(time: 45, unit: 'MINUTES') } // không đặt ở cấp pipeline: khi quá giờ, Jenkins cắt cả khối post sau 60 giây
    stages {
        stage('Nạp bước dùng chung') { steps { script { ci = load 'jenkins/common.groovy' } } }
        stage('Build image') { steps { script { ref = ci.buildPush('spark', 'infra/spark/Dockerfile', '.') } } }
        stage('Test') {
            // Cửa sổ, lọc cửa sổ tương lai, loại sự kiện thiếu customer_id, thứ tự cột của body push (tests_spark/test_stream_push.py).
            steps { sh "docker run --rm --entrypoint /opt/spark/bin/spark-submit '${ref}' --master 'local[2]' tests_spark/test_stream_push.py" }
        }
        stage('Deploy') {
            steps {
                script {
                    previous = sh(returnStdout: true, script: "docker inspect -f '{{.Config.Image}}' edai-stream-push 2>/dev/null || true").trim()
                    echo "Image đang chạy: ${previous ?: '(chưa có)'} -> ${ref}"
                    deployed = true
                    withEnv(s3Env) { withVault(vaultSecrets: s3) { sh "bash jenkins/stream-push.sh deploy '${ref}'" } }
                }
            }
        }
        stage('Smoke') { steps { sh 'bash jenkins/stream-push.sh smoke' } }
    }
    } }
    post {
        unsuccessful { // cả khi bị hủy hoặc quá giờ (ABORTED), không chỉ FAILURE
            timeout(time: 30, unit: 'MINUTES') { script {
                if (deployed && previous) {
                    echo "Trả về image cũ: ${previous}"
                    withEnv(s3Env) { withVault(vaultSecrets: s3) { sh "bash jenkins/stream-push.sh deploy '${previous}'" } }
                }
            } }
        }
    }
}
