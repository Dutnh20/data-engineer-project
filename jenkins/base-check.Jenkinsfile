// Kiểm tra nền CI (T52): đọc secret từ Vault mà không lộ ra log, đẩy được image, và quyền deploy đúng phạm vi.
def ci
pipeline {
    agent any
    options { timestamps(); timeout(time: 10, unit: 'MINUTES') }
    stages {
        stage('Nạp bước dùng chung') { steps { script { ci = load 'jenkins/common.groovy' } } }
        stage('Vault') {
            steps {
                withVault(vaultSecrets: [[path: 'secret/edai/jenkins/probe', secretValues: [[envVar: 'PROBE', vaultKey: 'value']]]]) {
                    sh 'test -n "$PROBE" && echo "Giá trị đọc từ Vault: $PROBE"' // log phải hiện ****
                }
            }
        }
        stage('Đẩy image') {
            steps {
                script {
                    writeFile file: '.ci/Dockerfile', text: 'FROM alpine:latest\nCMD ["true"]\n'
                    def ref = ci.buildPush('ci-probe', '.ci/Dockerfile', '.ci')
                    sh "docker pull -q '${ref}'"
                }
            }
        }
        stage('Quyền trong cluster') {
            steps {
                script {
                    ci.tools '''
                        expect() { # yes|no, mô tả, tham số của kubectl auth can-i
                            local want=$1 what=$2; shift 2
                            if [[ $(kubectl auth can-i "$@" 2>/dev/null || true) == "$want" ]]; then echo "PASS $what"; else echo "FAIL $what"; exit 1; fi
                        }
                        expect yes "được deploy vào mcp"             update deployments -n mcp
                        expect no  "không đọc được Secret của vault" get secrets -n vault
                        expect no  "không xoá được namespace"        delete namespaces
                        expect no  "không tự nâng quyền được"        create clusterrolebindings
                    '''
                }
            }
        }
    }
}
