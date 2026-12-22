// Các bước dùng chung của mọi pipeline (T52). Jenkinsfile nạp bằng: def ci = load 'jenkins/common.groovy'

/** Tag của mọi image trong lượt chạy: 12 ký tự đầu của commit. */
def tag() { return env.GIT_COMMIT.take(12) }

/** Chạy script trong image công cụ (kubectl, helm, kagent, arctl), nối vào cluster bằng ServiceAccount jenkins-deployer. */
def tools(String script) {
    writeFile file: '.ci/step.sh', text: 'set -euo pipefail\n' + script
    withVault(vaultSecrets: [[path: 'secret/edai/jenkins/deployer', secretValues: [[envVar: 'KUBECONFIG_CONTENT', vaultKey: 'kubeconfig']]]]) {
        sh '''docker run --rm --network "$EDAI_NETWORK" --volumes-from "$HOSTNAME" -w "$WORKSPACE" -e KUBECONFIG_CONTENT -e GIT_COMMIT "$EDAI_TOOLS_IMAGE" bash -c '
                umask 077; mkdir -p /root/.kube; printf %s "$KUBECONFIG_CONTENT" > /root/.kube/config; unset KUBECONFIG_CONTENT
                exec bash .ci/step.sh' '''
    }
}

/** Build một image rồi đẩy lên registry với tag của commit. buildArgs: [TÊN: giá trị] cho các ARG của Dockerfile. */
def buildPush(String image, String dockerfile, String context, Map buildArgs = [:]) {
    def ref = "${env.EDAI_REGISTRY}/edai/${image}:${tag()}"
    def args = buildArgs.collect { k, v -> "--build-arg '${k}=${v}'" }.join(' ')
    sh "docker build -t '${ref}' ${args} -f '${dockerfile}' '${context}' && docker push -q '${ref}'"
    return ref
}

return this
