ARG BASE=jenkins/jenkins:lts-jdk21
FROM ${BASE}

# Docker CLI để pipeline build image bằng Docker daemon của VM (socket được mount vào).
USER root
RUN install -m 0755 -d /etc/apt/keyrings \
 && curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc \
 && echo "deb [signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
    > /etc/apt/sources.list.d/docker.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends docker-ce-cli docker-buildx-plugin \
 && rm -rf /var/lib/apt/lists/*
USER jenkins

COPY plugins.txt /usr/share/jenkins/ref/plugins.txt
RUN jenkins-plugin-cli --plugin-file /usr/share/jenkins/ref/plugins.txt
COPY jenkins.yaml /usr/share/jenkins/ref/jenkins.yaml
# termGracePeriod: bấm Stop thì khối post (rollback) có 30 phút; mặc định Jenkins cắt nó sau 15 giây.
# Đặt ở JENKINS_JAVA_OPTS vì compose của máy dev ghi đè JAVA_OPTS.
ENV CASC_JENKINS_CONFIG=/usr/share/jenkins/ref/jenkins.yaml \
    JAVA_OPTS=-Djenkins.install.runSetupWizard=false \
    JENKINS_JAVA_OPTS=-Dorg.jenkinsci.plugins.workflow.job.WorkflowRun.termGracePeriod=30m
