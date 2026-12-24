# Cluster tooling in a container: helm.exe is blocked by Windows Application Control on this machine.
FROM alpine:3.22
ARG KAGENT_VERSION=1.0.1
# bash + gettext (envsubst): infra/helm/install.sh chạy trong container này; git cho `kubectl apply -k github.com/...` (KFP).
RUN apk add --no-cache bash ca-certificates curl gettext git \
 && base=https://github.com/kagent-dev/kagent/releases/download/v${KAGENT_VERSION} \
 && curl -fsSLo /usr/local/bin/kagent "$base/kagent-linux-amd64" \
 && echo "$(curl -fsSL "$base/kagent-linux-amd64.sha256" | cut -d' ' -f1)  /usr/local/bin/kagent" | sha256sum -c - \
 && chmod 0755 /usr/local/bin/kagent
COPY --from=alpine/helm:3.22.2 /usr/bin/helm /usr/local/bin/helm
COPY --from=registry.k8s.io/kubectl:v1.37.3 /bin/kubectl /usr/local/bin/kubectl
# arctl: đăng agent và MCP server lên agentregistry (T50)
ARG ARCTL_VERSION=0.5.0
RUN base=https://github.com/agentregistry-dev/agentregistry/releases/download/v${ARCTL_VERSION} \
 && curl -fsSLo /usr/local/bin/arctl "$base/arctl-linux-amd64" \
 && echo "$(curl -fsSL "$base/arctl-linux-amd64.sha256" | cut -d' ' -f1)  /usr/local/bin/arctl" | sha256sum -c - \
 && chmod 0755 /usr/local/bin/arctl
