# k3s node image for the local k3d cluster: k3s 1.37 (kagent 1.x needs >= 1.37), gVisor for agent sandboxes,
# and the NVIDIA container toolkit so llm-d/vLLM pods can use the RTX 4060.
# Built for Docker Desktop on WSL2: the NVIDIA runtime runs in CDI mode with a spec generated at node start.
ARG K3S_TAG=v1.37.3-k3s1

FROM alpine:3.22 AS gvisor
ARG GVISOR_RELEASE=20261207.3
RUN apk add --no-cache curl \
 && cd /tmp \
 && base=https://storage.googleapis.com/gvisor/releases/release/${GVISOR_RELEASE}/x86_64 \
 && curl -fsSLO "$base/gvisor.tar.bz2" \
 && curl -fsSLO "$base/gvisor.tar.bz2.sha512" \
 && sha512sum -c gvisor.tar.bz2.sha512 \
 && mkdir /out && tar -xjf gvisor.tar.bz2 -C /out

FROM rancher/k3s:${K3S_TAG} AS k3s

FROM nvidia/cuda:12.6.3-base-ubuntu24.04
ARG NVIDIA_CTK_VERSION=1.20.2-1
RUN apt-get update && apt-get install -y --no-install-recommends curl gnupg ca-certificates \
 && curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey \
    | gpg --dearmor -o /usr/share/keyrings/nvidia-container-toolkit-keyring.gpg \
 && curl -fsSL https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list \
    | sed 's#deb https://#deb [signed-by=/usr/share/keyrings/nvidia-container-toolkit-keyring.gpg] https://#g' \
    > /etc/apt/sources.list.d/nvidia-container-toolkit.list \
 && apt-get update && apt-get install -y --no-install-recommends \
    nvidia-container-toolkit=${NVIDIA_CTK_VERSION} nvidia-container-toolkit-base=${NVIDIA_CTK_VERSION} \
    libnvidia-container-tools=${NVIDIA_CTK_VERSION} libnvidia-container1=${NVIDIA_CTK_VERSION} \
 && rm -rf /var/lib/apt/lists/* \
 && nvidia-ctk config --in-place --set nvidia-container-runtime.mode=cdi
# k3s userland first on PATH (as in rancher/k3s); Ubuntu keeps glibc for the NVIDIA toolkit.
COPY --from=k3s /bin /k3s/bin
COPY --from=gvisor /out/runsc /out/containerd-shim-runsc-v1 /k3s/bin/
COPY --from=gvisor /out/gvisor-bin /k3s/bin/gvisor-bin
COPY config-v3.toml.tmpl /var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl
COPY 90-swap.conf /var/lib/rancher/k3s/agent/etc/kubelet.conf.d/
COPY nvidia-device-plugin.yaml runtimeclass-gvisor.yaml /var/lib/rancher/k3s/server/manifests/
COPY --chmod=0755 k3d-entrypoint-cdi.sh /usr/bin/k3d-entrypoint-cdi.sh
# k3d's entrypoint execs /bin/k3s and uses `trap ... SIGTERM`, which dash rejects: use busybox sh as rancher/k3s does.
RUN ln -s /k3s/bin/k3s /usr/bin/k3s && ln -sf /k3s/bin/busybox /usr/bin/sh
ENV PATH=/var/lib/rancher/k3s/data/cni:/k3s/bin:/k3s/bin/aux:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    CRI_CONFIG_FILE=/var/lib/rancher/k3s/agent/etc/crictl.yaml
# /var/lib/ate (Agent Substrate image cache) must not sit on the node's overlay rootfs: overlayfs refuses whiteout mknod.
VOLUME /var/lib/kubelet /var/lib/rancher/k3s /var/lib/cni /var/log /var/lib/ate
ENTRYPOINT ["/k3s/bin/k3s"]
CMD ["agent"]
