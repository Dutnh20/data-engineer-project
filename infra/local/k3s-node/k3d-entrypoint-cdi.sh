#!/bin/sh
# Runs before k3s (k3d runs every /bin/k3d-entrypoint-*.sh). On WSL2 the GPU is /dev/dxg plus driver libraries,
# which the NVIDIA runtime can only hand to pods through a CDI spec generated at start-up.
set -e
[ -e /dev/dxg ] || exit 0
mkdir -p /usr/lib/wsl/lib
# Docker Desktop puts libdxcore in the linker path; nvidia-ctk looks for it under /usr/lib/wsl/lib.
[ -e /usr/lib/wsl/lib/libdxcore.so ] || ln -s /usr/lib/x86_64-linux-gnu/libdxcore.so /usr/lib/wsl/lib/libdxcore.so
nvidia-ctk cdi generate --mode=wsl --output=/var/run/cdi/nvidia.yaml
