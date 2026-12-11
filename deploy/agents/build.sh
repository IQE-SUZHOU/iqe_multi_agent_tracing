#!/usr/bin/env bash
# 组装临时构建上下文并构建 12 mode 通用 Agent 镜像。
#
# 上下文需要三样东西：本目录的入口/配置脚本、tracing 仓库的 iqe_c6_trace 包。
# 用 mktemp 组装，避免把整个仓库（含 .env、.venv）塞给 docker daemon。
set -euo pipefail
cd "$(dirname "$0")"

REPO_ROOT="$(cd ../.. && pwd)"
IMAGE="${IMAGE:-local/iqe-llm-agent:dev}"

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
cp Dockerfile start.sh entrypoint.py mode_profiles.py "$tmp/"
cp -r "$REPO_ROOT/src/iqe_c6_trace" "$tmp/"

docker build -t "$IMAGE" "$tmp"
echo "镜像已构建: $IMAGE"
