#!/usr/bin/env bash
# 本地直接启动镜像卷服务（无需 Docker）。
# 用法: scripts/run_local.sh [数据目录] [端口]
set -euo pipefail
cd "$(dirname "$0")/.."
export IV_DATA_DIR="${1:-${IV_DATA_DIR:-./.runtime-data}}"
export IV_PORT="${2:-${IV_PORT:-8080}}"
export IV_LOCK_MODE="${IV_LOCK_MODE:-segmented}"
export IV_VOLUME_CAP="${IV_VOLUME_CAP:-12582912}"
mkdir -p "$IV_DATA_DIR"
exec python3 -m app
