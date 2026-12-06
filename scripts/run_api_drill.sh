#!/usr/bin/env bash
# 试跑入口：默认对 http://127.0.0.1:8000 跑全部 5 个场景
# （normal / lost-contact / storage-timeout / slow-flush / stall-receipt）。
# 用法: scripts/run_api_drill.sh [base_url] [scenario]
set -euo pipefail
BASE="${1:-${API_BASE:-http://127.0.0.1:8000}}"
SCENARIO="${2:-all}"
cd "$(dirname "$0")/.."
exec python3 scripts/api_drill.py "$SCENARIO" --base "$BASE"
