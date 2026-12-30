#!/usr/bin/env bash
# AgentHub 启动脚本（Linux / macOS）
set -e
cd "$(dirname "$0")"

PY="${PYTHON:-python3}"
if ! command -v "$PY" >/dev/null 2>&1; then
  echo "未找到 python3，请先安装 Python 3.9+"
  exit 1
fi

if ! "$PY" -c "import flask" >/dev/null 2>&1; then
  echo "未检测到 Flask，正在安装依赖（国内可设置 PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple 加速）…"
  if [ -n "${PIP_INDEX_URL:-}" ]; then
    "$PY" -m pip install -i "$PIP_INDEX_URL" -r requirements.txt
  else
    "$PY" -m pip install -r requirements.txt
  fi
fi

exec "$PY" app.py
