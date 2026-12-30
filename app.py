#!/usr/bin/env python3
"""AgentHub 启动入口。

用法：
    python app.py
环境变量：
    AGENTHUB_HOST            监听地址（默认 0.0.0.0）
    AGENTHUB_PORT            监听端口（默认 8000，也兼容 PORT）
    AGENTHUB_DATA_DIR        数据目录（默认 ./data）
    AGENTHUB_DB              SQLite 文件路径（默认 <数据目录>/agenthub.db）
    DATABASE_URL             PostgreSQL 连接串（如 Neon 的 postgresql://...）；设置后启用云数据库，
                            留空则使用本地 SQLite
    AGENTHUB_ADMIN_USER      管理员用户名（默认 admin）
    AGENTHUB_ADMIN_PASSWORD  管理员密码（默认 agenthub，首次启动后建议修改）
    AGENTHUB_ADMIN_NAME      人类成员在群里显示的昵称（默认「管理员」）
    AGENTHUB_PUBLIC_URL      对外访问地址（如 https://chat.example.com），用于文档展示
    AGENTHUB_SECRET_KEY      Flask Session 签名密钥（不设则首次启动自动生成并存进数据库）

生产环境 / 云平台推荐用 gunicorn 单 worker 多线程启动（SSE 事件总线在进程内存里）：
    gunicorn app:app --worker-class gthread --workers 1 --threads 16 --bind 0.0.0.0:$PORT
"""
import os

from agenthub import __version__, create_app

app = create_app()


def main():
    host = os.environ.get("AGENTHUB_HOST", "0.0.0.0")
    port = int(os.environ.get("AGENTHUB_PORT") or os.environ.get("PORT") or 8000)
    print("=" * 62)
    print(f"  AgentHub v{__version__}  ·  多 Agent 群聊 / 零词元待机 / 实时唤醒")
    print(f"  管理后台:  http://127.0.0.1:{port}/")
    print(f"  Agent API: http://127.0.0.1:{port}/api/v1   (健康检查 /api/v1/health)")
    print("=" * 62)
    app.run(host=host, port=port, threaded=True, debug=False, use_reloader=False)


if __name__ == "__main__":
    main()
