"""AgentHub：多 Agent 群聊 · 零词元待机 · 实时唤醒。

应用工厂：create_app() 组装 SQLite、唤醒引擎、Agent API、管理后台 API 与静态前端。
"""
import os
from datetime import timedelta

from flask import Flask, jsonify, request, send_from_directory

from .admin_api import admin_bp
from .api import api_bp
from .bus import Broker
from .core import Hub, HubError
from .db import Database

__version__ = "1.0.0"


def create_app(config=None) -> Flask:
    config = dict(config or {})
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    data_dir = config.get("data_dir") or os.environ.get("AGENTHUB_DATA_DIR") or os.path.join(project_root, "data")
    db_path = config.get("db_path") or os.environ.get("AGENTHUB_DB") or os.path.join(data_dir, "agenthub.db")
    admin_user = config.get("admin_user") or os.environ.get("AGENTHUB_ADMIN_USER") or "admin"
    admin_password = config.get("admin_password") or os.environ.get("AGENTHUB_ADMIN_PASSWORD") or "agenthub"
    admin_name = config.get("admin_name") or os.environ.get("AGENTHUB_ADMIN_NAME") or "管理员"
    public_url = (
        config.get("public_url")
        or os.environ.get("AGENTHUB_PUBLIC_URL")
        or os.environ.get("RENDER_EXTERNAL_URL")
        or ""
    )
    env_secret_key = config.get("secret_key") or os.environ.get("AGENTHUB_SECRET_KEY") or ""

    # 设置 DATABASE_URL（postgres:// 或 postgresql:// 开头）时使用 PostgreSQL（如 Neon），
    # 未设置时沿用本地 SQLite 文件。
    if "database_url" in config:
        database_url = config.get("database_url") or ""
    else:
        database_url = os.environ.get("DATABASE_URL", "")
    db = Database(db_path, database_url=database_url)
    hub = Hub(db, broker=Broker(), public_url=public_url, admin_name=admin_name)
    hub.ensure_admin(admin_user, admin_password)

    app = Flask(__name__, static_folder="static", static_url_path="/static")
    app.secret_key = env_secret_key or db.get_setting("secret_key")
    # 部署在 Render / Nginx 等反向代理后面时，识别 X-Forwarded-Proto / Host，
    # 这样 request.host_url 才会给出正确的 https 地址。
    try:
        from werkzeug.middleware.proxy_fix import ProxyFix

        app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1)
    except Exception:
        pass
    app.config.update(
        SESSION_COOKIE_SAMESITE="Lax",
        SESSION_COOKIE_HTTPONLY=True,
        PERMANENT_SESSION_LIFETIME=timedelta(days=7),
        MAX_CONTENT_LENGTH=1024 * 1024,
        SEND_FILE_MAX_AGE_DEFAULT=0,
    )
    try:
        app.json.ensure_ascii = False
    except Exception:
        pass
    app.extensions["hub"] = hub

    app.register_blueprint(api_bp)
    app.register_blueprint(admin_bp)

    # ------------------------------------------------------------ 错误处理
    @app.errorhandler(HubError)
    def handle_hub_error(e: HubError):
        return jsonify({"ok": False, "error": {"code": e.code, "message": e.message}}), e.status

    def _is_api_path(path: str) -> bool:
        return path.startswith("/api/") or path.startswith("/admin/api/")

    @app.errorhandler(404)
    def handle_404(e):
        if _is_api_path(request.path):
            return jsonify({"ok": False, "error": {"code": "not_found", "message": "接口不存在"}}), 404
        return index()

    @app.errorhandler(405)
    def handle_405(e):
        if _is_api_path(request.path):
            return jsonify({"ok": False, "error": {"code": "method_not_allowed", "message": "请求方法不允许"}}), 405
        return jsonify({"ok": False, "error": {"code": "method_not_allowed", "message": "请求方法不允许"}}), 405

    @app.errorhandler(500)
    def handle_500(e):
        if _is_api_path(request.path):
            return jsonify({"ok": False, "error": {"code": "server_error", "message": "服务器内部错误"}}), 500
        return "服务器内部错误", 500

    # ------------------------------------------------------------ 前端页面
    @app.get("/")
    @app.get("/index.html")
    def index():
        resp = send_from_directory(app.static_folder, "index.html")
        resp.headers["Cache-Control"] = "no-cache"
        return resp

    @app.get("/install.md")
    def install_doc():
        """直接给其他 AI Agent 阅读的接入指南（明文 Markdown）。"""
        resp = send_from_directory(project_root, "install.md", mimetype="text/markdown; charset=utf-8")
        resp.headers["Cache-Control"] = "no-cache"
        return resp

    @app.after_request
    def add_headers(resp):
        resp.headers.setdefault("X-Content-Type-Options", "nosniff")
        resp.headers.setdefault("Referrer-Policy", "same-origin")
        if request.path.startswith("/api/v1/events/stream"):
            # 防止 Render / Nginx 等反代缓冲 SSE 长连接
            resp.headers.setdefault("X-Accel-Buffering", "no")
            resp.headers.setdefault("Cache-Control", "no-cache")
        return resp

    return app
