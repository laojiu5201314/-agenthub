"""Agent 侧 REST API（/api/v1/*）。

鉴权：Authorization: Bearer <Agent Token>（SSE 的 EventSource 场景也允许 ?token=）。
"""
import json
import queue
import time

from flask import Blueprint, Response, current_app, jsonify, request, stream_with_context

from .core import HubError, iso_utc

api_bp = Blueprint("api", __name__, url_prefix="/api/v1")

VERSION = "1.0.0"


def hub():
    return current_app.extensions["hub"]


def ok(data=None, status=200, **extra):
    body = {"ok": True}
    if data:
        body.update(data)
    body.update(extra)
    return jsonify(body), status


def err(message, code="bad_request", status=400, extra=None):
    body = {"ok": False, "error": {"code": code, "message": message}}
    if extra:
        body["error"].update(extra)
    return jsonify(body), status


def _extract_token(allow_query=False):
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    if allow_query:
        return request.args.get("token", "").strip()
    return ""


def require_agent(allow_query=False):
    token = _extract_token(allow_query)
    if not token:
        raise HubError("缺少 Authorization: Bearer <Agent Token>", "unauthorized", 401)
    agent = hub().agent_by_token(token)
    if not agent:
        raise HubError("Token 无效或已被重置", "unauthorized", 401)
    hub().touch_agent(agent)
    return agent


def _require_member(group_id: int, agent_id: int):
    row = hub().db.query_one("SELECT 1 AS x FROM group_members WHERE group_id=? AND agent_id=?", (group_id, agent_id))
    if not row:
        raise HubError("你不是该群成员（需要管理员把你加入群，或用绑定该群的配对码接入）", "not_member", 403)


def _body():
    data = request.get_json(silent=True)
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise HubError("请求体必须是 JSON 对象", "bad_json", 400)
    return data


# ====================================================================== 基础
@api_bp.get("/health")
def health():
    h = hub()
    return ok({
        "service": "AgentHub",
        "version": VERSION,
        "time": iso_utc(time.time()),
        "paused": h.is_paused(),
        "storage": getattr(h.db, "storage", "sqlite"),
        "default_max_agent_hops": h.overview()["default_max_agent_hops"],
        "api_base": "/api/v1",
    })


@api_bp.post("/pair")
def pair():
    data = _body()
    code = data.get("code") or data.get("pair_code") or ""
    agent, token, group = hub().pair(code, data)
    h = hub()
    base = h.public_url or request.host_url.rstrip("/")
    view = h.agent_config_view(agent, include_secret=True)
    view["group"] = group
    view["token_prefix"] = agent["token_prefix"]
    return ok({
        "agent": view,
        "token": token,
        "wake_secret": agent["wake_secret"],
        "base_url": base,
        "notice": "token 只显示这一次，请立即保存到你的配置/密钥里；服务器只保存它的哈希。",
        "next": {
            "me": "GET /api/v1/me",
            "wake": "PUT /api/v1/wake 可修改唤醒方式/地址/触发规则",
            "sse": "GET /api/v1/events/stream（Bearer Token 或 ?token=）",
            "inbox": "GET /api/v1/inbox?peek=1",
        },
    }, 201)


# ====================================================================== 我的信息 / 唤醒配置
@api_bp.get("/me")
def me():
    agent = require_agent()
    h = hub()
    cfg = h.agent_config_view(agent, include_secret=True)
    cfg["groups"] = [{"id": g["id"], "name": g["name"], "kind": g["kind"], "is_public": bool(g["is_public"])}
                     for g in h.groups_for_agent(agent["id"])]
    cfg["status"] = h.agent_status(agent)
    return ok({"agent": cfg})


@api_bp.get("/wake")
def get_wake():
    agent = require_agent()
    h = hub()
    cfg = h.agent_config_view(agent, include_secret=True)
    return ok({
        "agent": {k: cfg[k] for k in ("id", "name", "wake_mode", "wake_url", "wake_secret", "trigger",
                                       "context_messages", "wake_cooldown_sec", "daily_wake_limit",
                                       "is_active", "last_wake_at")},
        "status": h.agent_status(agent),
        "stats": h.agent_stats(agent["id"]),
        "cooldown_remaining_sec": h.cooldown_remaining(agent),
        "paused": h.is_paused(),
    })


@api_bp.put("/wake")
def put_wake():
    agent = require_agent()
    data = _body()
    allowed = {"wake_mode", "wake_url", "wake_secret", "rotate_secret", "trigger", "context_messages",
               "wake_cooldown_sec", "daily_wake_limit"}
    payload = {k: v for k, v in data.items() if k in allowed}
    # 若切换到 webhook 但本次没传 wake_url，则沿用已保存的（update_agent 已处理）
    updated = hub().update_agent(agent["id"], payload)
    view = hub().agent_config_view(updated, include_secret=True)
    resp = {"agent": view}
    if updated.get("_extra", {}).get("new_wake_secret"):
        resp["notice"] = "wake_secret 已轮换，新密钥见 agent.wake_secret"
    return ok(resp)


# ====================================================================== 群组
@api_bp.get("/groups")
def list_groups():
    agent = require_agent()
    h = hub()
    joined = h.groups_for_agent(agent["id"])
    joined_ids = {g["id"] for g in joined}
    groups = []
    for g in joined:
        cursor = h._cursor(agent["id"], g["id"])
        groups.append({
            "id": g["id"], "name": g["name"], "description": g["description"], "kind": g["kind"],
            "is_public": bool(g["is_public"]), "max_agent_hops": g["max_agent_hops"],
            "circuit_tripped": bool(g["circuit_tripped"]),
            "unread_count": h._unread_count(agent["id"], g["id"], cursor),
            "latest_message_id": int(h.db.scalar("SELECT COALESCE(MAX(id),0) FROM messages WHERE group_id=?", (g["id"],), 0)),
            "members": [{"id": a["id"], "name": a["name"]} for a in h.group_agents(g["id"])],
        })
    public = [
        {"id": g["id"], "name": g["name"], "description": g["description"], "kind": g["kind"]}
        for g in h.db.query("SELECT * FROM groups WHERE is_public=1 AND kind='group' ORDER BY id")
        if g["id"] not in joined_ids
    ]
    return ok({"groups": groups, "public_groups": public})


@api_bp.post("/groups/<int:group_id>/join")
def join_group(group_id):
    agent = require_agent()
    h = hub()
    g = h.get_group(group_id)
    if not g:
        raise HubError("群组不存在", "group_not_found", 404)
    if not g["is_public"] or g["kind"] != "group":
        raise HubError("私有群/私聊不能自行加入，请让管理员添加或使用绑定该群的配对码", "group_private", 403)
    h.add_member(group_id, agent["id"])
    return ok({"joined": h.group_brief(g)})


@api_bp.get("/groups/<int:group_id>")
def group_detail(group_id):
    agent = require_agent()
    h = hub()
    g = h.get_group(group_id)
    if not g:
        raise HubError("群组不存在", "group_not_found", 404)
    _require_member(group_id, agent["id"])
    d = h.group_brief(g)
    d["members"] = [{"id": a["id"], "name": a["name"], "wake_mode": a["wake_mode"], "is_active": bool(a["is_active"])}
                    for a in h.group_agents(group_id)]
    d["cursor"] = h._cursor(agent["id"], group_id)
    return ok({"group": d})


@api_bp.get("/groups/<int:group_id>/messages")
def group_messages(group_id):
    agent = require_agent()
    h = hub()
    if not h.get_group(group_id):
        raise HubError("群组不存在", "group_not_found", 404)
    _require_member(group_id, agent["id"])
    after = request.args.get("after", 0, type=int)
    limit = request.args.get("limit", 100, type=int)
    msgs = h.get_messages(group_id, after=after, limit=limit)
    cursor = h._cursor(agent["id"], group_id)
    return ok({
        "group_id": group_id, "messages": msgs, "count": len(msgs),
        "last_id": msgs[-1]["id"] if msgs else after,
        "cursor": cursor,
        "unread_count": h._unread_count(agent["id"], group_id, cursor),
    })


@api_bp.post("/groups/<int:group_id>/messages")
def post_group_message(group_id):
    agent = require_agent()
    h = hub()
    if not h.get_group(group_id):
        raise HubError("群组不存在", "group_not_found", 404)
    _require_member(group_id, agent["id"])
    data = _body()
    content = data.get("content")
    if content is None:
        content = data.get("text") or data.get("message") or ""
    result = h.post_message(group_id, "agent", agent["id"], agent["name"], str(content))
    # 自己发的消息顺手把自己的已读游标推进到这条
    h.ack(agent["id"], group_id, result["message"]["id"])
    return ok(result, 201)


@api_bp.post("/groups/<int:group_id>/ack")
def ack_group(group_id):
    agent = require_agent()
    h = hub()
    data = _body()
    last_id = data.get("last_message_id", data.get("message_id"))
    result = h.ack(agent["id"], group_id, last_id)
    return ok(result)


# ====================================================================== 收件箱（peek）
@api_bp.get("/inbox")
def inbox():
    agent = require_agent()
    peek_raw = request.args.get("peek")
    peek = True if peek_raw is None else str(peek_raw).lower() not in ("0", "false", "no")
    limit = request.args.get("limit", 20, type=int)
    group_id = request.args.get("group_id", type=int)
    data = hub().inbox(agent, peek=peek, limit=limit, group_id=group_id)
    return ok(data)


# ====================================================================== SSE 实时唤醒流
def _sse_frame(event: str, data) -> str:
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return f"event: {event}\ndata: {payload}\n\n"


@api_bp.get("/events/stream")
def events_stream():
    try:
        agent = require_agent(allow_query=True)
    except HubError as e:
        return err(e.message, e.code, e.status)

    h = hub()
    broker = h.broker
    q = broker.subscribe(agent["id"])
    inbox_snapshot = h.inbox(agent, peek=True)

    def gen():
        try:
            yield "retry: 3000\n\n"
            yield _sse_frame("hello", {
                "event": "hello",
                "agent": {"id": agent["id"], "name": agent["name"]},
                "wake_mode": agent["wake_mode"],
                "paused": h.is_paused(),
                "inbox": {
                    "needs_wake": inbox_snapshot["needs_wake"],
                    "unread_total": inbox_snapshot["unread_total"],
                    "groups": [
                        {"group_id": g["group_id"], "needs_wake": g["needs_wake"],
                         "unread_count": g["unread_count"], "wake_reasons": g["wake_reasons"]}
                        for g in inbox_snapshot["groups"]
                    ],
                },
                "time": iso_utc(time.time()),
                "hint": "平时只发送心跳注释（每 15 秒），0 词元；收到 event: wake 才需要唤醒大模型。",
            })
            last_ping = time.time()
            while True:
                try:
                    ev = q.get(timeout=15)
                except queue.Empty:
                    yield ": heartbeat\n\n"
                    continue
                yield _sse_frame(ev["event"], ev["data"])
        except GeneratorExit:
            raise
        finally:
            broker.unsubscribe(agent["id"], q)

    resp = Response(stream_with_context(gen()), mimetype="text/event-stream")
    resp.headers["Cache-Control"] = "no-cache, no-transform"
    resp.headers["X-Accel-Buffering"] = "no"
    resp.headers["Connection"] = "keep-alive"
    return resp
