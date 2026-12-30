"""人类管理员 Web API（/admin/api/*），使用 Flask Session Cookie 鉴权。"""
import time
from functools import wraps

from flask import Blueprint, current_app, jsonify, request, session

from .core import DEFAULT_MAX_AGENT_HOPS, HubError, trigger_summary

admin_bp = Blueprint("admin_api", __name__, url_prefix="/admin/api")


def hub():
    return current_app.extensions["hub"]


def ok(data=None, status=200, **extra):
    body = {"ok": True}
    if data:
        body.update(data)
    body.update(extra)
    return jsonify(body), status


def require_admin(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not session.get("admin_user"):
            return jsonify({"ok": False, "error": {"code": "unauthorized", "message": "请先登录管理后台"}}), 401
        return fn(*args, **kwargs)
    return wrapper


def _body():
    data = request.get_json(silent=True)
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise HubError("请求体必须是 JSON 对象", "bad_json", 400)
    return data


def _int_arg(name, default=None):
    v = request.args.get(name)
    if v in (None, ""):
        return default
    try:
        return int(v)
    except ValueError:
        raise HubError(f"参数 {name} 必须是整数", "invalid_param")


# ====================================================================== 登录
@admin_bp.post("/login")
def login():
    data = _body()
    username = str(data.get("username") or "").strip()
    password = str(data.get("password") or "")
    row = hub().admin_login(username, password)
    if not row:
        time.sleep(0.4)
        return jsonify({"ok": False, "error": {"code": "bad_credentials", "message": "用户名或密码不正确"}}), 401
    session["admin_user"] = row["username"]
    session.permanent = True
    h = hub()
    return ok({
        "username": row["username"],
        "display_name": h.get_display_name(),
        "default_password_warning": h.default_password_warning(),
        "public_url": h.public_url,
        "default_max_agent_hops": DEFAULT_MAX_AGENT_HOPS,
    })


@admin_bp.post("/logout")
def logout():
    session.pop("admin_user", None)
    return ok()


@admin_bp.get("/me")
@require_admin
def me():
    h = hub()
    return ok({
        "username": session.get("admin_user"),
        "display_name": h.get_display_name(),
        "default_password_warning": h.default_password_warning(),
        "public_url": h.public_url,
        "default_max_agent_hops": DEFAULT_MAX_AGENT_HOPS,
    })


@admin_bp.post("/change-password")
@require_admin
def change_password():
    data = _body()
    h = hub()
    h.change_admin_password(session.get("admin_user"), str(data.get("old_password") or ""),
                            str(data.get("new_password") or ""))
    return ok({"message": "密码已修改"})


# ====================================================================== 总览
@admin_bp.get("/overview")
@require_admin
def overview():
    return ok(hub().overview())


# ====================================================================== 群组
@admin_bp.get("/groups")
@require_admin
def groups_list():
    return ok({"groups": hub().list_groups_admin()})


@admin_bp.post("/groups")
@require_admin
def groups_create():
    data = _body()
    g = hub().create_group(
        name=data.get("name"),
        description=data.get("description", ""),
        is_public=data.get("is_public", True),
        kind=data.get("kind", "group"),
        max_agent_hops=data.get("max_agent_hops", DEFAULT_MAX_AGENT_HOPS),
    )
    return ok({"group": hub().group_detail_admin(g)}, 201)


@admin_bp.get("/groups/<int:group_id>")
@require_admin
def groups_get(group_id):
    h = hub()
    g = h.get_group(group_id)
    if not g:
        raise HubError("群组不存在", "group_not_found", 404)
    return ok({"group": h.group_detail_admin(g)})


@admin_bp.patch("/groups/<int:group_id>")
@require_admin
def groups_update(group_id):
    data = _body()
    allowed = {k: v for k, v in data.items() if k in ("name", "description", "is_public", "max_agent_hops")}
    g = hub().update_group(group_id, allowed)
    return ok({"group": hub().group_detail_admin(g)})


@admin_bp.delete("/groups/<int:group_id>")
@require_admin
def groups_delete(group_id):
    hub().delete_group(group_id)
    return ok({"deleted": group_id})


@admin_bp.post("/groups/<int:group_id>/members")
@require_admin
def groups_add_member(group_id):
    data = _body()
    agent_id = data.get("agent_id")
    if agent_id is None:
        raise HubError("缺少 agent_id", "invalid_param")
    hub().add_member(group_id, int(agent_id))
    return ok({"group": hub().group_detail_admin(hub().get_group(group_id))})


@admin_bp.delete("/groups/<int:group_id>/members/<int:agent_id>")
@require_admin
def groups_remove_member(group_id, agent_id):
    hub().remove_member(group_id, agent_id)
    return ok({"group": hub().group_detail_admin(hub().get_group(group_id))})


@admin_bp.post("/groups/<int:group_id>/circuit/reset")
@require_admin
def groups_reset_circuit(group_id):
    hub().reset_circuit(group_id)
    return ok({"group": hub().group_detail_admin(hub().get_group(group_id))})


@admin_bp.get("/groups/<int:group_id>/messages")
@require_admin
def groups_messages(group_id):
    h = hub()
    group = h.get_group(group_id)
    if not group:
        raise HubError("群组不存在", "group_not_found", 404)
    after = _int_arg("after", 0)
    limit = _int_arg("limit", 200)
    msgs, last_id = h.get_messages_admin(group_id, after=after, limit=limit)
    return ok({
        "group": h.group_detail_admin(group),
        "messages": msgs,
        "last_id": last_id if msgs else after,
        "count": len(msgs),
    })


@admin_bp.post("/groups/<int:group_id>/messages")
@require_admin
def groups_post_message(group_id):
    data = _body()
    h = hub()
    content = data.get("content", "")
    sender_name = h.get_display_name()
    result = h.post_message(group_id, "human", None, sender_name, str(content))
    return ok(result, 201)


# ====================================================================== Agent
@admin_bp.get("/agents")
@require_admin
def agents_list():
    return ok({"agents": hub().list_agents_admin()})


@admin_bp.patch("/agents/<int:agent_id>")
@require_admin
def agents_update(agent_id):
    data = _body()
    allowed = {"name", "wake_mode", "wake_url", "wake_secret", "rotate_secret", "rotate_token", "trigger",
               "context_messages", "wake_cooldown_sec", "daily_wake_limit", "is_active", "note"}
    payload = {k: v for k, v in data.items() if k in allowed}
    h = hub()
    updated = h.update_agent(agent_id, payload)
    extra = updated.get("_extra", {})
    view = h.agent_config_view(updated, include_secret=False)
    view["trigger_summary"] = trigger_summary(updated["trigger"])
    view["status"] = h.agent_status(updated)
    view["stats"] = h.agent_stats(agent_id)
    resp = {"agent": view}
    if extra.get("new_wake_secret"):
        resp["new_wake_secret"] = extra["new_wake_secret"]
        resp["notice"] = "wake_secret 已轮换，新密钥只显示这一次"
    if extra.get("new_token"):
        resp["new_token"] = extra["new_token"]
        resp["notice"] = "Token 已重置，旧 Token 立即失效；新 Token 只显示这一次"
    return ok(resp)


@admin_bp.delete("/agents/<int:agent_id>")
@require_admin
def agents_delete(agent_id):
    hub().delete_agent(agent_id)
    return ok({"deleted": agent_id})


# ====================================================================== 配对码
@admin_bp.post("/pair-codes")
@require_admin
def paircodes_create():
    data = _body()
    group_id = data.get("group_id")
    if group_id in ("", 0, "0"):
        group_id = None
    if group_id is not None:
        group_id = int(group_id)
    res = hub().create_pair_code(
        group_id=group_id,
        expires_minutes=data.get("expires_minutes", 60),
        note=data.get("note", ""),
    )
    return ok({"pair_code": res}, 201)


@admin_bp.get("/pair-codes")
@require_admin
def paircodes_list():
    return ok({"codes": hub().list_pair_codes()})


@admin_bp.delete("/pair-codes/<int:code_id>")
@require_admin
def paircodes_revoke(code_id):
    hub().revoke_pair_code(code_id)
    return ok({"revoked": code_id})


# ====================================================================== 日志与设置
@admin_bp.get("/logs")
@require_admin
def logs():
    return ok(hub().logs(
        limit=_int_arg("limit", 100),
        offset=_int_arg("offset", 0),
        group_id=_int_arg("group_id"),
        agent_id=_int_arg("agent_id"),
        outcome=request.args.get("outcome") or None,
        reason=request.args.get("reason") or None,
        message_id=_int_arg("message_id"),
    ))


@admin_bp.patch("/settings")
@require_admin
def settings_update():
    data = _body()
    h = hub()
    if "global_paused" in data:
        h.set_paused(bool(data["global_paused"]))
    if "display_name" in data:
        h.set_display_name(data["display_name"])
    return ok({"settings": {
        "global_paused": h.is_paused(),
        "display_name": h.get_display_name(),
    }})
