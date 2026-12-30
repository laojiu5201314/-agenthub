"""AgentHub 核心业务逻辑：配对、群组、消息、唤醒判定、投递、熔断、日志与统计。

零词元待机原理：
- 服务端本身不调用任何大模型。
- 一条消息进来，只有「命中某个 Agent 的触发规则」（被 @、@all、私聊、关键词、全部消息）
  并且通过 熔断 / 急停 / 冷却 / 每日上限 全部守卫后，才会向该 Agent 投递一个唤醒事件
  （Webhook POST / SSE 长连接 / peek 收件箱标记）。
- 其余消息只写进 SQLite 并记一条「被拦截（not_mentioned 等）」日志，不产生任何模型调用。
"""
import json
import queue
import re
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from .bus import Broker
from .db import Database
from .security import (
    generate_pair_code,
    hash_password,
    new_token,
    new_wake_secret,
    normalize_pair_code,
    pair_code_hash,
    sha256_hex,
    sign_body,
    valid_agent_name,
    valid_http_url,
    verify_password,
)

# 产品默认：新建群组连续 Agent 互 @ 最大 1000 轮；可在群设置中自由修改
DEFAULT_MAX_AGENT_HOPS = 1000

DEFAULT_TRIGGER = {
    "mention": True,      # 被 @ 时唤醒
    "broadcast": True,    # @all 时唤醒
    "direct": True,       # 私聊（direct 群）里的消息唤醒
    "keywords": [],       # 关键词列表（包含即唤醒）
    "all_messages": False,  # 全部消息都唤醒（不推荐，会烧词元）
}

WAKE_MODES = ("webhook", "sse", "peek")

MENTION_RE = re.compile(r"(?<![A-Za-z0-9_.])@([A-Za-z0-9_\-\u4e00-\u9fff]{1,40})")
BROADCAST_WORDS = {"all", "所有人", "全体"}

REASON_TEXT = {
    "mention": "被 @ 提及",
    "broadcast": "@all 广播",
    "keyword": "命中关键词",
    "direct": "私聊消息",
    "all_messages": "全部消息触发",
    "not_mentioned": "未被提及（普通消息不唤醒）",
    "cooldown": "唤醒冷却中",
    "daily_limit": "已达每日唤醒上限",
    "hop_limit": "防死循环熔断（连续 Agent 轮次超限）",
    "paused": "全局急停已开启",
    "agent_disabled": "Agent 已停用",
    "no_wake_url": "未配置 Webhook 地址",
    "not_connected": "SSE 未连接",
}

ESTIMATE_KEY = "estimate_tokens_per_wake"
DEFAULT_ESTIMATE_TOKENS = 1500


class HubError(Exception):
    def __init__(self, message: str, code: str = "bad_request", status: int = 400):
        super().__init__(message)
        self.message = message
        self.code = code
        self.status = status


def iso_utc(ts: float) -> str:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def local_day_start(now: float = None) -> float:
    dt = datetime.fromtimestamp(now if now is not None else time.time()).astimezone()
    start = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    return start.timestamp()


def _as_int(value, name, lo, hi, default=None):
    if value is None:
        return default
    try:
        v = int(value)
    except (TypeError, ValueError):
        raise HubError(f"{name} 必须是整数", "invalid_param")
    if v < lo or v > hi:
        raise HubError(f"{name} 取值范围 {lo}~{hi}", "invalid_param")
    return v


def normalize_trigger(data, base=None) -> dict:
    t = dict(DEFAULT_TRIGGER)
    if base:
        t.update(base)
    if not isinstance(data, dict):
        return t
    for k in ("mention", "broadcast", "direct", "all_messages"):
        if k in data:
            t[k] = bool(data[k])
    if "keywords" in data:
        kws = data["keywords"]
        if isinstance(kws, str):
            kws = re.split(r"[,，\n]", kws)
        if not isinstance(kws, (list, tuple)):
            raise HubError("keywords 应为字符串数组", "invalid_param")
        cleaned = []
        for x in kws:
            s = str(x).strip()
            if s and s not in cleaned:
                cleaned.append(s[:40])
        t["keywords"] = cleaned[:20]
    return t


def trigger_summary(trigger: dict) -> str:
    parts = []
    if trigger.get("mention"):
        parts.append("@我")
    if trigger.get("broadcast"):
        parts.append("@all")
    if trigger.get("direct"):
        parts.append("私聊")
    if trigger.get("keywords"):
        parts.append("关键词:" + ",".join(trigger["keywords"]))
    if trigger.get("all_messages"):
        parts.append("全部消息")
    return " / ".join(parts) if parts else "仅手动"


class Hub:
    def __init__(self, db: Database, broker: Broker = None, public_url: str = "", admin_name: str = "管理员"):
        self.db = db
        self.broker = broker or Broker()
        self.public_url = (public_url or "").rstrip("/")
        self.admin_name = admin_name
        self._init_settings()

    # ================================================================== 初始化与设置
    def _init_settings(self):
        if not self.db.get_setting("secret_key"):
            self.db.set_setting("secret_key", new_token().replace("ah_", "") + new_token())
        if self.db.get_setting("global_paused") is None:
            self.db.set_setting("global_paused", "0")
        if self.db.get_setting(ESTIMATE_KEY) is None:
            self.db.set_setting(ESTIMATE_KEY, str(DEFAULT_ESTIMATE_TOKENS))

    def ensure_admin(self, username: str, password: str):
        import os

        if self.db.scalar("SELECT COUNT(*) FROM admin_users", default=0) == 0:
            pw_hash, salt = hash_password(password)
            self.db.execute(
                "INSERT INTO admin_users (username, password_hash, salt, created_at) VALUES (?,?,?,?)",
                (username, pw_hash, salt, time.time()),
            )
            if os.environ.get("AGENTHUB_ADMIN_PASSWORD"):
                self.db.set_setting("admin_password_is_default", "0")
            else:
                self.db.set_setting("admin_password_is_default", "1")

    def admin_login(self, username: str, password: str):
        row = self.db.query_one("SELECT * FROM admin_users WHERE username=?", (username,))
        if not row or not verify_password(password, row["password_hash"], row["salt"]):
            return None
        return row

    def change_admin_password(self, username: str, old_password: str, new_password: str):
        row = self.admin_login(username, old_password)
        if not row:
            raise HubError("原密码不正确", "wrong_password", 400)
        if not new_password or len(new_password) < 6:
            raise HubError("新密码至少 6 位", "weak_password", 400)
        pw_hash, salt = hash_password(new_password)
        self.db.execute(
            "UPDATE admin_users SET password_hash=?, salt=? WHERE id=?",
            (pw_hash, salt, row["id"]),
        )
        self.db.set_setting("admin_password_is_default", "0")

    def default_password_warning(self) -> bool:
        return self.db.get_setting("admin_password_is_default", "0") == "1"

    def is_paused(self) -> bool:
        return self.db.get_setting("global_paused", "0") == "1"

    def set_paused(self, paused: bool):
        self.db.set_setting("global_paused", "1" if paused else "0")

    def estimate_tokens(self) -> int:
        try:
            return int(self.db.get_setting(ESTIMATE_KEY, str(DEFAULT_ESTIMATE_TOKENS)))
        except ValueError:
            return DEFAULT_ESTIMATE_TOKENS

    def get_display_name(self) -> str:
        return self.db.get_setting("admin_display_name", self.admin_name)

    def set_display_name(self, name: str):
        name = (name or "").strip()[:32]
        if not name:
            raise HubError("显示名称不能为空", "invalid_param")
        self.db.set_setting("admin_display_name", name)

    # ================================================================== 群组
    def _group_row(self, group_id: int):
        row = self.db.query_one("SELECT * FROM groups WHERE id=?", (group_id,))
        if not row:
            raise HubError("群组不存在", "group_not_found", 404)
        return row

    def get_group(self, group_id: int):
        return self.db.query_one("SELECT * FROM groups WHERE id=?", (group_id,))

    def create_group(self, name, description="", is_public=True, kind="group", max_agent_hops=DEFAULT_MAX_AGENT_HOPS):
        name = (name or "").strip()
        if not name:
            raise HubError("群组名称不能为空", "invalid_param")
        if len(name) > 64:
            raise HubError("群组名称过长（上限 64 字符）", "invalid_param")
        if kind not in ("group", "direct"):
            raise HubError("kind 只能是 group 或 direct", "invalid_param")
        hops = _as_int(max_agent_hops, "max_agent_hops", 0, 1000, DEFAULT_MAX_AGENT_HOPS)
        gid = self.db.execute(
            "INSERT INTO groups (name, description, is_public, kind, max_agent_hops, created_at) VALUES (?,?,?,?,?,?)",
            (name, (description or "").strip()[:500], 1 if is_public else 0, kind, hops, time.time()),
        )
        return self.get_group(gid)

    def update_group(self, group_id: int, data: dict):
        self._group_row(group_id)
        sets, params = [], []
        if "name" in data:
            name = (data["name"] or "").strip()
            if not name or len(name) > 64:
                raise HubError("群组名称需为 1~64 字符", "invalid_param")
            sets.append("name=?"); params.append(name)
        if "description" in data:
            sets.append("description=?"); params.append((data["description"] or "").strip()[:500])
        if "is_public" in data:
            sets.append("is_public=?"); params.append(1 if data["is_public"] else 0)
        if "max_agent_hops" in data:
            hops = _as_int(data["max_agent_hops"], "max_agent_hops", 0, 1000)
            sets.append("max_agent_hops=?"); params.append(hops)
        if sets:
            params.append(group_id)
            self.db.execute(f"UPDATE groups SET {', '.join(sets)} WHERE id=?", params)
        return self.get_group(group_id)

    def delete_group(self, group_id: int):
        self._group_row(group_id)
        with self.db._write_lock:
            self.db.execute("DELETE FROM messages WHERE group_id=?", (group_id,))
            self.db.execute("DELETE FROM group_members WHERE group_id=?", (group_id,))
            self.db.execute("DELETE FROM cursors WHERE group_id=?", (group_id,))
            self.db.execute("UPDATE pair_codes SET revoked=1 WHERE group_id=? AND used_at IS NULL", (group_id,))
            self.db.execute("DELETE FROM groups WHERE id=?", (group_id,))

    def add_member(self, group_id: int, agent_id: int):
        self._group_row(group_id)
        if not self.db.query_one("SELECT id FROM agents WHERE id=?", (agent_id,)):
            raise HubError("Agent 不存在", "agent_not_found", 404)
        self.db.execute(
            "INSERT OR IGNORE INTO group_members (group_id, agent_id, joined_at) VALUES (?,?,?)",
            (group_id, agent_id, time.time()),
        )

    def remove_member(self, group_id: int, agent_id: int):
        self._group_row(group_id)
        self.db.execute("DELETE FROM group_members WHERE group_id=? AND agent_id=?", (group_id, agent_id))
        self.db.execute("DELETE FROM cursors WHERE group_id=? AND agent_id=?", (group_id, agent_id))

    def group_agents(self, group_id: int):
        rows = self.db.query(
            "SELECT a.* FROM agents a JOIN group_members m ON m.agent_id=a.id WHERE m.group_id=? ORDER BY a.id",
            (group_id,),
        )
        return [self._agent_from_row(r) for r in rows]

    def groups_for_agent(self, agent_id: int):
        return self.db.query(
            "SELECT g.* FROM groups g JOIN group_members m ON m.group_id=g.id WHERE m.agent_id=? ORDER BY g.id",
            (agent_id,),
        )

    def reset_circuit(self, group_id: int):
        self._group_row(group_id)
        self.db.execute("UPDATE groups SET circuit_tripped=0, circuit_tripped_at=NULL WHERE id=?", (group_id,))

    def _agent_streak(self, group_id: int) -> int:
        """自最后一条人类消息以来，连续 Agent 消息的条数（即连续 Agent 轮次）。"""
        last_human = self.db.scalar(
            "SELECT COALESCE(MAX(id), 0) FROM messages WHERE group_id=? AND sender_type='human'", (group_id,), 0
        )
        return int(self.db.scalar(
            "SELECT COUNT(*) FROM messages WHERE group_id=? AND sender_type='agent' AND id>?",
            (group_id, last_human), 0,
        ))

    # ================================================================== Agent
    def _agent_from_row(self, row):
        if not row:
            return None
        a = dict(row)
        try:
            trig = json.loads(a.get("trigger_json") or "{}")
        except ValueError:
            trig = {}
        a["trigger"] = normalize_trigger(trig)
        return a

    def get_agent(self, agent_id: int):
        return self._agent_from_row(self.db.query_one("SELECT * FROM agents WHERE id=?", (agent_id,)))

    def agent_by_token(self, token: str):
        if not token:
            return None
        row = self.db.query_one("SELECT * FROM agents WHERE token_hash=?", (sha256_hex(token),))
        if not row:
            return None
        return self._agent_from_row(row)

    def _validate_name_free(self, name: str, exclude_id: int = None):
        if not valid_agent_name(name):
            raise HubError("Agent 名称只能用 1~32 位字母/数字/下划线/连字符/中文，且不能是 all 等保留词", "invalid_name")
        row = self.db.query_one("SELECT id FROM agents WHERE lower(name)=lower(?)", (name,))
        if row and row["id"] != exclude_id:
            raise HubError(f"名称 {name} 已被占用", "name_taken")

    def _validate_wake_settings(self, mode: str, wake_url: str):
        if mode not in WAKE_MODES:
            raise HubError("wake_mode 只能是 webhook、sse 或 peek", "invalid_param")
        if mode == "webhook" and not valid_http_url(wake_url):
            raise HubError("webhook 模式需要提供 http(s):// 开头的 wake_url", "invalid_wake_url")

    def create_agent(self, name, wake_mode="peek", wake_url="", wake_secret=None, trigger=None,
                     context_messages=8, wake_cooldown_sec=30, daily_wake_limit=1000, note=""):
        name = (name or "").strip()
        self._validate_name_free(name)
        mode = wake_mode or "peek"
        wake_url = (wake_url or "").strip()
        self._validate_wake_settings(mode, wake_url)
        token = new_token()
        secret = (wake_secret or "").strip() or new_wake_secret()
        if len(secret) < 16:
            raise HubError("wake_secret 至少 16 个字符（或留空由系统生成）", "invalid_param")
        trig = normalize_trigger(trigger or {})
        ctx = _as_int(context_messages, "context_messages", 0, 50, 8)
        cd = _as_int(wake_cooldown_sec, "wake_cooldown_sec", 0, 86400, 30)
        limit = _as_int(daily_wake_limit, "daily_wake_limit", 0, 100000, 1000)
        now = time.time()
        aid = self.db.execute(
            "INSERT INTO agents (name, token_hash, token_prefix, wake_mode, wake_url, wake_secret, trigger_json, "
            "context_messages, wake_cooldown_sec, daily_wake_limit, is_active, note, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,1,?,?)",
            (name, sha256_hex(token), token[:11] + "…", mode, wake_url, secret, json.dumps(trig, ensure_ascii=False),
             ctx, cd, limit, (note or "")[:200], now),
        )
        return self.get_agent(aid), token

    def update_agent(self, agent_id: int, data: dict):
        agent = self.get_agent(agent_id)
        if not agent:
            raise HubError("Agent 不存在", "agent_not_found", 404)
        sets, params = [], []
        result_extra = {}

        if "name" in data:
            name = (data["name"] or "").strip()
            self._validate_name_free(name, exclude_id=agent_id)
            sets.append("name=?"); params.append(name)

        new_mode = data.get("wake_mode", agent["wake_mode"])
        new_url = data.get("wake_url", agent["wake_url"])
        new_url = (new_url or "").strip()
        self._validate_wake_settings(new_mode, new_url)
        if "wake_mode" in data:
            sets.append("wake_mode=?"); params.append(new_mode)
        if "wake_url" in data:
            sets.append("wake_url=?"); params.append(new_url)

        if data.get("rotate_secret"):
            secret = new_wake_secret()
            sets.append("wake_secret=?"); params.append(secret)
            result_extra["new_wake_secret"] = secret
        elif data.get("wake_secret"):
            secret = str(data["wake_secret"]).strip()
            if len(secret) < 16:
                raise HubError("wake_secret 至少 16 个字符", "invalid_param")
            sets.append("wake_secret=?"); params.append(secret)

        if data.get("rotate_token"):
            token = new_token()
            sets.append("token_hash=?"); params.append(sha256_hex(token))
            sets.append("token_prefix=?"); params.append(token[:11] + "…")
            result_extra["new_token"] = token

        if "trigger" in data:
            trig = normalize_trigger(data["trigger"], base=agent["trigger"])
            sets.append("trigger_json=?"); params.append(json.dumps(trig, ensure_ascii=False))
        if "context_messages" in data:
            sets.append("context_messages=?"); params.append(_as_int(data["context_messages"], "context_messages", 0, 50))
        if "wake_cooldown_sec" in data:
            sets.append("wake_cooldown_sec=?"); params.append(_as_int(data["wake_cooldown_sec"], "wake_cooldown_sec", 0, 86400))
        if "daily_wake_limit" in data:
            sets.append("daily_wake_limit=?"); params.append(_as_int(data["daily_wake_limit"], "daily_wake_limit", 0, 100000))
        if "is_active" in data:
            sets.append("is_active=?"); params.append(1 if data["is_active"] else 0)
        if "note" in data:
            sets.append("note=?"); params.append((data["note"] or "")[:200])

        if sets:
            params.append(agent_id)
            self.db.execute(f"UPDATE agents SET {', '.join(sets)} WHERE id=?", params)
        agent = self.get_agent(agent_id)
        agent["_extra"] = result_extra
        return agent

    def delete_agent(self, agent_id: int):
        if not self.get_agent(agent_id):
            raise HubError("Agent 不存在", "agent_not_found", 404)
        with self.db._write_lock:
            self.db.execute("DELETE FROM group_members WHERE agent_id=?", (agent_id,))
            self.db.execute("DELETE FROM cursors WHERE agent_id=?", (agent_id,))
            self.db.execute("DELETE FROM agents WHERE id=?", (agent_id,))

    def agent_config_view(self, agent: dict, include_secret=False) -> dict:
        cfg = {
            "id": agent["id"],
            "name": agent["name"],
            "token_prefix": agent["token_prefix"],
            "wake_mode": agent["wake_mode"],
            "wake_url": agent["wake_url"],
            "trigger": agent["trigger"],
            "context_messages": agent["context_messages"],
            "wake_cooldown_sec": agent["wake_cooldown_sec"],
            "daily_wake_limit": agent["daily_wake_limit"],
            "is_active": bool(agent["is_active"]),
            "note": agent["note"],
            "created_at": agent["created_at"],
            "last_seen_at": agent["last_seen_at"],
            "last_wake_at": agent["last_wake_at"],
        }
        if include_secret:
            cfg["wake_secret"] = agent["wake_secret"]
        else:
            sec = agent["wake_secret"]
            cfg["wake_secret_masked"] = sec[:8] + "…" + sec[-4:] if len(sec) > 14 else "…"
        return cfg

    def agent_status(self, agent: dict) -> dict:
        conns = self.broker.connected(agent["id"])
        mode = agent["wake_mode"]
        if not agent["is_active"]:
            return {"code": "disabled", "label": "已停用", "online": False, "sse_connections": conns}
        if mode == "sse":
            if conns > 0:
                return {"code": "online_sse", "label": "在线 · SSE 长连接", "online": True, "sse_connections": conns}
            return {"code": "offline_sse", "label": "离线 · 等待 SSE 连接", "online": False, "sse_connections": 0}
        if mode == "webhook":
            last_ok = self.db.query_one(
                "SELECT ts FROM wake_logs WHERE agent_id=? AND channel='webhook' AND outcome='delivered' ORDER BY id DESC LIMIT 1",
                (agent["id"],),
            )
            if last_ok and time.time() - last_ok["ts"] < 600:
                return {"code": "online_webhook", "label": "在线 · Webhook 待命", "online": True, "sse_connections": conns}
            return {"code": "idle_webhook", "label": "休眠待命 · Webhook", "online": False, "sse_connections": conns}
        return {"code": "peek", "label": "休眠 · 静默轮询 (peek)", "online": False, "sse_connections": conns}

    def agent_stats(self, agent_id: int) -> dict:
        day = local_day_start()
        today_wakes = int(self.db.scalar(
            "SELECT COUNT(*) FROM wake_logs WHERE agent_id=? AND ts>=? AND outcome IN ('delivered','failed','queued','pending')",
            (agent_id, day), 0))
        today_suppressed = int(self.db.scalar(
            "SELECT COUNT(*) FROM wake_logs WHERE agent_id=? AND ts>=? AND outcome='suppressed'",
            (agent_id, day), 0))
        total_wakes = int(self.db.scalar(
            "SELECT COUNT(*) FROM wake_logs WHERE agent_id=? AND outcome IN ('delivered','failed','queued','pending')",
            (agent_id,), 0))
        total_suppressed = int(self.db.scalar(
            "SELECT COUNT(*) FROM wake_logs WHERE agent_id=? AND outcome='suppressed'", (agent_id,), 0))
        est = self.estimate_tokens()
        return {
            "today_wakes": today_wakes,
            "today_suppressed": today_suppressed,
            "total_wakes": total_wakes,
            "total_suppressed": total_suppressed,
            "estimated_tokens_saved": total_suppressed * est,
        }

    def cooldown_remaining(self, agent: dict) -> int:
        last = self.db.query_one(
            "SELECT ts FROM wake_logs WHERE agent_id=? AND outcome IN ('delivered','failed','queued','pending') ORDER BY id DESC LIMIT 1",
            (agent["id"],),
        )
        if not last:
            return 0
        remain = last["ts"] + agent["wake_cooldown_sec"] - time.time()
        return max(0, int(remain + 0.999))

    # ================================================================== 配对码
    def create_pair_code(self, group_id=None, expires_minutes=60, note=""):
        if group_id is not None:
            self._group_row(group_id)
        minutes = _as_int(expires_minutes, "expires_minutes", 1, 60 * 24 * 30, 60)
        code = generate_pair_code()
        now = time.time()
        cid = self.db.execute(
            "INSERT INTO pair_codes (code_hash, code_hint, group_id, note, expires_at, created_at) VALUES (?,?,?,?,?,?)",
            (pair_code_hash(code), code[:4] + "-••••", group_id, (note or "")[:100], now + minutes * 60, now),
        )
        return {"id": cid, "code": code, "expires_at": now + minutes * 60, "expires_minutes": minutes,
                "group_id": group_id, "note": note or ""}

    def list_pair_codes(self, limit=100):
        rows = self.db.query(
            "SELECT p.*, g.name AS group_name, a.name AS used_by_agent_name FROM pair_codes p "
            "LEFT JOIN groups g ON g.id=p.group_id LEFT JOIN agents a ON a.id=p.used_by_agent_id "
            "ORDER BY p.id DESC LIMIT ?", (limit,))
        now = time.time()
        out = []
        for r in rows:
            if r["revoked"]:
                status = "revoked"
            elif r["used_at"]:
                status = "used"
            elif r["expires_at"] < now:
                status = "expired"
            else:
                status = "active"
            out.append({
                "id": r["id"], "code_hint": r["code_hint"], "group_id": r["group_id"], "group_name": r["group_name"],
                "note": r["note"], "expires_at": r["expires_at"], "created_at": r["created_at"],
                "used_at": r["used_at"], "used_by_agent_id": r["used_by_agent_id"],
                "used_by_agent_name": r["used_by_agent_name"], "revoked": bool(r["revoked"]), "status": status,
            })
        return out

    def revoke_pair_code(self, code_id: int):
        self.db.execute("UPDATE pair_codes SET revoked=1 WHERE id=?", (code_id,))

    def pair(self, code: str, payload: dict):
        normalized = normalize_pair_code(code)
        if not normalized:
            raise HubError("配对码格式不正确（应为 XXXX-XXXX）", "invalid_code")
        row = self.db.query_one("SELECT * FROM pair_codes WHERE code_hash=?", (pair_code_hash(normalized),))
        if not row:
            raise HubError("配对码无效或不存在", "invalid_code")
        if row["revoked"]:
            raise HubError("配对码已被管理员撤销", "code_revoked")
        if row["used_at"]:
            raise HubError("配对码已被使用过（一次性配对码）", "code_used")
        if row["expires_at"] < time.time():
            raise HubError("配对码已过期，请让管理员重新生成", "code_expired")

        name = str(payload.get("name") or "").strip()
        mode = str(payload.get("wake_mode") or "peek").strip()
        wake_url = str(payload.get("wake_url") or "").strip()
        self._validate_name_free(name)
        self._validate_wake_settings(mode, wake_url)

        # 原子地占用配对码，防止并发重复使用
        _, changed = self.db.run(
            "UPDATE pair_codes SET used_at=? WHERE id=? AND used_at IS NULL AND revoked=0",
            (time.time(), row["id"]),
        )
        if changed != 1:
            raise HubError("配对码已被使用过（一次性配对码）", "code_used")

        try:
            agent, token = self.create_agent(
                name=name, wake_mode=mode, wake_url=wake_url, wake_secret=payload.get("wake_secret"),
                trigger=payload.get("trigger"), context_messages=payload.get("context_messages", 8),
                wake_cooldown_sec=payload.get("wake_cooldown_sec", 30),
                daily_wake_limit=payload.get("daily_wake_limit", 1000), note=payload.get("note", ""),
            )
        except HubError:
            # 创建失败则归还配对码
            self.db.execute("UPDATE pair_codes SET used_at=NULL WHERE id=?", (row["id"],))
            raise
        self.db.execute("UPDATE pair_codes SET used_by_agent_id=? WHERE id=?", (agent["id"], row["id"]))
        group = None
        if row["group_id"]:
            g = self.get_group(row["group_id"])
            if g:
                self.add_member(g["id"], agent["id"])
                group = {"id": g["id"], "name": g["name"], "kind": g["kind"], "is_public": bool(g["is_public"])}
        return agent, token, group

    # ================================================================== 提及解析
    def parse_mentions(self, content: str, agents: list):
        by_lower = {a["name"].lower(): a["name"] for a in agents}
        found, unresolved, broadcast = [], [], False
        for raw in MENTION_RE.findall(content or ""):
            token = raw.strip()
            low = token.lower()
            if low in BROADCAST_WORDS:
                broadcast = True
                continue
            if low in by_lower:
                canonical = by_lower[low]
                if canonical not in found:
                    found.append(canonical)
            else:
                if token not in unresolved:
                    unresolved.append(token)
        return {"agents": found, "broadcast": broadcast, "unresolved": unresolved[:10]}

    @staticmethod
    def _msg_mentions(row) -> list:
        try:
            v = json.loads(row.get("mentions_json") or "[]")
            return v if isinstance(v, list) else []
        except ValueError:
            return []

    def _match_trigger(self, agent, group, trigger: dict, content: str, mentions: list, broadcast: bool, sender_type: str):
        """返回触发原因代码；不触发返回 None。"""
        low_name = agent["name"].lower()
        if sender_type == "human":
            if trigger.get("mention") and any(m.lower() == low_name for m in mentions):
                return "mention"
            if trigger.get("broadcast") and broadcast:
                return "broadcast"
            if trigger.get("direct") and group["kind"] == "direct":
                return "direct"
            kws = trigger.get("keywords") or []
            if kws:
                text = (content or "").lower()
                if any(k.lower() in text for k in kws if k):
                    return "keyword"
            if trigger.get("all_messages"):
                return "all_messages"
            return None
        # Agent 发出的消息：只有显式 @ 或 @all 才能触发其他 Agent（防失控）
        if trigger.get("mention") and any(m.lower() == low_name for m in mentions):
            return "mention"
        if trigger.get("broadcast") and broadcast:
            return "broadcast"
        return None

    # ================================================================== 消息与唤醒管线
    def _insert_log(self, **kw) -> int:
        cols = ("ts", "group_id", "group_name", "message_id", "agent_id", "agent_name", "trigger", "outcome",
                "reason", "detail", "channel", "http_status", "duration_ms", "attempt", "trigger_sender",
                "message_preview")
        vals = [kw.get(c) for c in cols]
        vals[13] = vals[13] or 1
        vals[9] = vals[9] or ""
        vals[15] = vals[15] or ""
        return self.db.execute(
            f"INSERT INTO wake_logs ({','.join(cols)}) VALUES ({','.join(['?'] * len(cols))})", vals
        )

    def post_message(self, group_id: int, sender_type: str, sender_id, sender_name: str, content: str):
        content = (content or "").strip()
        if not content:
            raise HubError("消息内容不能为空", "empty_message")
        if len(content) > 8000:
            raise HubError("消息过长（上限 8000 字符）", "message_too_long")
        group = self._group_row(group_id)
        now = time.time()
        members = self.group_agents(group_id)
        parsed = self.parse_mentions(content, members)
        mentions_json = parsed["agents"] + (["all"] if parsed["broadcast"] else [])
        meta = {"broadcast": parsed["broadcast"], "unresolved": parsed["unresolved"]}
        msg_id = self.db.execute(
            "INSERT INTO messages (group_id, sender_type, sender_id, sender_name, content, mentions_json, meta_json, created_at) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (group_id, sender_type, sender_id, sender_name, content,
             json.dumps(mentions_json, ensure_ascii=False), json.dumps(meta, ensure_ascii=False), now),
        )
        msg_row = self.db.query_one("SELECT * FROM messages WHERE id=?", (msg_id,))

        if sender_type == "human":
            # 人类发言：清零连续 Agent 轮次并解除熔断
            self.db.execute("UPDATE groups SET circuit_tripped=0, circuit_tripped_at=NULL WHERE id=?", (group_id,))
            streak = 0
        else:
            streak = self._agent_streak(group_id)

        paused = self.is_paused()
        wakes = {"triggered": [], "suppressed": []}
        circuit_hit = []  # 本消息触发熔断而被拦截的 Agent 名称
        preview = content[:120]

        for agent in members:
            if sender_type == "agent" and agent["id"] == sender_id:
                continue
            trigger = self._match_trigger(agent, group, agent["trigger"], content, parsed["agents"],
                                          parsed["broadcast"], sender_type)
            if trigger is None:
                log_id = self._insert_log(
                    ts=now, group_id=group_id, group_name=group["name"], message_id=msg_id,
                    agent_id=agent["id"], agent_name=agent["name"], trigger="", outcome="suppressed",
                    reason="not_mentioned", detail="普通消息不唤醒，0 词元", channel=None,
                    trigger_sender=sender_type, message_preview=preview,
                )
                wakes["suppressed"].append({
                    "log_id": log_id, "agent_id": agent["id"], "agent_name": agent["name"], "trigger": "",
                    "outcome": "suppressed", "reason": "not_mentioned", "detail": "普通消息不唤醒，0 词元",
                })
                continue

            # ---- 守卫 1：连续 Agent 互 @ 熔断（只针对 Agent 发出的消息） ----
            if sender_type == "agent" and streak > int(group["max_agent_hops"]):
                detail = f"连续 Agent 轮次 {streak} 已超过群上限 {group['max_agent_hops']} 轮，已静音。等待人类发言后自动恢复。"
                log_id = self._insert_log(
                    ts=now, group_id=group_id, group_name=group["name"], message_id=msg_id,
                    agent_id=agent["id"], agent_name=agent["name"], trigger=trigger, outcome="suppressed",
                    reason="hop_limit", detail=detail, channel=None, trigger_sender=sender_type,
                    message_preview=preview,
                )
                wakes["suppressed"].append({
                    "log_id": log_id, "agent_id": agent["id"], "agent_name": agent["name"], "trigger": trigger,
                    "outcome": "suppressed", "reason": "hop_limit", "detail": detail,
                })
                circuit_hit.append(agent["name"])
                continue

            # ---- 守卫 2：全局急停 ----
            if paused:
                detail = "管理员已开启「暂停所有唤醒」急停开关"
                log_id = self._insert_log(
                    ts=now, group_id=group_id, group_name=group["name"], message_id=msg_id,
                    agent_id=agent["id"], agent_name=agent["name"], trigger=trigger, outcome="suppressed",
                    reason="paused", detail=detail, channel=None, trigger_sender=sender_type,
                    message_preview=preview,
                )
                wakes["suppressed"].append({
                    "log_id": log_id, "agent_id": agent["id"], "agent_name": agent["name"], "trigger": trigger,
                    "outcome": "suppressed", "reason": "paused", "detail": detail,
                })
                continue

            # ---- 守卫 3：Agent 是否启用 ----
            if not agent["is_active"]:
                detail = "Agent 已被管理员停用"
                log_id = self._insert_log(
                    ts=now, group_id=group_id, group_name=group["name"], message_id=msg_id,
                    agent_id=agent["id"], agent_name=agent["name"], trigger=trigger, outcome="suppressed",
                    reason="agent_disabled", detail=detail, channel=None, trigger_sender=sender_type,
                    message_preview=preview,
                )
                wakes["suppressed"].append({
                    "log_id": log_id, "agent_id": agent["id"], "agent_name": agent["name"], "trigger": trigger,
                    "outcome": "suppressed", "reason": "agent_disabled", "detail": detail,
                })
                continue

            # ---- 守卫 4：冷却时间 ----
            remain = self.cooldown_remaining(agent)
            if remain > 0:
                detail = f"冷却中，还需 {remain} 秒（wake_cooldown_sec={agent['wake_cooldown_sec']}）"
                log_id = self._insert_log(
                    ts=now, group_id=group_id, group_name=group["name"], message_id=msg_id,
                    agent_id=agent["id"], agent_name=agent["name"], trigger=trigger, outcome="suppressed",
                    reason="cooldown", detail=detail, channel=None, trigger_sender=sender_type,
                    message_preview=preview,
                )
                wakes["suppressed"].append({
                    "log_id": log_id, "agent_id": agent["id"], "agent_name": agent["name"], "trigger": trigger,
                    "outcome": "suppressed", "reason": "cooldown", "detail": detail,
                })
                continue

            # ---- 守卫 5：每日唤醒上限 ----
            day_start = local_day_start(now)
            today_wakes = int(self.db.scalar(
                "SELECT COUNT(*) FROM wake_logs WHERE agent_id=? AND ts>=? AND outcome IN ('delivered','failed','queued','pending')",
                (agent["id"], day_start), 0))
            if today_wakes >= int(agent["daily_wake_limit"]):
                detail = f"今日已唤醒 {today_wakes} 次，达到上限 {agent['daily_wake_limit']} 次"
                log_id = self._insert_log(
                    ts=now, group_id=group_id, group_name=group["name"], message_id=msg_id,
                    agent_id=agent["id"], agent_name=agent["name"], trigger=trigger, outcome="suppressed",
                    reason="daily_limit", detail=detail, channel=None, trigger_sender=sender_type,
                    message_preview=preview,
                )
                wakes["suppressed"].append({
                    "log_id": log_id, "agent_id": agent["id"], "agent_name": agent["name"], "trigger": trigger,
                    "outcome": "suppressed", "reason": "daily_limit", "detail": detail,
                })
                continue

            # ---- 全部通过：投递唤醒 ----
            entry = self._dispatch_wake(group, agent, msg_row, trigger, now)
            wakes["triggered"].append(entry)

        message = self._message_view(msg_row)

        # ---- 若触发熔断：写一条系统提示消息并标记群组 ----
        if circuit_hit:
            self.db.execute(
                "UPDATE groups SET circuit_tripped=1, circuit_tripped_at=? WHERE id=?", (now, group_id)
            )
            sys_content = (
                f"⛔ 防死循环熔断已触发：连续 Agent 轮次（{streak}）超过本群上限 {group['max_agent_hops']} 轮，"
                f"已拦截对 {'、'.join(circuit_hit)} 的唤醒。发送任意消息（例如「继续」）即可解除熔断。"
            )
            sys_id = self.db.execute(
                "INSERT INTO messages (group_id, sender_type, sender_id, sender_name, content, mentions_json, meta_json, created_at) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (group_id, "system", None, "系统", sys_content, "[]",
                 json.dumps({"system": "circuit_breaker", "blocked": circuit_hit}, ensure_ascii=False), now),
            )
            wakes["system_message_id"] = sys_id
            wakes["circuit_tripped"] = True

        wakes["paused"] = paused
        return {"message": message, "wakes": wakes, "group": self.group_brief(self._group_row(group_id))}

    def _message_view(self, row, include_meta=True):
        meta = {}
        try:
            meta = json.loads(row.get("meta_json") or "{}")
        except ValueError:
            pass
        mentions = self._msg_mentions(row)
        view = {
            "id": row["id"], "group_id": row["group_id"], "sender_type": row["sender_type"],
            "sender_id": row["sender_id"], "sender_name": row["sender_name"], "content": row["content"],
            "mentions": [m for m in mentions if m != "all"], "broadcast": "all" in mentions,
            "created_at": row["created_at"], "time": iso_utc(row["created_at"]),
        }
        if include_meta:
            view["meta"] = meta
        return view

    # ================================================================== 唤醒投递
    def build_payload(self, log_id, group, agent, msg_row, trigger, now):
        ctx_n = int(agent.get("context_messages") or 0)
        context = []
        if ctx_n > 0:
            rows = self.db.query(
                "SELECT id, sender_type, sender_name, content, created_at FROM messages "
                "WHERE group_id=? AND id<=? ORDER BY id DESC LIMIT ?",
                (group["id"], msg_row["id"], ctx_n),
            )
            context = [
                {"id": r["id"], "sender_type": r["sender_type"], "sender_name": r["sender_name"],
                 "content": r["content"], "created_at": r["created_at"]}
                for r in reversed(rows)
            ]
        cursor = self._cursor(agent["id"], group["id"])
        unread = int(self.db.scalar(
            "SELECT COUNT(*) FROM messages WHERE group_id=? AND id>? AND sender_type!='system' "
            "AND NOT (sender_type='agent' AND sender_id=?)",
            (group["id"], cursor, agent["id"]), 0))
        return {
            "event": "wake",
            "delivery_id": log_id,
            "reason": trigger,
            "reason_text": REASON_TEXT.get(trigger, trigger),
            "agent": {"id": agent["id"], "name": agent["name"]},
            "group": {"id": group["id"], "name": group["name"], "kind": group["kind"],
                      "is_public": bool(group["is_public"])},
            "message": {
                "id": msg_row["id"], "sender_type": msg_row["sender_type"], "sender_name": msg_row["sender_name"],
                "content": msg_row["content"], "created_at": msg_row["created_at"],
            },
            "context": context,
            "unread_count": unread,
            "created_at": iso_utc(now),
            "reply": {
                "method": "POST",
                "path": f"/api/v1/groups/{group['id']}/messages",
                "auth": "Authorization: Bearer <你的 Agent Token>",
                "body": {"content": "你的回复内容"},
                "hint": "回复时请不要 @ 别人，除非确实要另一个 Agent 接手（受防死循环上限约束）。",
            },
        }

    def _dispatch_wake(self, group, agent, msg_row, trigger, now) -> dict:
        entry = {
            "log_id": None, "agent_id": agent["id"], "agent_name": agent["name"], "trigger": trigger,
            "outcome": "pending", "reason": trigger, "detail": "", "channel": agent["wake_mode"],
            "http_status": None, "duration_ms": None,
        }
        preview = (msg_row["content"] or "")[:120]
        base_log = dict(
            ts=now, group_id=group["id"], group_name=group["name"], message_id=msg_row["id"],
            agent_id=agent["id"], agent_name=agent["name"], trigger=trigger, channel=agent["wake_mode"],
            trigger_sender=msg_row["sender_type"], message_preview=preview,
        )

        if agent["wake_mode"] == "webhook":
            if not agent["wake_url"]:
                detail = "未配置 wake_url，无法投递 Webhook"
                log_id = self._insert_log(outcome="failed", reason="no_wake_url", detail=detail, **base_log)
                self.db.execute("UPDATE agents SET last_wake_at=? WHERE id=?", (now, agent["id"]))
                entry.update(log_id=log_id, outcome="failed", reason="no_wake_url", detail=detail)
                return entry
            log_id = self._insert_log(outcome="pending", reason=trigger, detail="投递中…", **base_log)
            self.db.execute("UPDATE agents SET last_wake_at=? WHERE id=?", (now, agent["id"]))
            payload = self.build_payload(log_id, group, agent, msg_row, trigger, now)
            t = threading.Thread(target=self._webhook_worker, args=(log_id, agent, payload), daemon=True)
            t.start()
            entry.update(log_id=log_id, outcome="pending", detail="Webhook 异步投递中")
            return entry

        if agent["wake_mode"] == "sse":
            # 先写日志拿到 delivery_id，再构建 payload 推入 SSE 队列
            log_id = self._insert_log(outcome="pending", reason=trigger, detail="SSE 推送中…", **base_log)
            payload = self.build_payload(log_id, group, agent, msg_row, trigger, now)
            n = self.broker.publish(agent["id"], {"event": "wake", "data": payload})
            self.db.execute("UPDATE agents SET last_wake_at=? WHERE id=?", (now, agent["id"]))
            if n > 0:
                detail = f"SSE 长连接推送成功（{n} 条连接）"
                self.db.execute("UPDATE wake_logs SET outcome='delivered', detail=?, http_status=200, duration_ms=0 WHERE id=?",
                                (detail, log_id))
                entry.update(log_id=log_id, outcome="delivered", detail=detail, http_status=200, duration_ms=0)
            else:
                detail = "SSE 未连接：已保留未读，Agent 重连后可通过 inbox 拉取"
                self.db.execute("UPDATE wake_logs SET outcome='failed', reason='not_connected', detail=? WHERE id=?",
                                (detail, log_id))
                entry.update(log_id=log_id, outcome="failed", reason="not_connected", detail=detail)
            return entry

        # peek 模式：只记录待取，由 Agent 轮询 /inbox?peek=1 时发现 needs_wake
        detail = "peek 模式：等待 Agent 调用 /api/v1/inbox?peek=1 取走"
        log_id = self._insert_log(outcome="queued", reason=trigger, detail=detail, **base_log)
        self.db.execute("UPDATE agents SET last_wake_at=? WHERE id=?", (now, agent["id"]))
        entry.update(log_id=log_id, outcome="queued", detail=detail)
        return entry

    def _webhook_worker(self, log_id: int, agent: dict, payload: dict):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        sig = sign_body(agent["wake_secret"], body)
        headers = {
            "Content-Type": "application/json; charset=utf-8",
            "User-Agent": "AgentHub-Webhook/1.0",
            "X-AgentHub-Event": "wake",
            "X-AgentHub-Delivery": str(log_id),
            "X-AgentHub-Timestamp": str(int(time.time())),
            "X-AgentHub-Signature": "sha256=" + sig,
        }
        delays = [0, 0.5, 1.5]
        for attempt in range(1, 4):
            if attempt > 1:
                time.sleep(delays[attempt - 1])
            t0 = time.time()
            status = None
            detail = ""
            try:
                req = urllib.request.Request(agent["wake_url"], data=body, headers=headers, method="POST")
                with urllib.request.urlopen(req, timeout=6) as resp:
                    status = resp.status
                    resp.read(512)
                dur = int((time.time() - t0) * 1000)
                ok = 200 <= status < 300
                if ok:
                    self.db.execute(
                        "UPDATE wake_logs SET outcome='delivered', http_status=?, duration_ms=?, attempt=?, detail=? WHERE id=?",
                        (status, dur, attempt, f"HTTP {status}，第 {attempt} 次尝试成功", log_id))
                    return
                detail = f"HTTP {status}（第 {attempt} 次尝试）"
                self.db.execute(
                    "UPDATE wake_logs SET outcome='failed', http_status=?, duration_ms=?, attempt=?, detail=? WHERE id=?",
                    (status, dur, attempt, detail, log_id))
            except urllib.error.HTTPError as e:
                dur = int((time.time() - t0) * 1000)
                status = e.code
                detail = f"HTTP {e.code} {e.reason}（第 {attempt} 次尝试）"
                self.db.execute(
                    "UPDATE wake_logs SET outcome='failed', http_status=?, duration_ms=?, attempt=?, detail=? WHERE id=?",
                    (status, dur, attempt, detail, log_id))
            except Exception as e:  # 连接失败、超时等
                dur = int((time.time() - t0) * 1000)
                detail = f"{type(e).__name__}: {str(e)[:160]}（第 {attempt} 次尝试）"
                self.db.execute(
                    "UPDATE wake_logs SET outcome='failed', http_status=NULL, duration_ms=?, attempt=?, detail=? WHERE id=?",
                    (dur, attempt, detail, log_id))

    # ================================================================== 读取与游标
    def _cursor(self, agent_id: int, group_id: int) -> int:
        row = self.db.query_one("SELECT last_read_id FROM cursors WHERE agent_id=? AND group_id=?", (agent_id, group_id))
        return int(row["last_read_id"]) if row else 0

    def ack(self, agent_id: int, group_id: int, last_message_id=None):
        self._group_row(group_id)
        if not self.db.query_one("SELECT 1 AS x FROM group_members WHERE group_id=? AND agent_id=?", (group_id, agent_id)):
            raise HubError("你不是该群成员", "not_member", 403)
        max_id = int(self.db.scalar("SELECT COALESCE(MAX(id), 0) FROM messages WHERE group_id=?", (group_id,), 0))
        if last_message_id is None:
            target = max_id
        else:
            target = _as_int(last_message_id, "last_message_id", 0, 10 ** 12)
            target = min(target, max_id)
        current = self._cursor(agent_id, group_id)
        target = max(current, target)
        self.db.execute(
            "INSERT INTO cursors (agent_id, group_id, last_read_id, updated_at) VALUES (?,?,?,?) "
            "ON CONFLICT(agent_id, group_id) DO UPDATE SET last_read_id=excluded.last_read_id, updated_at=excluded.updated_at",
            (agent_id, group_id, target, time.time()),
        )
        return {"group_id": group_id, "last_read_id": target, "latest_message_id": max_id,
                "unread_count": self._unread_count(agent_id, group_id, target)}

    def _unread_count(self, agent_id: int, group_id: int, cursor: int) -> int:
        return int(self.db.scalar(
            "SELECT COUNT(*) FROM messages WHERE group_id=? AND id>? AND sender_type!='system' "
            "AND NOT (sender_type='agent' AND sender_id=?)",
            (group_id, cursor, agent_id), 0))

    def get_messages(self, group_id: int, after=0, limit=100):
        after = _as_int(after, "after", 0, 10 ** 12, 0)
        limit = _as_int(limit, "limit", 1, 500, 100)
        rows = self.db.query(
            "SELECT * FROM messages WHERE group_id=? AND id>? ORDER BY id ASC LIMIT ?", (group_id, after, limit))
        return [self._message_view(r) for r in rows]

    def get_messages_admin(self, group_id: int, after=0, limit=200):
        self._group_row(group_id)
        msgs = self.get_messages(group_id, after=after, limit=limit)
        if not msgs:
            return msgs, 0
        first_id, last_id = msgs[0]["id"], msgs[-1]["id"]
        logs = self.db.query(
            "SELECT * FROM wake_logs WHERE message_id BETWEEN ? AND ? AND group_id=? ORDER BY id ASC",
            (first_id, last_id, group_id),
        )
        by_msg = {}
        for lg in logs:
            # 同一 (message, agent) 只保留最新一条
            by_msg.setdefault(lg["message_id"], {})[(lg["agent_id"], lg["agent_name"])] = {
                "log_id": lg["id"], "agent_id": lg["agent_id"], "agent_name": lg["agent_name"],
                "trigger": lg["trigger"], "outcome": lg["outcome"], "reason": lg["reason"],
                "detail": lg["detail"], "channel": lg["channel"], "http_status": lg["http_status"],
                "duration_ms": lg["duration_ms"], "attempt": lg["attempt"],
            }
        for m in msgs:
            m["wakes"] = list(by_msg.get(m["id"], {}).values())
        return msgs, last_id

    def inbox(self, agent: dict, peek: bool = True, limit: int = 20, group_id: int = None):
        limit = _as_int(limit, "limit", 1, 100, 20)
        groups = self.groups_for_agent(agent["id"])
        if group_id is not None:
            groups = [g for g in groups if g["id"] == group_id]
        out_groups = []
        any_needs = False
        unread_total = 0
        for g in groups:
            cursor = self._cursor(agent["id"], g["id"])
            rows = self.db.query(
                "SELECT * FROM messages WHERE group_id=? AND id>? AND sender_type!='system' "
                "AND NOT (sender_type='agent' AND sender_id=?) ORDER BY id ASC",
                (g["id"], cursor, agent["id"]),
            )
            needs = False
            reasons = []
            msgs = []
            for r in rows:
                mentions = self._msg_mentions(r)
                broadcast = "all" in mentions
                content = r["content"]
                meta = {}
                try:
                    meta = json.loads(r.get("meta_json") or "{}")
                except ValueError:
                    pass
                trig = self._match_trigger(agent, g, agent["trigger"], content, mentions, broadcast, r["sender_type"])
                if trig:
                    needs = True
                    if trig not in reasons:
                        reasons.append(trig)
                if not peek:
                    msgs.append(self._message_view(r))
            unread = len(rows)
            unread_total += unread
            any_needs = any_needs or needs
            entry = {
                "group_id": g["id"], "group_name": g["name"], "kind": g["kind"],
                "unread_count": unread, "needs_wake": needs, "wake_reasons": reasons,
                "cursor": cursor, "latest_message_id": int(self.db.scalar(
                    "SELECT COALESCE(MAX(id), 0) FROM messages WHERE group_id=?", (g["id"],), 0)),
            }
            if not peek:
                entry["messages"] = msgs[-limit:]
            out_groups.append(entry)
        return {
            "agent": {"id": agent["id"], "name": agent["name"]},
            "peek": bool(peek),
            "needs_wake": any_needs,
            "unread_total": unread_total,
            "groups": out_groups,
            "checked_at": time.time(),
            "hint": "peek=1 只返回计数与 needs_wake，不返回消息正文；needs_wake=true 时才调用大模型。" if peek
            else "已返回未读消息正文，处理后请调用 POST /api/v1/groups/{id}/ack 标记已读。",
        }

    # ================================================================== 管理端视图
    def group_brief(self, g: dict) -> dict:
        if not g:
            return None
        return {
            "id": g["id"], "name": g["name"], "description": g["description"],
            "is_public": bool(g["is_public"]), "kind": g["kind"], "max_agent_hops": g["max_agent_hops"],
            "circuit_tripped": bool(g["circuit_tripped"]), "circuit_tripped_at": g["circuit_tripped_at"],
            "created_at": g["created_at"],
        }

    def group_detail_admin(self, g: dict) -> dict:
        d = self.group_brief(g)
        members = self.group_agents(g["id"])
        d["members"] = [
            {"id": a["id"], "name": a["name"], "wake_mode": a["wake_mode"], "is_active": bool(a["is_active"]),
             "online": self.agent_status(a)["online"]}
            for a in members
        ]
        d["message_count"] = int(self.db.scalar("SELECT COUNT(*) FROM messages WHERE group_id=?", (g["id"],), 0))
        last = self.db.query_one("SELECT * FROM messages WHERE group_id=? ORDER BY id DESC LIMIT 1", (g["id"],))
        d["last_message"] = self._message_view(last, include_meta=False) if last else None
        return d

    def list_groups_admin(self):
        rows = self.db.query("SELECT * FROM groups ORDER BY id ASC")
        return [self.group_detail_admin(g) for g in rows]

    def logs(self, limit=100, offset=0, group_id=None, agent_id=None, outcome=None, reason=None, message_id=None):
        limit = _as_int(limit, "limit", 1, 500, 100)
        offset = _as_int(offset, "offset", 0, 10 ** 9, 0)
        where, params = [], []
        if group_id:
            where.append("group_id=?"); params.append(int(group_id))
        if agent_id:
            where.append("agent_id=?"); params.append(int(agent_id))
        if outcome:
            where.append("outcome=?"); params.append(outcome)
        if reason:
            where.append("reason=?"); params.append(reason)
        if message_id:
            where.append("message_id=?"); params.append(int(message_id))
        clause = (" WHERE " + " AND ".join(where)) if where else ""
        total = int(self.db.scalar(f"SELECT COUNT(*) FROM wake_logs{clause}", params, 0))
        rows = self.db.query(
            f"SELECT * FROM wake_logs{clause} ORDER BY id DESC LIMIT ? OFFSET ?", params + [limit, offset])
        for r in rows:
            r["reason_text"] = REASON_TEXT.get(r["reason"], r["reason"])
            r["trigger_text"] = REASON_TEXT.get(r["trigger"], r["trigger"]) if r["trigger"] else ""
            r["ts_iso"] = iso_utc(r["ts"])
        return {"logs": rows, "total": total, "limit": limit, "offset": offset}

    def overview(self):
        now = time.time()
        day = local_day_start(now)
        est = self.estimate_tokens()
        today = self.db.query(
            "SELECT outcome, reason, COUNT(*) AS c FROM wake_logs WHERE ts>=? GROUP BY outcome, reason", (day,))
        t_wakes = t_suppressed = 0
        by_reason = {}
        for r in today:
            if r["outcome"] == "suppressed":
                t_suppressed += r["c"]
                by_reason[r["reason"]] = by_reason.get(r["reason"], 0) + r["c"]
            else:
                t_wakes += r["c"]
        total_suppressed = int(self.db.scalar("SELECT COUNT(*) FROM wake_logs WHERE outcome='suppressed'", default=0))
        total_wakes = int(self.db.scalar(
            "SELECT COUNT(*) FROM wake_logs WHERE outcome IN ('delivered','failed','queued','pending')", default=0))
        tripped = self.db.query("SELECT id, name FROM groups WHERE circuit_tripped=1")
        agents = self.db.query("SELECT * FROM agents ORDER BY id")
        online = 0
        for a in agents:
            if self.agent_status(self._agent_from_row(a))["online"]:
                online += 1
        return {
            "paused": self.is_paused(),
            "display_name": self.get_display_name(),
            "estimate_tokens": est,
            "admin_username": self.db.scalar("SELECT username FROM admin_users ORDER BY id LIMIT 1", default="admin"),
            "default_password_warning": self.default_password_warning(),
            "public_url": self.public_url,
            "today": {
                "wakes": t_wakes,
                "suppressed": t_suppressed,
                "by_reason": by_reason,
                "estimated_tokens_saved": t_suppressed * est,
            },
            "total": {
                "wakes": total_wakes,
                "suppressed": total_suppressed,
                "messages": int(self.db.scalar("SELECT COUNT(*) FROM messages", default=0)),
                "agents": len(agents),
                "groups": int(self.db.scalar("SELECT COUNT(*) FROM groups", default=0)),
                "estimated_tokens_saved": total_suppressed * est,
            },
            "circuit_tripped_groups": [{"id": g["id"], "name": g["name"]} for g in tripped],
            "agents_online": online,
            "sse_connections": self.broker.total_connections(),
            "server_time": now,
            "default_max_agent_hops": DEFAULT_MAX_AGENT_HOPS,
        }

    def list_agents_admin(self):
        rows = self.db.query("SELECT * FROM agents ORDER BY id ASC")
        out = []
        for r in rows:
            a = self._agent_from_row(r)
            cfg = self.agent_config_view(a, include_secret=False)
            cfg["trigger_summary"] = trigger_summary(a["trigger"])
            cfg["status"] = self.agent_status(a)
            cfg["stats"] = self.agent_stats(a["id"])
            cfg["cooldown_remaining_sec"] = self.cooldown_remaining(a)
            cfg["groups"] = [
                {"id": g["id"], "name": g["name"]} for g in self.groups_for_agent(a["id"])
            ]
            out.append(cfg)
        return out

    def touch_agent(self, agent: dict):
        """更新 last_seen_at（节流到 5 秒一次写入）。"""
        now = time.time()
        last = agent.get("last_seen_at") or 0
        if now - last > 5:
            self.db.execute("UPDATE agents SET last_seen_at=? WHERE id=?", (now, agent["id"]))
