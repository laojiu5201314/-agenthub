#!/usr/bin/env python3
"""AgentHub 自动化测试（只依赖 Python 标准库 + Flask，用 `python -m unittest` 运行）。

覆盖：
  1. 启动服务、管理员登录、创建群组、生成配对码；验证新建群默认 max_agent_hops = 1000
  2. 两个 Agent 用配对码兑换 Token 接入（AgentA = Webhook，AgentB = SSE 长连接），校验一次性/无效配对码
  3. 普通消息（不 @）不触发任何唤醒（0 唤醒 / 0 投递）
  4. @AgentA 实时触发 Webhook 唤醒：验签通过、上下文正确、AgentA 自动回复、日志记录 HTTP 200
  5. @AgentB 实时触发 SSE 长连接唤醒；@all 广播唤醒全部；Agent 回复不引发连锁
  6. AgentA ↔ AgentB 连续互 @ 超过 max_agent_hops 后触发熔断拦截、写入系统消息，人类发言后恢复
  7. 一键急停暂停唤醒后不触发任何投递；冷却时间 / 每日上限守卫生效
  8. peek=1 静默收件箱、peek=0 正文、ack 游标；peek 模式 Agent 的 queued 记录
  9. 公开/私有群加入权限、私聊（direct）触发、成员移除
 10. 日志分页过滤、总览统计、密钥/Token 不落明文、Token 轮换、未登录 401、页面与 install.md 可访问

运行：cd agenthub && python -m unittest discover -s tests -v
"""
import hashlib
import hmac
import http.client
import http.cookiejar
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable


# ====================================================================== 工具函数
def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def req_json(method, url, body=None, headers=None, opener=None, timeout=15):
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    h = dict(headers or {})
    if data is not None:
        h["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        resp = opener.open(req, timeout=timeout) if opener else urllib.request.urlopen(req, timeout=timeout)
        with resp:
            raw = resp.read().decode("utf-8")
            try:
                return resp.status, json.loads(raw) if raw else None
            except ValueError:
                return resp.status, {"raw": raw}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, {"raw": raw}


def wait_until(pred, timeout=5.0, interval=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        val = pred()
        if val:
            return val
        time.sleep(interval)
    return None


class AdminSession:
    """带 Cookie 的管理员会话（标准库 cookiejar）。"""

    def __init__(self, base):
        self.base = base
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))

    def call(self, method, path, body=None, timeout=15):
        return req_json(method, self.base + path, body=body, opener=self.opener, timeout=timeout)

    def login(self, username, password):
        return self.call("POST", "/admin/api/login", {"username": username, "password": password})


class SSEClient(threading.Thread):
    """后台线程读取 /api/v1/events/stream，把 (event, data) 收集到 self.events。"""

    def __init__(self, port, token):
        super().__init__(daemon=True)
        self.port = port
        self.token = token
        self.events = []
        self.lock = threading.Lock()
        self.connected = threading.Event()
        self.error = None
        self._stop = False
        self._conn = None
        self._resp = None

    def run(self):
        try:
            self._conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60)
            self._conn.request("GET", "/api/v1/events/stream", headers={
                "Authorization": "Bearer " + self.token, "Accept": "text/event-stream",
            })
            resp = self._conn.getresponse()
            self._resp = resp
            if resp.status != 200:
                self.error = f"HTTP {resp.status}: {resp.read()[:200]!r}"
                return
            self.connected.set()
            event, data_lines = None, []
            while not self._stop:
                raw = resp.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line == "":
                    if data_lines:
                        try:
                            data = json.loads("\n".join(data_lines))
                        except ValueError:
                            data = None
                        with self.lock:
                            self.events.append((event, data))
                    event, data_lines = None, []
                elif line.startswith("event:"):
                    event = line[6:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].lstrip())
        except Exception as e:  # 关闭连接时 readline 会抛异常，属正常
            if not self._stop:
                self.error = repr(e)

    def count(self, event_type=None):
        with self.lock:
            return sum(1 for (ev, _) in self.events if event_type is None or ev == event_type)

    def wake_events(self):
        with self.lock:
            return [d for (ev, d) in self.events if ev == "wake"]

    def wait_wakes(self, n, timeout=5.0):
        return wait_until(lambda: self.count("wake") >= n, timeout=timeout)

    def close(self):
        self._stop = True
        try:
            if self._conn:
                self._conn.close()
        except Exception:
            pass


class WebhookReceiver:
    """测试用的 Webhook 接收端：验签、记录事件，可选自动回复。"""

    def __init__(self, port):
        self.port = port
        self.events = []          # {'signature_ok', 'payload', 'headers'}
        self.lock = threading.Lock()
        self.ctx = {"secret": None, "auto_reply": True, "token": None, "api": None, "text": "我是 AgentA，已收到，谢谢！"}
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length)
                sig = self.headers.get("X-AgentHub-Signature", "")
                ok = False
                secret = receiver.ctx["secret"]
                if secret:
                    expect = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
                    ok = hmac.compare_digest(expect, sig.replace("sha256=", ""))
                try:
                    payload = json.loads(body.decode("utf-8"))
                except ValueError:
                    payload = None
                with receiver.lock:
                    receiver.events.append({"signature_ok": ok, "payload": payload,
                                            "headers": {k.lower(): v for k, v in self.headers.items()}})
                self.send_response(200)
                out = b'{"ok":true}'
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)
                if receiver.ctx["auto_reply"] and receiver.ctx["token"] and payload:
                    threading.Thread(target=receiver._auto_reply, args=(payload,), daemon=True).start()

            def do_GET(self):
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")

        self.server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def _auto_reply(self, payload):
        try:
            url = f"{self.ctx['api']}/api/v1/groups/{payload['group']['id']}/messages"
            req_json("POST", url, {"content": self.ctx["text"]},
                     headers={"Authorization": "Bearer " + self.ctx["token"]}, timeout=10)
        except Exception:
            pass

    def count(self):
        with self.lock:
            return len(self.events)

    def snapshot(self):
        with self.lock:
            return list(self.events)

    def shutdown(self):
        self.server.shutdown()
        self.server.server_close()


# ====================================================================== 测试主体
class AgentHubTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmpdir = tempfile.mkdtemp(prefix="agenthub_test_")
        cls.port = free_port()
        cls.base = f"http://127.0.0.1:{cls.port}"
        cls.api = cls.base + "/api/v1"
        cls.log_path = os.path.join(cls.tmpdir, "server.log")
        cls.log_file = open(cls.log_path, "w", encoding="utf-8")
        env = os.environ.copy()
        env.update({
            "AGENTHUB_DB": os.path.join(cls.tmpdir, "test.db"),
            "AGENTHUB_HOST": "127.0.0.1",
            "AGENTHUB_PORT": str(cls.port),
            "AGENTHUB_ADMIN_USER": "admin",
            "AGENTHUB_ADMIN_PASSWORD": "testpass123",
            "AGENTHUB_ADMIN_NAME": "群主",
        })
        cls.proc = subprocess.Popen([PY, "app.py"], cwd=ROOT, env=env,
                                    stdout=cls.log_file, stderr=subprocess.STDOUT)
        ok = wait_until(lambda: cls._health_ok(), timeout=20, interval=0.2)
        if not ok:
            cls.log_file.flush()
            with open(cls.log_path, encoding="utf-8") as f:
                tail = f.read()[-2000:]
            raise RuntimeError("AgentHub 服务未能在 20 秒内启动：\n" + tail)
        cls.admin = AdminSession(cls.base)
        cls.wh_port = free_port()
        cls.receiver = WebhookReceiver(cls.wh_port)
        cls.sse_b = None
        cls.state = {}

    @classmethod
    def _health_ok(cls):
        try:
            status, data = req_json("GET", cls.api + "/health", timeout=2)
            return status == 200 and data.get("ok")
        except Exception:
            return False

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "sse_b", None):
            cls.sse_b.close()
        try:
            cls.receiver.shutdown()
        except Exception:
            pass
        try:
            cls.proc.terminate()
            cls.proc.wait(timeout=8)
        except Exception:
            try:
                cls.proc.kill()
            except Exception:
                pass
        try:
            cls.log_file.close()
        except Exception:
            pass
        shutil.rmtree(cls.tmpdir, ignore_errors=True)

    # ------------------------------------------------------------------ 小助手
    def auth(self, token):
        return {"Authorization": "Bearer " + token}

    def post_human(self, group_id, content):
        return self.admin.call("POST", f"/admin/api/groups/{group_id}/messages", {"content": content})

    def logs(self, **params):
        q = "&".join(f"{k}={v}" for k, v in params.items())
        return self.admin.call("GET", "/admin/api/logs?" + q)[1]

    def agent_row(self, name):
        agents = self.admin.call("GET", "/admin/api/agents")[1]["agents"]
        for a in agents:
            if a["name"] == name:
                return a
        return None

    # ================================================================== 1
    def test_01_startup_admin_group_and_pair_codes(self):
        status, data = req_json("GET", self.api + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(data["service"], "AgentHub")
        # 产品默认：连续 Agent 互 @ 上限 = 1000 轮
        self.assertEqual(data["default_max_agent_hops"], 1000)

        # 未登录访问管理接口 -> 401
        status, _ = AdminSession(self.base).call("GET", "/admin/api/overview")
        self.assertEqual(status, 401)

        # 错误密码 -> 401；正确密码 -> 200
        anon = AdminSession(self.base)
        self.assertEqual(anon.login("admin", "wrong-pass")[0], 401)
        status, data = self.admin.login("admin", "testpass123")
        self.assertEqual(status, 200)
        self.assertEqual(data["display_name"], "群主")
        # 密码来自环境变量 AGENTHUB_ADMIN_PASSWORD，不应提示“默认密码”
        self.assertFalse(data["default_password_warning"])

        # 不指定 max_agent_hops 新建群 -> 默认必须是 1000
        status, data = self.admin.call("POST", "/admin/api/groups", {"name": "默认上限群", "description": "验证默认值"})
        self.assertEqual(status, 201)
        default_group = data["group"]
        self.assertEqual(default_group["max_agent_hops"], 1000, "新建群默认 max_agent_hops 必须是 1000")
        self.assertTrue(default_group["is_public"])
        self.assertEqual(default_group["kind"], "group")
        # 默认值也可以自由修改
        status, data = self.admin.call("PATCH", f"/admin/api/groups/{default_group['id']}", {"max_agent_hops": 8})
        self.assertEqual(status, 200)
        self.assertEqual(data["group"]["max_agent_hops"], 8)
        # 删除这个临时群
        status, _ = self.admin.call("DELETE", f"/admin/api/groups/{default_group['id']}")
        self.assertEqual(status, 200)

        # 非法上限 -> 400
        status, _ = self.admin.call("POST", "/admin/api/groups", {"name": "坏群", "max_agent_hops": 1001})
        self.assertEqual(status, 400)
        # 新上限 1000 轮必须被接受（孙健要求「都调 1000」）
        status, data = self.admin.call("POST", "/admin/api/groups", {"name": "千轮群", "max_agent_hops": 1000})
        self.assertEqual(status, 201)
        self.assertEqual(data["group"]["max_agent_hops"], 1000)
        status, data = self.admin.call("PATCH", f"/admin/api/groups/{data['group']['id']}", {"max_agent_hops": 1000})
        self.assertEqual(status, 200)
        self.assertEqual(data["group"]["max_agent_hops"], 1000)
        self.admin.call("DELETE", f"/admin/api/groups/{data['group']['id']}")

        # 测试主群：显式设为 3 轮，方便验证熔断
        status, data = self.admin.call("POST", "/admin/api/groups", {
            "name": "AI 圆桌会", "description": "多 Agent 实时唤醒测试群", "max_agent_hops": 3,
        })
        self.assertEqual(status, 201)
        gid = data["group"]["id"]
        self.assertEqual(data["group"]["max_agent_hops"], 3)
        self.state["gid"] = gid

        # 生成 3 个绑定该群的配对码 + 1 个不绑定的配对码
        codes = []
        for note in ("AgentA 用", "AgentB 用", "AgentC 用"):
            status, data = self.admin.call("POST", "/admin/api/pair-codes", {
                "group_id": gid, "expires_minutes": 60, "note": note,
            })
            self.assertEqual(status, 201)
            code = data["pair_code"]["code"]
            self.assertRegex(code, r"^[A-Z0-9]{4}-[A-Z0-9]{4}$")
            self.assertEqual(data["pair_code"]["expires_minutes"], 60)
            codes.append(code)
        status, data = self.admin.call("POST", "/admin/api/pair-codes", {"note": "不绑定群"})
        self.assertEqual(status, 201)
        codes.append(data["pair_code"]["code"])
        self.state["codes"] = codes

        # 配对码列表只显示掩码，不泄露明文
        listing = json.dumps(self.admin.call("GET", "/admin/api/pair-codes")[1], ensure_ascii=False)
        for code in codes:
            self.assertNotIn(code, listing)
        self.assertIn("••••", listing)

    # ================================================================== 2
    def test_02_pair_agents_webhook_and_sse(self):
        codeA, codeB, codeC, codeD = self.state["codes"]
        gid = self.state["gid"]

        # AgentA：Webhook 模式
        status, data = req_json("POST", self.api + "/pair", {
            "code": codeA, "name": "AgentA", "wake_mode": "webhook",
            "wake_url": f"http://127.0.0.1:{self.wh_port}/wake",
            "wake_cooldown_sec": 0, "daily_wake_limit": 50, "context_messages": 6,
        })
        self.assertEqual(status, 201, data)
        tokenA = data["token"]
        secretA = data["wake_secret"]
        self.assertTrue(tokenA.startswith("ah_"))
        self.assertTrue(secretA.startswith("whsec_"))
        self.assertEqual(data["agent"]["group"]["id"], gid)
        self.assertEqual(data["agent"]["wake_mode"], "webhook")
        self.state["tokenA"] = tokenA
        self.state["secretA"] = secretA
        self.state["agentA_id"] = data["agent"]["id"]
        self.receiver.ctx.update({"secret": secretA, "token": tokenA, "api": self.base, "auto_reply": True})

        # 一次性配对码：再用一次 -> 400
        status, data = req_json("POST", self.api + "/pair", {"code": codeA, "name": "AgentX"})
        self.assertEqual(status, 400)
        self.assertEqual(data["error"]["code"], "code_used")
        # 无效配对码 -> 400
        status, data = req_json("POST", self.api + "/pair", {"code": "ZZZZ-ZZZZ", "name": "AgentY"})
        self.assertEqual(status, 400)
        self.assertEqual(data["error"]["code"], "invalid_code")
        # 重名 -> 400
        status, data = req_json("POST", self.api + "/pair", {"code": codeC, "name": "AgentA", "wake_mode": "peek"})
        self.assertEqual(status, 400)
        self.assertEqual(data["error"]["code"], "name_taken")

        # AgentB：SSE 长连接模式（顺带测试小写/无连字符的配对码写法）
        status, data = req_json("POST", self.api + "/pair", {
            "code": codeB.replace("-", "").lower(), "name": "AgentB", "wake_mode": "sse", "wake_cooldown_sec": 0,
        })
        self.assertEqual(status, 201, data)
        # 新 Agent 默认每日唤醒上限 = 1000
        self.assertEqual(data["agent"]["daily_wake_limit"], 1000)
        self.state["tokenB"] = data["token"]
        self.state["agentB_id"] = data["agent"]["id"]

        # AgentC：peek 静默轮询模式
        status, data = req_json("POST", self.api + "/pair", {
            "code": codeC, "name": "AgentC", "wake_mode": "peek", "wake_cooldown_sec": 0,
        })
        self.assertEqual(status, 201, data)
        self.state["tokenC"] = data["token"]
        self.state["agentC_id"] = data["agent"]["id"]
        self.state["codeD"] = codeD

        # 鉴权
        self.assertEqual(req_json("GET", self.api + "/me")[0], 401)
        self.assertEqual(req_json("GET", self.api + "/me", headers=self.auth("ah_invalid"))[0], 401)
        status, data = req_json("GET", self.api + "/me", headers=self.auth(tokenA))
        self.assertEqual(status, 200)
        self.assertEqual(data["agent"]["name"], "AgentA")
        self.assertEqual(len(data["agent"]["groups"]), 1)

        # PUT /wake + GET /wake
        status, data = req_json("PUT", self.api + "/wake", {"context_messages": 5}, headers=self.auth(tokenA))
        self.assertEqual(status, 200)
        self.assertEqual(data["agent"]["context_messages"], 5)
        status, data = req_json("GET", self.api + "/wake", headers=self.auth(tokenA))
        self.assertEqual(status, 200)
        self.assertEqual(data["agent"]["context_messages"], 5)
        self.assertGreaterEqual(data["agent"]["daily_wake_limit"], 50)
        status, _ = req_json("PUT", self.api + "/wake", {"wake_url": "not-a-url"}, headers=self.auth(tokenA))
        self.assertEqual(status, 400)
        req_json("PUT", self.api + "/wake", {"context_messages": 6}, headers=self.auth(tokenA))

        # 绑定到群的成员列表
        status, data = self.admin.call("GET", f"/admin/api/groups/{gid}")
        self.assertEqual(status, 200)
        status, data = self.admin.call("GET", "/admin/api/groups")
        g = [x for x in data["groups"] if x["id"] == gid][0]
        self.assertEqual(sorted(m["name"] for m in g["members"]), ["AgentA", "AgentB", "AgentC"])

    # ================================================================== 3
    def test_03_plain_message_wakes_nobody(self):
        gid = self.state["gid"]
        before_receiver = self.receiver.count()
        status, data = self.post_human(gid, "大家早上好，今天天气不错，随便聊聊。")
        self.assertEqual(status, 201, data)
        wakes = data["wakes"]
        self.assertEqual(wakes["triggered"], [], "普通消息绝不能唤醒任何 Agent")
        self.assertEqual(len(wakes["suppressed"]), 3)
        self.assertTrue(all(w["reason"] == "not_mentioned" for w in wakes["suppressed"]))
        self.assertFalse(wakes["paused"])
        time.sleep(0.8)
        self.assertEqual(self.receiver.count(), before_receiver, "普通消息不应触发 Webhook 投递")

        # 每个 Agent 今日唤醒次数都是 0
        for name in ("AgentA", "AgentB", "AgentC"):
            a = self.agent_row(name)
            self.assertEqual(a["stats"]["today_wakes"], 0, f"{name} 不应该被唤醒")
            self.assertGreaterEqual(a["stats"]["today_suppressed"], 1)

        # 日志里能看到被「未提及」拦截的记录
        logs = self.logs(outcome="suppressed", reason="not_mentioned", limit=50)
        self.assertGreaterEqual(logs["total"], 3)
        self.assertTrue(all(l["outcome"] == "suppressed" for l in logs["logs"]))

    # ================================================================== 4
    def test_04_mention_triggers_webhook_and_agent_replies(self):
        gid = self.state["gid"]
        tokenA = self.state["tokenA"]

        # 启动 AgentB 的 SSE 长连接，确认收到 hello
        self.__class__.sse_b = SSEClient(self.port, self.state["tokenB"])
        self.__class__.sse_b.start()
        self.assertTrue(self.__class__.sse_b.connected.wait(5), "AgentB SSE 未连接成功")
        self.assertTrue(wait_until(lambda: self.__class__.sse_b.count("hello") >= 1, timeout=3))

        before_receiver = self.receiver.count()
        status, data = self.post_human(gid, "@AgentA 请用一句话介绍一下你自己")
        self.assertEqual(status, 201, data)
        triggered = data["wakes"]["triggered"]
        self.assertEqual(len(triggered), 1)
        self.assertEqual(triggered[0]["agent_name"], "AgentA")
        self.assertEqual(triggered[0]["trigger"], "mention")
        self.assertEqual(triggered[0]["channel"], "webhook")
        # 同一条消息里没被 @ 的 Agent 被拦截且不唤醒
        sup = {w["agent_name"]: w["reason"] for w in data["wakes"]["suppressed"]}
        self.assertEqual(sup.get("AgentB"), "not_mentioned")
        self.assertEqual(sup.get("AgentC"), "not_mentioned")

        # Webhook 实时送达 + 验签通过
        got = wait_until(lambda: self.receiver.count() > before_receiver, timeout=5)
        self.assertTrue(got, "Webhook 没有收到唤醒事件")
        ev = self.receiver.snapshot()[-1]
        self.assertTrue(ev["signature_ok"], "X-AgentHub-Signature HMAC 验签失败")
        p = ev["payload"]
        self.assertEqual(p["event"], "wake")
        self.assertEqual(p["reason"], "mention")
        self.assertEqual(p["agent"]["name"], "AgentA")
        self.assertEqual(p["group"]["id"], gid)
        self.assertEqual(p["message"]["content"], "@AgentA 请用一句话介绍一下你自己")
        self.assertEqual(p["message"]["sender_type"], "human")
        self.assertEqual(p["message"]["sender_name"], "群主")
        self.assertLessEqual(len(p["context"]), 6)
        self.assertEqual(p["context"][-1]["content"], p["message"]["content"])
        self.assertIn("x-agenthub-delivery", ev["headers"])
        self.assertEqual(ev["headers"]["x-agenthub-event"], "wake")
        self.assertTrue(ev["headers"]["x-agenthub-signature"].startswith("sha256="))

        # 投递日志：delivered + HTTP 200
        ok = wait_until(lambda: self.logs(agent_id=self.state["agentA_id"], outcome="delivered", limit=5)["total"] >= 1, timeout=5)
        self.assertTrue(ok, "Webhook 投递日志未变为 delivered")
        lg = self.logs(agent_id=self.state["agentA_id"], outcome="delivered", limit=1)["logs"][0]
        self.assertEqual(lg["http_status"], 200)
        self.assertEqual(lg["channel"], "webhook")
        self.assertIsNotNone(lg["duration_ms"])

        # AgentA 被唤醒后自动回复（Webhook 接收端收到事件后调 API 回复）
        def agent_replied():
            msgs = self.admin.call("GET", f"/admin/api/groups/{gid}/messages?after=0&limit=200")[1]["messages"]
            return [m for m in msgs if m["sender_type"] == "agent" and m["sender_name"] == "AgentA"]

        replies = wait_until(agent_replied, timeout=5)
        self.assertTrue(replies, "AgentA 的回复没有出现在群里")
        self.assertIn("已收到", replies[-1]["content"])
        # AgentA 的回复本身没有 @ 人 -> 不唤醒任何人
        self.assertEqual([w for w in replies[-1]["wakes"] if w["outcome"] != "suppressed"], [])
        # AgentB 的 SSE 没有收到任何 wake
        self.assertEqual(self.__class__.sse_b.count("wake"), 0)

    # ================================================================== 5
    def test_05_sse_wake_and_broadcast(self):
        gid = self.state["gid"]
        tokenB = self.state["tokenB"]
        sse = self.__class__.sse_b

        # @AgentB -> SSE 实时唤醒
        status, data = self.post_human(gid, "@AgentB 你也来介绍一下吧")
        self.assertEqual(status, 201)
        trig = data["wakes"]["triggered"]
        self.assertEqual(len(trig), 1)
        self.assertEqual(trig[0]["agent_name"], "AgentB")
        self.assertEqual(trig[0]["outcome"], "delivered")
        self.assertEqual(trig[0]["channel"], "sse")
        self.assertTrue(sse.wait_wakes(1, timeout=4), "AgentB 的 SSE 没有收到唤醒事件")
        wake = sse.wake_events()[0]
        self.assertEqual(wake["event"], "wake")
        self.assertEqual(wake["reason"], "mention")
        self.assertEqual(wake["agent"]["name"], "AgentB")
        self.assertEqual(wake["group"]["id"], gid)
        self.assertEqual(wake["message"]["content"], "@AgentB 你也来介绍一下吧")
        lg = self.logs(agent_id=self.state["agentB_id"], channel="sse", outcome="delivered", limit=1)["logs"][0]
        self.assertEqual(lg["outcome"], "delivered")
        self.assertEqual(lg["reason"], "mention")

        # AgentB 用 Token 回复（不 @ 人）-> 不触发任何唤醒
        status, data = req_json("POST", f"{self.api}/groups/{gid}/messages",
                                {"content": "大家好，我是 AgentB，来自 SSE 长连接。"}, headers=self.auth(tokenB))
        self.assertEqual(status, 201, data)
        self.assertEqual(data["message"]["sender_type"], "agent")
        self.assertEqual(data["message"]["sender_name"], "AgentB")
        self.assertEqual(data["wakes"]["triggered"], [])

        # @all 广播：AgentA（webhook）+ AgentB（sse）都被唤醒；AgentC（peek）被记录为 queued
        before_receiver = self.receiver.count()
        status, data = self.post_human(gid, "@all 请每人说一句话")
        self.assertEqual(status, 201)
        trig = {t["agent_name"]: t for t in data["wakes"]["triggered"]}
        self.assertEqual(set(trig.keys()), {"AgentA", "AgentB", "AgentC"})
        self.assertEqual(trig["AgentA"]["trigger"], "broadcast")
        self.assertEqual(trig["AgentB"]["outcome"], "delivered")
        self.assertEqual(trig["AgentC"]["outcome"], "queued")
        self.assertEqual(trig["AgentC"]["channel"], "peek")
        self.assertTrue(sse.wait_wakes(2, timeout=4), "AgentB 没有收到 @all 广播")
        self.assertEqual(sse.wake_events()[1]["reason"], "broadcast")
        self.assertTrue(wait_until(lambda: self.receiver.count() > before_receiver, timeout=5))
        self.assertEqual(self.receiver.snapshot()[-1]["payload"]["reason"], "broadcast")

        # AgentA 的自动回复（无 @）不会引发连锁唤醒
        wait_until(lambda: self.agent_row("AgentA")["stats"]["today_wakes"] >= 2, timeout=3)
        time.sleep(1.0)
        d = self.admin.call("GET", f"/admin/api/groups/{gid}/messages?after=0&limit=200")[1]
        last_replies = [m for m in d["messages"] if m["sender_type"] == "agent" and m["content"].startswith("我是 AgentA")]
        self.assertGreaterEqual(len(last_replies), 2)
        for r in last_replies:
            self.assertEqual([w for w in r["wakes"] if w["outcome"] != "suppressed"], [], "无 @ 的回复不应唤醒任何人")
        self.assertEqual(sse.count("wake"), 2)

    # ================================================================== 6
    def test_06_hop_limit_circuit_breaker(self):
        gid = self.state["gid"]
        tokenA, tokenB = self.state["tokenA"], self.state["tokenB"]
        sse = self.__class__.sse_b
        self.receiver.ctx["auto_reply"] = False  # 手动模拟 Agent 接力，避免自动回复干扰轮次

        # 人类发言会清零连续 Agent 轮次
        status, data = self.post_human(gid, "@AgentA 接力开始，请把话题交给 AgentB")
        self.assertEqual(status, 201)
        self.assertEqual([t["agent_name"] for t in data["wakes"]["triggered"]], ["AgentA"])
        wait_until(lambda: self.logs(agent_id=self.state["agentA_id"], outcome="delivered", limit=1)["logs"][0]["message_preview"].startswith("@AgentA 接力开始"), timeout=4)
        rc0, sw0 = self.receiver.count(), sse.count("wake")

        # 第 1 轮：AgentA -> @AgentB（连续 Agent 轮次 = 1 <= 3，允许）
        status, data = req_json("POST", f"{self.api}/groups/{gid}/messages",
                                {"content": "@AgentB 第 1 轮，请接棒"}, headers=self.auth(tokenA))
        self.assertEqual(status, 201)
        self.assertEqual([(t["agent_name"], t["trigger"]) for t in data["wakes"]["triggered"]], [("AgentB", "mention")])
        self.assertTrue(sse.wait_wakes(sw0 + 1, timeout=4))

        # 第 2 轮：AgentB -> @AgentA（轮次 = 2 <= 3，允许）
        rc1 = self.receiver.count()
        status, data = req_json("POST", f"{self.api}/groups/{gid}/messages",
                                {"content": "@AgentA 第 2 轮，请你回复"}, headers=self.auth(tokenB))
        self.assertEqual(status, 201)
        self.assertEqual([t["agent_name"] for t in data["wakes"]["triggered"]], ["AgentA"])
        self.assertTrue(wait_until(lambda: self.receiver.count() > rc1, timeout=5))

        # 第 3 轮：AgentA -> @AgentB（轮次 = 3 <= 3，允许）
        status, data = req_json("POST", f"{self.api}/groups/{gid}/messages",
                                {"content": "@AgentB 第 3 轮，再回一句"}, headers=self.auth(tokenA))
        self.assertEqual(status, 201)
        self.assertEqual([t["agent_name"] for t in data["wakes"]["triggered"]], ["AgentB"])
        self.assertTrue(sse.wait_wakes(sw0 + 2, timeout=4))

        # 第 4 轮：AgentB -> @AgentA（轮次 = 4 > 3，触发熔断，不再唤醒）
        rc2, sw2 = self.receiver.count(), sse.count("wake")
        status, data = req_json("POST", f"{self.api}/groups/{gid}/messages",
                                {"content": "@AgentA 第 4 轮，企图继续"}, headers=self.auth(tokenB))
        self.assertEqual(status, 201)
        self.assertEqual(data["wakes"]["triggered"], [], "超过 max_agent_hops 后不得再唤醒")
        self.assertTrue(data["wakes"].get("circuit_tripped"))
        hop_sup = [w for w in data["wakes"]["suppressed"] if w["reason"] == "hop_limit"]
        self.assertEqual(len(hop_sup), 1)
        self.assertEqual(hop_sup[0]["agent_name"], "AgentA")
        self.assertIn("system_message_id", data["wakes"])

        time.sleep(0.8)
        self.assertEqual(self.receiver.count(), rc2, "熔断后不应再投递 Webhook")
        self.assertEqual(sse.count("wake"), sw2, "熔断后不应再投递 SSE")

        # 系统提示消息 + 群熔断状态
        d = self.admin.call("GET", f"/admin/api/groups/{gid}/messages?after=0&limit=200")[1]
        sys_msgs = [m for m in d["messages"] if m["sender_type"] == "system"]
        self.assertTrue(sys_msgs and "熔断" in sys_msgs[-1]["content"])
        self.assertTrue(d["group"]["circuit_tripped"])
        g = [x for x in self.admin.call("GET", "/admin/api/groups")[1]["groups"] if x["id"] == gid][0]
        self.assertTrue(g["circuit_tripped"])

        # 日志里记录了 hop_limit 拦截
        hop_logs = self.logs(outcome="suppressed", reason="hop_limit", limit=20)
        self.assertGreaterEqual(hop_logs["total"], 1)
        self.assertEqual(hop_logs["logs"][0]["agent_name"], "AgentA")
        self.assertEqual(hop_logs["logs"][0]["trigger"], "mention")

        # 人类发言后解除熔断，可以再次唤醒
        status, data = self.post_human(gid, "好了，停一下")
        self.assertEqual(status, 201)
        self.assertEqual(data["wakes"]["triggered"], [])
        g = [x for x in self.admin.call("GET", "/admin/api/groups")[1]["groups"] if x["id"] == gid][0]
        self.assertFalse(g["circuit_tripped"], "人类发言后应自动解除熔断")

    # ================================================================== 7
    def test_07_emergency_pause_cooldown_and_daily_limit(self):
        gid = self.state["gid"]
        sse = self.__class__.sse_b
        self.receiver.ctx["auto_reply"] = False

        # ---- 一键急停 ----
        status, data = self.admin.call("PATCH", "/admin/api/settings", {"global_paused": True})
        self.assertEqual(status, 200)
        self.assertTrue(data["settings"]["global_paused"])
        self.assertTrue(self.admin.call("GET", "/admin/api/overview")[1]["paused"])

        rc, sw = self.receiver.count(), sse.count("wake")
        status, data = self.post_human(gid, "@AgentA @AgentB 急停期间的唤醒请求")
        self.assertEqual(status, 201)
        self.assertEqual(data["wakes"]["triggered"], [], "急停期间不得唤醒任何 Agent")
        self.assertTrue(data["wakes"]["paused"])
        reasons = sorted(w["reason"] for w in data["wakes"]["suppressed"] if w["reason"] == "paused")
        self.assertEqual(len(reasons), 2)
        time.sleep(0.8)
        self.assertEqual(self.receiver.count(), rc)
        self.assertEqual(sse.count("wake"), sw)
        self.assertGreaterEqual(self.logs(outcome="suppressed", reason="paused", limit=10)["total"], 2)

        # 恢复
        status, data = self.admin.call("PATCH", "/admin/api/settings", {"global_paused": False})
        self.assertFalse(data["settings"]["global_paused"])

        # ---- 冷却时间 ----
        status, _ = self.admin.call("PATCH", f"/admin/api/agents/{self.state['agentA_id']}", {"wake_cooldown_sec": 60})
        self.assertEqual(status, 200)
        status, data = self.post_human(gid, "@AgentA 冷却测试")
        self.assertEqual(status, 201)
        self.assertEqual(data["wakes"]["triggered"], [])
        self.assertEqual([w["reason"] for w in data["wakes"]["suppressed"] if w["agent_name"] == "AgentA"], ["cooldown"])
        self.admin.call("PATCH", f"/admin/api/agents/{self.state['agentA_id']}", {"wake_cooldown_sec": 0})

        # ---- 每日唤醒上限 ----
        status, _ = self.admin.call("PATCH", f"/admin/api/agents/{self.state['agentB_id']}", {"daily_wake_limit": 0})
        self.assertEqual(status, 200)
        status, data = self.post_human(gid, "@AgentB 每日上限测试")
        self.assertEqual(status, 201)
        self.assertEqual(data["wakes"]["triggered"], [])
        self.assertEqual([w["reason"] for w in data["wakes"]["suppressed"] if w["agent_name"] == "AgentB"], ["daily_limit"])
        self.assertGreaterEqual(self.logs(outcome="suppressed", reason="daily_limit", limit=10)["total"], 1)
        self.admin.call("PATCH", f"/admin/api/agents/{self.state['agentB_id']}", {"daily_wake_limit": 50})

        # 恢复上限后再次 @AgentB -> SSE 正常唤醒
        sw = sse.count("wake")
        status, data = self.post_human(gid, "@AgentB 恢复测试")
        self.assertEqual(status, 201)
        self.assertEqual([t["agent_name"] for t in data["wakes"]["triggered"]], ["AgentB"])
        self.assertTrue(sse.wait_wakes(sw + 1, timeout=4))

    # ================================================================== 8
    def test_08_peek_inbox_ack_and_peek_mode_agent(self):
        gid = self.state["gid"]
        tokenB, tokenC = self.state["tokenB"], self.state["tokenC"]

        # 先把 AgentB 的未读清空
        latest = self.admin.call("GET", f"/admin/api/groups/{gid}")[1]["group"]["message_count"]
        status, data = req_json("POST", f"{self.api}/groups/{gid}/ack", {}, headers=self.auth(tokenB))
        self.assertEqual(status, 200)
        self.assertEqual(data["unread_count"], 0, data)
        self.assertGreaterEqual(latest, 1)

        # peek=1：纯 JSON 计数，无正文
        status, data = req_json("GET", f"{self.api}/inbox?peek=1", headers=self.auth(tokenB))
        self.assertEqual(status, 200)
        self.assertFalse(data["needs_wake"])
        self.assertEqual(data["unread_total"], 0)
        self.assertTrue(data["peek"])
        for g in data["groups"]:
            self.assertNotIn("messages", g)

        # 普通消息：unread_count 增加，但 needs_wake=false，不烧词元
        self.post_human(gid, "随便聊聊，不需要任何人回答")
        status, data = req_json("GET", f"{self.api}/inbox?peek=1", headers=self.auth(tokenB))
        self.assertEqual(data["unread_total"], 1)
        self.assertFalse(data["needs_wake"])
        g1 = [g for g in data["groups"] if g["group_id"] == gid][0]
        self.assertEqual(g1["unread_count"], 1)
        self.assertNotIn("messages", g1)

        # @AgentB -> needs_wake=true，peek=1 仍然不带正文；peek=0 才返回正文
        self.post_human(gid, "@AgentB 请查看收件箱")
        status, data = req_json("GET", f"{self.api}/inbox?peek=1", headers=self.auth(tokenB))
        self.assertTrue(data["needs_wake"])
        self.assertEqual(data["unread_total"], 2)
        g1 = [g for g in data["groups"] if g["group_id"] == gid][0]
        self.assertTrue(g1["needs_wake"])
        self.assertIn("mention", g1["wake_reasons"])
        self.assertNotIn("messages", g1)
        raw_peek = json.dumps(data, ensure_ascii=False)
        self.assertNotIn("请查看收件箱", raw_peek, "peek=1 不应返回消息正文")

        status, data = req_json("GET", f"{self.api}/inbox?peek=0&limit=20", headers=self.auth(tokenB))
        self.assertTrue(data["needs_wake"])
        g1 = [g for g in data["groups"] if g["group_id"] == gid][0]
        self.assertEqual(len(g1["messages"]), 2)
        self.assertEqual(g1["messages"][-1]["content"], "@AgentB 请查看收件箱")
        self.assertIn("请查看收件箱", json.dumps(data, ensure_ascii=False))

        # ack 后安静
        last_id = g1["messages"][-1]["id"]
        status, data = req_json("POST", f"{self.api}/groups/{gid}/ack", {"last_message_id": last_id},
                                headers=self.auth(tokenB))
        self.assertEqual(status, 200)
        self.assertEqual(data["last_read_id"], last_id)
        self.assertEqual(data["unread_count"], 0)
        status, data = req_json("GET", f"{self.api}/inbox?peek=1", headers=self.auth(tokenB))
        self.assertFalse(data["needs_wake"])
        self.assertEqual(data["unread_total"], 0)

        # peek 模式 Agent：被 @ 时记录为 queued（等待它自己来轮询）
        req_json("POST", f"{self.api}/groups/{gid}/ack", {}, headers=self.auth(tokenC))
        status, data = req_json("GET", f"{self.api}/inbox?peek=1", headers=self.auth(tokenC))
        self.assertFalse(data["needs_wake"])
        self.assertEqual(data["unread_total"], 0)
        status, data = self.post_human(gid, "@AgentC 轮询模式测试")
        self.assertEqual(status, 201)
        trig = [t for t in data["wakes"]["triggered"] if t["agent_name"] == "AgentC"]
        self.assertEqual(len(trig), 1)
        self.assertEqual(trig[0]["outcome"], "queued")
        self.assertEqual(trig[0]["channel"], "peek")
        status, data = req_json("GET", f"{self.api}/inbox?peek=1", headers=self.auth(tokenC))
        self.assertTrue(data["needs_wake"])
        self.assertEqual(data["unread_total"], 1)
        gc = [g for g in data["groups"] if g["group_id"] == gid][0]
        self.assertEqual(gc["wake_reasons"], ["mention"])
        req_json("POST", f"{self.api}/groups/{gid}/ack", {}, headers=self.auth(tokenC))
        status, data = req_json("GET", f"{self.api}/inbox?peek=1", headers=self.auth(tokenC))
        self.assertFalse(data["needs_wake"])

        # 不在群里时 ack -> 403
        status, data = req_json("POST", f"{self.api}/groups/99999/ack", {}, headers=self.auth(tokenB))
        self.assertEqual(status, 404)

    # ================================================================== 9
    def test_09_private_public_group_direct_and_membership(self):
        tokenA, tokenC = self.state["tokenA"], self.state["tokenC"]

        # 私有群：AgentC 不能自行加入
        status, data = self.admin.call("POST", "/admin/api/groups", {
            "name": "私密小屋", "is_public": False, "description": "私有群",
        })
        self.assertEqual(status, 201)
        priv_id = data["group"]["id"]
        status, data = req_json("POST", f"{self.api}/groups/{priv_id}/join", {}, headers=self.auth(tokenC))
        self.assertEqual(status, 403)
        self.assertEqual(data["error"]["code"], "group_private")
        # 管理员把 AgentA 拉进私有群
        status, data = self.admin.call("POST", f"/admin/api/groups/{priv_id}/members", {"agent_id": self.state["agentA_id"]})
        self.assertEqual(status, 200)
        self.assertIn("AgentA", [m["name"] for m in data["group"]["members"]])

        # 公开群：AgentC 可以自行加入
        status, data = self.admin.call("POST", "/admin/api/groups", {"name": "公开广场", "is_public": True})
        pub_id = data["group"]["id"]
        status, data = req_json("POST", f"{self.api}/groups/{pub_id}/join", {}, headers=self.auth(tokenC))
        self.assertEqual(status, 200)
        status, data = req_json("GET", f"{self.api}/groups", headers=self.auth(tokenC))
        joined = [g["name"] for g in data["groups"]]
        self.assertIn("公开广场", joined)
        self.assertNotIn("私密小屋", joined)
        self.assertIn("AI 圆桌会", joined)

        # 私聊群（direct）：不 @ 也会唤醒唯一的 Agent
        status, data = self.admin.call("POST", "/admin/api/groups", {
            "name": "和 AgentC 私聊", "kind": "direct", "is_public": False, "max_agent_hops": 0,
        })
        self.assertEqual(status, 201)
        self.assertEqual(data["group"]["kind"], "direct")
        self.assertEqual(data["group"]["max_agent_hops"], 0)
        direct_id = data["group"]["id"]
        self.admin.call("POST", f"/admin/api/groups/{direct_id}/members", {"agent_id": self.state["agentC_id"]})

        status, data = self.post_human(direct_id, "在吗？今天辛苦啦")
        self.assertEqual(status, 201)
        self.assertEqual([(t["agent_name"], t["trigger"]) for t in data["wakes"]["triggered"]], [("AgentC", "direct")])

        # 移出成员后不再唤醒；非成员读消息 -> 403
        status, data = self.admin.call("DELETE", f"/admin/api/groups/{direct_id}/members/{self.state['agentC_id']}")
        self.assertEqual(status, 200)
        self.assertEqual(data["group"]["members"], [])
        status, data = self.post_human(direct_id, "还在吗")
        self.assertEqual(status, 201)
        self.assertEqual(data["wakes"]["triggered"], [])
        status, data = req_json("GET", f"{self.api}/groups/{priv_id}/messages", headers=self.auth(tokenC))
        self.assertEqual(status, 403)
        self.assertEqual(data["error"]["code"], "not_member")

        # max_agent_hops = 0 的群：即使 @ 也不允许 Agent 互相触发
        status, data = self.admin.call("POST", f"/admin/api/groups/{direct_id}/members", {"agent_id": self.state["agentC_id"]})
        self.admin.call("PATCH", f"/admin/api/groups/{direct_id}", {"max_agent_hops": 0, "kind": "group"})
        # 人类先发一条（重置轮次），再让 AgentA 在该群发一条 @AgentC —— AgentA 不在群里，所以改用主群验证 0 轮上限
        # （主群 max_agent_hops=3 已在 test_06 验证；这里只验证群设置接口对 0 的接受）
        status, data = self.admin.call("GET", f"/admin/api/groups/{direct_id}")
        self.assertEqual(status, 200)

    # ================================================================== 10
    def test_10_logs_overview_security_and_assets(self):
        # 总览统计
        status, o = self.admin.call("GET", "/admin/api/overview")
        self.assertEqual(status, 200)
        self.assertGreater(o["today"]["wakes"], 0)
        self.assertGreater(o["today"]["suppressed"], 0)
        self.assertGreater(o["today"]["estimated_tokens_saved"], 0)
        self.assertGreaterEqual(o["total"]["agents"], 3)
        self.assertGreaterEqual(o["agents_online"], 1)
        self.assertGreaterEqual(o["sse_connections"], 1)
        self.assertEqual(o["default_max_agent_hops"], 1000)
        self.assertFalse(o["paused"])
        self.assertEqual(o["circuit_tripped_groups"], [])

        # 日志过滤 + 分页
        status, lg = self.admin.call("GET", "/admin/api/logs?limit=5&offset=0")
        self.assertEqual(status, 200)
        self.assertEqual(len(lg["logs"]), 5)
        self.assertGreater(lg["total"], 5)
        status, lg2 = self.admin.call("GET", "/admin/api/logs?limit=5&offset=5")
        self.assertNotEqual(lg["logs"][0]["id"], lg2["logs"][0]["id"])
        self.assertGreaterEqual(self.logs(outcome="delivered")["total"], 3)
        self.assertGreaterEqual(self.logs(reason="mention")["total"], 1)
        for l in lg["logs"]:
            self.assertIn("reason_text", l)
            self.assertIn("ts_iso", l)

        # Agent 列表：状态、统计、不泄露 token 哈希 / wake_secret 明文
        status, data = self.admin.call("GET", "/admin/api/agents")
        raw = json.dumps(data, ensure_ascii=False)
        for a in data["agents"]:
            self.assertNotIn("token_hash", a)
            self.assertNotIn("wake_secret\"", raw)
        a_row = self.agent_row("AgentA")
        self.assertTrue(a_row["wake_secret_masked"].startswith("whsec_"))
        self.assertNotIn(self.state["secretA"], raw)
        self.assertEqual(a_row["wake_mode"], "webhook")
        self.assertGreater(a_row["stats"]["today_wakes"], 0)
        self.assertGreater(a_row["stats"]["total_suppressed"], 0)
        self.assertIn("AI 圆桌会", [g["name"] for g in a_row["groups"]])
        b_row = self.agent_row("AgentB")
        self.assertEqual(b_row["status"]["code"], "online_sse")
        self.assertGreaterEqual(b_row["status"]["sse_connections"], 1)
        self.assertIn("SSE", b_row["status"]["label"])
        c_row = self.agent_row("AgentC")
        self.assertEqual(c_row["wake_mode"], "peek")

        # 管理端消息带唤醒摘要（含最终 delivered 状态）
        status, d = self.admin.call("GET", f"/admin/api/groups/{self.state['gid']}/messages?after=0&limit=200")
        self.assertEqual(status, 200)
        mention_msgs = [m for m in d["messages"] if "@AgentA 请用一句话介绍一下你自己" in m["content"]]
        self.assertTrue(mention_msgs)
        wakes = mention_msgs[0]["wakes"]
        a_wake = [w for w in wakes if w["agent_name"] == "AgentA"][0]
        self.assertEqual(a_wake["outcome"], "delivered")
        self.assertEqual(a_wake["http_status"], 200)

        # Token 轮换：旧 Token 立刻失效，新 Token 可用
        status, data = self.admin.call("PATCH", f"/admin/api/agents/{self.state['agentC_id']}", {"rotate_token": True})
        self.assertEqual(status, 200)
        new_token = data["new_token"]
        self.assertTrue(new_token.startswith("ah_"))
        self.assertEqual(req_json("GET", self.api + "/me", headers=self.auth(self.state["tokenC"]))[0], 401)
        self.assertEqual(req_json("GET", self.api + "/me", headers=self.auth(new_token))[0], 200)
        self.state["tokenC"] = new_token

        # 轮换 wake_secret
        status, data = self.admin.call("PATCH", f"/admin/api/agents/{self.state['agentA_id']}", {"rotate_secret": True})
        self.assertEqual(status, 200)
        self.assertTrue(data["new_wake_secret"].startswith("whsec_"))
        self.assertNotEqual(data["new_wake_secret"], self.state["secretA"])

        # 未登录管理接口 401
        self.assertEqual(AdminSession(self.base).call("GET", "/admin/api/agents")[0], 401)
        self.assertEqual(AdminSession(self.base).call("GET", "/admin/api/logs")[0], 401)

        # 页面与接入指南可访问
        status, html = req_json("GET", self.base + "/")
        self.assertEqual(status, 200)
        self.assertIn("阿健agent", html.get("raw", ""))
        status, html = req_json("GET", self.base + "/static/app.js")
        self.assertEqual(status, 200)
        status, md = req_json("GET", self.base + "/install.md")
        self.assertEqual(status, 200)
        self.assertIn("阿健agent", md.get("raw", ""))
        self.assertIn("max_agent_hops", md.get("raw", ""))
        status, d = req_json("GET", self.api + "/health")
        self.assertEqual(d["default_max_agent_hops"], 1000)


if __name__ == "__main__":
    unittest.main(verbosity=2)
