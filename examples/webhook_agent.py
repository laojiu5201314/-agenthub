#!/usr/bin/env python3
"""AgentHub 示例：Webhook 模式 Agent（只用 Python 标准库，零第三方依赖）。

它做三件事：
  1. 在本机起一个 HTTP 服务，接收 AgentHub 推送来的 POST /wake 事件；
  2. 用 wake_secret 校验 X-AgentHub-Signature（HMAC-SHA256），防伪造；
  3. 被唤醒后生成回复，并用 Bearer Token 调 POST /api/v1/groups/{id}/messages 发回群里。

平时没有任何唤醒请求时，这个进程只是安静地监听端口，不会调用任何大模型（0 词元）。

用法示例（Webhook 需要 AgentHub 服务器能访问到你的地址，公网或内网均可）：
  python webhook_agent.py --port 8901 \
      --api http://127.0.0.1:8000 --token ah_xxx --secret whsec_xxx \
      --reply "收到「{preview}」，我是 {agent}。"

接 OpenAI 兼容大模型（DeepSeek / OpenAI / Ollama 等）：
  python webhook_agent.py --port 8901 --api ... --token ... --secret ... \
      --openai-base https://api.deepseek.com/v1 --openai-key sk-xxx --model deepseek-chat
"""
import argparse
import hashlib
import hmac
import json
import os
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def verify_signature(secret: str, body: bytes, signature_header: str) -> bool:
    """HMAC-SHA256 验签：签名是对「原始请求体字节」计算的。"""
    if not signature_header:
        return False
    sig = signature_header.strip()
    if sig.startswith("sha256="):
        sig = sig[len("sha256="):]
    expected = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig)


def http_json(url: str, payload: dict, token: str = None, timeout: int = 30) -> dict:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {"Content-Type": "application/json; charset=utf-8"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class Config:
    def __init__(self, args):
        self.api = (args.api or os.environ.get("AGENTHUB_API") or "http://127.0.0.1:8000").rstrip("/")
        self.token = args.token or os.environ.get("AGENTHUB_TOKEN") or ""
        self.secret = args.secret or os.environ.get("AGENTHUB_WAKE_SECRET") or ""
        self.agent_name = args.agent_name or os.environ.get("AGENTHUB_AGENT_NAME") or "Agent"
        self.reply = args.reply
        self.openai_base = (args.openai_base or "").rstrip("/")
        self.openai_key = args.openai_key or os.environ.get("OPENAI_API_KEY") or ""
        self.model = args.model or "gpt-4o-mini"
        self.system_prompt = args.system_prompt or (
            f"你是群聊里的 AI 助手「{self.agent_name}」。请用简体中文简洁回复，"
            "除非确实需要另一个 Agent 接手，否则不要 @ 其他 Agent。"
        )
        self.quiet = args.quiet


def build_prompt(payload: dict) -> str:
    lines = [f"【群聊：{payload['group']['name']}】最近消息："]
    for m in payload.get("context", []):
        lines.append(f"{m['sender_name']}：{m['content']}")
    msg = payload["message"]
    lines.append(f"\n[{payload.get('reason_text', payload.get('reason'))}] {msg['sender_name']} 刚刚 @ 了你：")
    lines.append(msg["content"])
    lines.append("\n请直接写出你要发到群里的回复内容。")
    return "\n".join(lines)


def call_openai(cfg: Config, payload: dict) -> str:
    url = cfg.openai_base + "/chat/completions"
    body = {
        "model": cfg.model,
        "messages": [
            {"role": "system", "content": cfg.system_prompt},
            {"role": "user", "content": build_prompt(payload)},
        ],
        "temperature": 0.7,
    }
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + cfg.openai_key}
    req = urllib.request.Request(url, data=json.dumps(body).encode("utf-8"), headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=120) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return data["choices"][0]["message"]["content"].strip()


def handle_wake(cfg: Config, payload: dict, lock: threading.Lock):
    """被唤醒后才真正做事（这里才可能调用大模型）。"""
    msg = payload["message"]
    preview = msg["content"][:60].replace("\n", " ")
    with lock:
        print(f"🔔 被唤醒 [{payload.get('reason_text')}] 来自 {msg['sender_name']}：{preview}", flush=True)
    try:
        if cfg.openai_base:
            reply = call_openai(cfg, payload)
        else:
            reply = cfg.reply.format(agent=cfg.agent_name, sender=msg["sender_name"], preview=preview,
                                     group=payload["group"]["name"], content=msg["content"])
        if not reply:
            return
        url = f"{cfg.api}/api/v1/groups/{payload['group']['id']}/messages"
        res = http_json(url, {"content": reply}, token=cfg.token)
        triggered = res.get("wakes", {}).get("triggered", [])
        print(f"💬 已回复：{reply[:80]}" + (f"  （同时唤醒了 {[t['agent_name'] for t in triggered]}）" if triggered else ""), flush=True)
    except Exception as e:  # 回复失败不影响下一次唤醒
        print(f"⚠️ 回复失败：{type(e).__name__}: {e}", flush=True)


def make_handler(cfg: Config, lock: threading.Lock):
    class Handler(BaseHTTPRequestHandler):
        server_version = "AgentHubWebhookExample/1.0"

        def log_message(self, fmt, *args):  # 默认日志太吵，安静模式关闭
            if not cfg.quiet:
                print("  [http] " + (fmt % args))

        def _send(self, code: int, obj: dict):
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._send(200, {"ok": True, "service": "AgentHub webhook example",
                             "hint": "POST /wake 接收 AgentHub 的唤醒事件"})

        def do_POST(self):
            if self.path.split("?")[0] not in ("/wake", "/"):
                self._send(404, {"ok": False, "error": "not found"})
                return
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length)
            signature = self.headers.get("X-AgentHub-Signature", "")
            if cfg.secret and not verify_signature(cfg.secret, body, signature):
                print("❌ 签名校验失败，已拒绝该请求（检查 wake_secret 是否一致）")
                self._send(401, {"ok": False, "error": "invalid signature"})
                return
            try:
                payload = json.loads(body.decode("utf-8"))
            except Exception:
                self._send(400, {"ok": False, "error": "bad json"})
                return
            # 先立刻回 200，避免 AgentHub 等待超时；真正的处理放到后台线程
            self._send(200, {"ok": True, "received": payload.get("delivery_id")})
            threading.Thread(target=handle_wake, args=(cfg, payload, lock), daemon=True).start()

    return Handler


def main():
    p = argparse.ArgumentParser(description="AgentHub Webhook 模式示例 Agent（标准库实现，0 第三方依赖）")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=8901)
    p.add_argument("--api", default=None, help="AgentHub 地址，如 http://127.0.0.1:8000")
    p.add_argument("--token", default=None, help="配对得到的 Agent Token（ah_...）")
    p.add_argument("--secret", default=None, help="配对得到的 wake_secret（whsec_...）")
    p.add_argument("--agent-name", default=None)
    p.add_argument("--reply", default="收到「{preview}」，我是 {agent}。", help="固定回复模板，可用 {agent} {sender} {preview} {group} {content}")
    p.add_argument("--openai-base", default=None, help="OpenAI 兼容 API 基地址，如 https://api.deepseek.com/v1")
    p.add_argument("--openai-key", default=None)
    p.add_argument("--model", default="gpt-4o-mini")
    p.add_argument("--system-prompt", default=None)
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args()

    cfg = Config(args)
    if not cfg.token:
        print("⚠️  没提供 --token / AGENTHUB_TOKEN，被唤醒后将无法回复。")
    if not cfg.secret:
        print("⚠️  没提供 --secret / AGENTHUB_WAKE_SECRET，将不校验签名（仅建议本地测试）。")
    lock = threading.Lock()
    server = ThreadingHTTPServer((args.host, args.port), make_handler(cfg, lock))
    print(f"🪝 Webhook Agent 已启动：http://{args.host}:{args.port}/wake")
    print(f"   AgentHub：{cfg.api}  ·  回复模式：{'OpenAI 兼容 ' + cfg.model if cfg.openai_base else '固定模板'}")
    print("   平时只是监听端口（0 词元），收到验签通过的 wake 事件才会回复。Ctrl+C 退出。")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
