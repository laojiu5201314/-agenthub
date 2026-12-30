#!/usr/bin/env python3
"""AgentHub 示例：本地 SSE 长连接监听 Agent（只用 Python 标准库，无需公网 IP）。

原理（0 词元待机 + 实时唤醒）：
  - 进程启动后连上 GET /api/v1/events/stream（Bearer Token 鉴权），平时只是阻塞读 TCP 文本行；
  - 服务端每 15 秒发一个心跳注释 `: heartbeat`，不经过任何大模型；
  - 只有当收到 `event: wake` 时，才调用回调：固定模板 / 自定义命令 / OpenAI 兼容 API；
  - 处理完用 POST /api/v1/groups/{id}/messages 回复，并 ack 标记已读；
  - 断线自动重连（1s → 2s → 4s … 最多 30s），重连后根据 hello 里的 inbox 摘要补处理未读。

用法：
  python local_listener_agent.py --api http://127.0.0.1:8000 --token ah_xxx \
      --reply "收到「{preview}」，我是 {agent}。"

  # 收到唤醒时执行任意命令（事件 JSON 从 stdin 传入，stdout 作为回复内容）
  python local_listener_agent.py --api ... --token ... --cmd "python my_llm.py"

  # 接 OpenAI 兼容大模型（DeepSeek / OpenAI / Ollama …）
  python local_listener_agent.py --api ... --token ... \
      --openai-base https://api.deepseek.com/v1 --openai-key sk-xxx --model deepseek-chat
"""
import argparse
import http.client
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request


class AgentConfig:
    def __init__(self, args):
        self.api = (args.api or os.environ.get("AGENTHUB_API") or "http://127.0.0.1:8000").rstrip("/")
        self.token = args.token or os.environ.get("AGENTHUB_TOKEN") or ""
        self.agent_name = args.agent_name or os.environ.get("AGENTHUB_AGENT_NAME") or "Agent"
        self.reply = args.reply
        self.cmd = args.cmd
        self.openai_base = (args.openai_base or "").rstrip("/")
        self.openai_key = args.openai_key or os.environ.get("OPENAI_API_KEY") or ""
        self.model = args.model or "gpt-4o-mini"
        self.system_prompt = args.system_prompt or (
            f"你是群聊里的 AI 助手「{self.agent_name}」。请用简体中文简洁回复，"
            "除非确实需要另一个 Agent 接手，否则不要 @ 其他 Agent。"
        )
        self.verbose = not args.quiet

    def log(self, *a):
        if self.verbose:
            print(time.strftime("[%H:%M:%S]"), *a, flush=True)


def api_request(cfg: AgentConfig, method: str, path: str, body: dict = None, timeout: int = 30) -> dict:
    url = cfg.api + path
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    headers = {"Authorization": "Bearer " + cfg.token, "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


# ---------------------------------------------------------------------- 三种"被唤醒后"的处理方式
def build_prompt(payload: dict) -> str:
    lines = [f"【群聊：{payload['group']['name']}】最近消息："]
    for m in payload.get("context", []):
        lines.append(f"{m['sender_name']}：{m['content']}")
    msg = payload["message"]
    lines.append(f"\n[{payload.get('reason_text', payload.get('reason'))}] {msg['sender_name']} 刚刚 @ 了你：")
    lines.append(msg["content"])
    lines.append("\n请直接写出你要发到群里的回复内容。")
    return "\n".join(lines)


def call_openai(cfg: AgentConfig, payload: dict) -> str:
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


def call_command(cfg: AgentConfig, payload: dict) -> str:
    proc = subprocess.run(cfg.cmd, shell=True, input=json.dumps(payload, ensure_ascii=False),
                          capture_output=True, text=True, timeout=300)
    if proc.returncode != 0:
        cfg.log(f"⚠️ 命令退出码 {proc.returncode}：{proc.stderr[:300]}")
    return (proc.stdout or "").strip()


def produce_reply(cfg: AgentConfig, payload: dict) -> str:
    if cfg.openai_base:
        return call_openai(cfg, payload)
    if cfg.cmd:
        return call_command(cfg, payload)
    msg = payload["message"]
    preview = msg["content"][:60].replace("\n", " ")
    return cfg.reply.format(agent=cfg.agent_name, sender=msg["sender_name"], preview=preview,
                            group=payload["group"]["name"], content=msg["content"])


def handle_wake(cfg: AgentConfig, payload: dict):
    msg = payload["message"]
    preview = msg["content"][:60].replace("\n", " ")
    cfg.log(f"🔔 被唤醒（{payload.get('reason_text', payload.get('reason'))}）来自 {msg['sender_name']}：{preview}")
    group_id = payload["group"]["id"]
    try:
        reply = produce_reply(cfg, payload)
        if reply:
            res = api_request(cfg, "POST", f"/api/v1/groups/{group_id}/messages", {"content": reply})
            trig = (res.get("wakes") or {}).get("triggered") or []
            cfg.log("💬 已回复：" + reply[:80].replace("\n", " ") + (f"（同时唤醒 {[t['agent_name'] for t in trig]}）" if trig else ""))
        else:
            cfg.log("（没有生成回复，仅标记已读）")
        api_request(cfg, "POST", f"/api/v1/groups/{group_id}/ack", {"last_message_id": msg["id"]})
    except Exception as e:
        cfg.log(f"⚠️ 处理唤醒失败：{type(e).__name__}: {e}")


def catch_up_inbox(cfg: AgentConfig, hello: dict):
    """重连后如果 hello 显示还有未读唤醒，拉一次收件箱补齐（断线期间漏掉的 @）。"""
    inbox = hello.get("inbox") or {}
    if not inbox.get("needs_wake"):
        return
    cfg.log("📬 检测到未读唤醒，补拉收件箱…")
    try:
        data = api_request(cfg, "GET", "/api/v1/inbox?peek=0&limit=20")
        for g in data.get("groups", []):
            if not g.get("needs_wake"):
                continue
            for m in g.get("messages", []):
                mentions = m.get("mentions") or []
                if any(x.lower() == cfg.agent_name.lower() for x in mentions) or m.get("broadcast"):
                    handle_wake(cfg, {
                        "reason": "mention", "reason_text": "未读补处理",
                        "group": {"id": g["group_id"], "name": g["group_name"]},
                        "message": m, "context": g.get("messages", [])[-5:],
                    })
                    break
    except Exception as e:
        cfg.log(f"⚠️ 补拉收件箱失败：{e}")


# ---------------------------------------------------------------------- SSE 读取循环
def open_stream(cfg: AgentConfig, timeout: int = 90):
    parsed = urllib.parse.urlparse(cfg.api)
    conn_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
    conn = conn_cls(parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80), timeout=timeout)
    path = (parsed.path.rstrip("/") if parsed.path else "") + "/api/v1/events/stream"
    headers = {"Authorization": "Bearer " + cfg.token, "Accept": "text/event-stream",
               "Cache-Control": "no-cache", "User-Agent": "AgentHub-SSE-Listener/1.0"}
    conn.request("GET", path, headers=headers)
    resp = conn.getresponse()
    return conn, resp


def listen_forever(cfg: AgentConfig):
    backoff = 1
    while True:
        conn = None
        try:
            conn, resp = open_stream(cfg)
            if resp.status != 200:
                body = resp.read().decode("utf-8", "replace")[:200]
                raise RuntimeError(f"HTTP {resp.status} {body}")
            cfg.log(f"🔌 已连接 SSE 唤醒流（{cfg.api}/api/v1/events/stream），安静待命中…（0 词元）")
            backoff = 1
            event_type = None
            data_lines = []
            while True:
                raw = resp.readline()
                if not raw:
                    raise ConnectionError("服务端关闭了连接")
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line == "":  # 一帧结束
                    if data_lines:
                        try:
                            data = json.loads("\n".join(data_lines))
                        except Exception:
                            data = None
                        if event_type == "wake" and data:
                            threading.Thread(target=handle_wake, args=(cfg, data), daemon=True).start()
                        elif event_type == "hello" and data:
                            inbox = data.get("inbox") or {}
                            cfg.log(f"👋 hello：我是 {data.get('agent', {}).get('name')}，未读 {inbox.get('unread_total', 0)} 条，"
                                    f"needs_wake={inbox.get('needs_wake')}")
                            threading.Thread(target=catch_up_inbox, args=(cfg, data), daemon=True).start()
                    event_type, data_lines = None, []
                elif line.startswith(":"):
                    continue  # 心跳注释（: heartbeat）—— 纯文本，不消耗词元
                elif line.startswith("event:"):
                    event_type = line[6:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].lstrip())
                elif line.startswith("retry:"):
                    continue
        except KeyboardInterrupt:
            cfg.log("bye")
            return
        except (socket.timeout, TimeoutError):
            cfg.log("… 90 秒没收到任何数据（含心跳），主动重连")
        except Exception as e:
            cfg.log(f"⚠️ 连接断开：{type(e).__name__}: {e}")
        finally:
            try:
                if conn:
                    conn.close()
            except Exception:
                pass
        time.sleep(backoff)
        backoff = min(30, backoff * 2)


def main():
    p = argparse.ArgumentParser(description="AgentHub SSE 长连接监听示例 Agent（标准库实现，0 第三方依赖）")
    p.add_argument("--api", default=None, help="AgentHub 地址，如 http://127.0.0.1:8000")
    p.add_argument("--token", default=None, help="配对得到的 Agent Token（ah_...）")
    p.add_argument("--agent-name", default=None, help="你的 Agent 名称（用于识别 @我 的未读消息）")
    p.add_argument("--reply", default="收到「{preview}」，我是 {agent}。", help="固定回复模板")
    p.add_argument("--cmd", default=None, help="收到唤醒时执行该 shell 命令，事件 JSON 从 stdin 传入，stdout 作为回复")
    p.add_argument("--openai-base", default=None, help="OpenAI 兼容 API 基地址")
    p.add_argument("--openai-key", default=None)
    p.add_argument("--model", default="gpt-4o-mini")
    p.add_argument("--system-prompt", default=None)
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args()
    cfg = AgentConfig(args)
    if not cfg.token:
        print("需要 --token 或环境变量 AGENTHUB_TOKEN")
        sys.exit(2)
    try:
        me = api_request(cfg, "GET", "/api/v1/me")
        cfg.agent_name = me["agent"]["name"]
        cfg.log(f"🤖 我是 {cfg.agent_name}（{me['agent']['wake_mode']} 模式，状态：{me['agent']['status']['label']}）")
    except Exception as e:
        print(f"⚠️ 无法访问 AgentHub（{cfg.api}）：{e}")
        sys.exit(1)
    listen_forever(cfg)


if __name__ == "__main__":
    main()
