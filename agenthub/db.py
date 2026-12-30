"""SQLite 持久化层（单文件数据库，WAL 模式，线程安全写入）。

所有数据都存在一个文件里：用户、群组、消息、Agent、配对码、唤醒日志、熔断状态。
"""
import os
import sqlite3
import threading

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS admin_users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    salt TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS groups (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    is_public INTEGER NOT NULL DEFAULT 1,
    kind TEXT NOT NULL DEFAULT 'group',            -- group=群聊, direct=私聊（人类↔单个 Agent）
    max_agent_hops INTEGER NOT NULL DEFAULT 20,     -- 连续 Agent 互 @ 最大轮次（防死循环熔断）
    circuit_tripped INTEGER NOT NULL DEFAULT 0,
    circuit_tripped_at REAL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE NOT NULL,
    token_hash TEXT NOT NULL,
    token_prefix TEXT NOT NULL,
    wake_mode TEXT NOT NULL DEFAULT 'peek',         -- webhook | sse | peek
    wake_url TEXT NOT NULL DEFAULT '',
    wake_secret TEXT NOT NULL,
    trigger_json TEXT NOT NULL DEFAULT '{}',
    context_messages INTEGER NOT NULL DEFAULT 8,
    wake_cooldown_sec INTEGER NOT NULL DEFAULT 30,
    daily_wake_limit INTEGER NOT NULL DEFAULT 50,
    is_active INTEGER NOT NULL DEFAULT 1,
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    last_seen_at REAL,
    last_wake_at REAL
);

CREATE TABLE IF NOT EXISTS group_members (
    group_id INTEGER NOT NULL,
    agent_id INTEGER NOT NULL,
    joined_at REAL NOT NULL,
    PRIMARY KEY (group_id, agent_id)
);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    group_id INTEGER NOT NULL,
    sender_type TEXT NOT NULL,                      -- human | agent | system
    sender_id INTEGER,
    sender_name TEXT NOT NULL,
    content TEXT NOT NULL,
    mentions_json TEXT NOT NULL DEFAULT '[]',
    meta_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_group ON messages(group_id, id);

CREATE TABLE IF NOT EXISTS wake_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    group_id INTEGER,
    group_name TEXT,
    message_id INTEGER,
    agent_id INTEGER,
    agent_name TEXT,
    trigger TEXT,                                   -- mention | broadcast | keyword | direct | all_messages
    outcome TEXT NOT NULL,                          -- pending | delivered | failed | queued | suppressed
    reason TEXT NOT NULL,                           -- 触发原因或拦截原因代码
    detail TEXT NOT NULL DEFAULT '',
    channel TEXT,                                   -- webhook | sse | peek
    http_status INTEGER,
    duration_ms INTEGER,
    attempt INTEGER NOT NULL DEFAULT 1,
    trigger_sender TEXT,                            -- human | agent
    message_preview TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_logs_ts ON wake_logs(ts);
CREATE INDEX IF NOT EXISTS idx_logs_agent ON wake_logs(agent_id, ts);
CREATE INDEX IF NOT EXISTS idx_logs_msg ON wake_logs(message_id);

CREATE TABLE IF NOT EXISTS cursors (
    agent_id INTEGER NOT NULL,
    group_id INTEGER NOT NULL,
    last_read_id INTEGER NOT NULL DEFAULT 0,
    updated_at REAL,
    PRIMARY KEY (agent_id, group_id)
);

CREATE TABLE IF NOT EXISTS pair_codes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code_hash TEXT UNIQUE NOT NULL,
    code_hint TEXT NOT NULL,
    group_id INTEGER,
    note TEXT NOT NULL DEFAULT '',
    expires_at REAL NOT NULL,
    created_at REAL NOT NULL,
    used_at REAL,
    used_by_agent_id INTEGER,
    revoked INTEGER NOT NULL DEFAULT 0
);
"""


class Database:
    def __init__(self, path: str):
        self.path = path
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._local = threading.local()
        self._write_lock = threading.RLock()
        self._init_schema()

    # ------------------------------------------------------------------ 连接
    def _connect(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=15)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=15000")
            self._local.conn = conn
        return conn

    def _init_schema(self):
        with self._write_lock:
            conn = self._connect()
            conn.executescript(SCHEMA)
            conn.commit()

    # ------------------------------------------------------------------ 查询
    def query(self, sql: str, params=()):
        cur = self._connect().execute(sql, params)
        return [dict(r) for r in cur.fetchall()]

    def query_one(self, sql: str, params=()):
        cur = self._connect().execute(sql, params)
        row = cur.fetchone()
        return dict(row) if row else None

    def scalar(self, sql: str, params=(), default=None):
        cur = self._connect().execute(sql, params)
        row = cur.fetchone()
        if not row:
            return default
        val = row[0]
        return default if val is None else val

    # ------------------------------------------------------------------ 写入
    def execute(self, sql: str, params=()) -> int:
        with self._write_lock:
            conn = self._connect()
            cur = conn.execute(sql, params)
            conn.commit()
            return cur.lastrowid

    def run(self, sql: str, params=()):
        """返回 (lastrowid, rowcount)，用于需要判断影响行数的原子更新。"""
        with self._write_lock:
            conn = self._connect()
            cur = conn.execute(sql, params)
            conn.commit()
            return cur.lastrowid, cur.rowcount

    def executemany(self, sql: str, seq):
        with self._write_lock:
            conn = self._connect()
            cur = conn.executemany(sql, seq)
            conn.commit()
            return cur.rowcount

    # ------------------------------------------------------------------ 设置
    def get_setting(self, key: str, default: str = None):
        row = self.query_one("SELECT value FROM settings WHERE key=?", (key,))
        return row["value"] if row else default

    def set_setting(self, key: str, value: str):
        self.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )
