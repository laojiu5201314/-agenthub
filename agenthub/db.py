"""持久化层：SQLite（默认，单文件 WAL）与 PostgreSQL（Neon 等云数据库）双模适配。

- 未设置环境变量 ``DATABASE_URL``（或其值不是 ``postgres://`` / ``postgresql://`` 开头）时，
  完全沿用原来的 SQLite 行为，数据都存在一个文件里（用户、群组、消息、Agent、配对码、
  唤醒日志、熔断状态）。
- 设置 ``DATABASE_URL=postgresql://...``（Neon 连接串）时，自动切换到 PostgreSQL，
  由本层把现有的 ``?`` 占位符、``INSERT OR IGNORE``、``lastrowid`` 等 SQLite 写法
  透明翻译成 PostgreSQL 语法，业务代码（core.py / api.py / admin_api.py）无需改动。
  连接针对 Neon Serverless 做了冷启动超时、SSL、断线自动重连（重试一次）和
  禁用预处理语句（兼容 PgBouncer 连接池）等处理。
"""
import os
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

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
    max_agent_hops INTEGER NOT NULL DEFAULT 1000,     -- 连续 Agent 互 @ 最大轮次（防死循环熔断）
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
    daily_wake_limit INTEGER NOT NULL DEFAULT 1000,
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

# 带自增 id 主键的表：PostgreSQL 下 INSERT 后需要 RETURNING id 才能拿到等价于
# sqlite3 cursor.lastrowid 的值（settings / group_members / cursors 没有 id 列）。
PG_ID_TABLES = frozenset({
    "admin_users",
    "groups",
    "agents",
    "messages",
    "wake_logs",
    "pair_codes",
})

# PostgreSQL 连接参数默认值（Neon Serverless 常有 1~3 秒冷启动）。
PG_DEFAULT_CONNECT_TIMEOUT = 15
PG_RETRY_ATTEMPTS = 2       # 普通查询/写入遇到断线时最多尝试次数（首次 + 重试一次）
PG_INIT_ATTEMPTS = 4        # 启动建表允许更多次重试（Neon 冷启动 / 休眠唤醒）
PG_RETRY_BACKOFF_SEC = 0.3


# ====================================================================== 工具函数
class Row:
    """兼容 sqlite3.Row 的轻量行对象：支持 row["col"] 与 row[0] 两种访问方式。"""

    __slots__ = ("_names", "_values", "_index")

    def __init__(self, names, values):
        self._names = tuple(names)
        self._values = tuple(values)
        self._index = {name: i for i, name in enumerate(self._names)}

    def __getitem__(self, key):
        if isinstance(key, str):
            return self._values[self._index[key]]
        if isinstance(key, (int, slice)):
            return self._values[key]
        raise TypeError("Row 的下标只能是列名（str）或整数下标")

    def keys(self):
        return list(self._names)

    def __iter__(self):
        return iter(self._values)

    def __len__(self):
        return len(self._values)

    def __contains__(self, key):
        return key in self._index

    def __repr__(self):
        return f"Row({dict(zip(self._names, self._values))!r})"


def is_postgres_url(url) -> bool:
    """是否是以 postgres:// 或 postgresql:// 开头的 PostgreSQL 连接串。"""
    text = (url or "").strip().lower()
    return text.startswith("postgres://") or text.startswith("postgresql://")


def normalize_postgres_url(url: str) -> str:
    """把 postgres:// 规范化为 postgresql://（psycopg 两种都认，但统一更稳妥）。"""
    text = (url or "").strip()
    if text.lower().startswith("postgres://"):
        return "postgresql://" + text[len("postgres://"):]
    return text


def prepare_pg_dsn(url: str) -> str:
    """规范化 Neon 连接串：补齐 sslmode=require 与 connect_timeout（若调用方未显式指定）。"""
    text = normalize_postgres_url(url)
    parts = urlsplit(text)
    query = parse_qsl(parts.query, keep_blank_values=True)
    keys = {k.lower() for k, _ in query}
    if "sslmode" not in keys:
        query.append(("sslmode", "require"))
    if "connect_timeout" not in keys:
        query.append(("connect_timeout", str(PG_DEFAULT_CONNECT_TIMEOUT)))
    return urlunsplit(parts._replace(query=urlencode(query)))


def translate_sql(sql: str) -> str:
    """把 SQLite 风格的 SQL 翻译成 PostgreSQL 风格：

    - ``?`` 占位符 → ``%s``（跳过单引号字符串里的问号）
    - 字面量中的 ``%`` 转义为 ``%%``（psycopg 的 format 占位符风格）
    - ``INSERT OR IGNORE INTO`` → ``INSERT INTO ... ON CONFLICT DO NOTHING``
    - ``INSERT OR REPLACE INTO t (c1, c2)`` → ``INSERT INTO ... ON CONFLICT DO UPDATE SET ...``
    """
    out = []
    i = 0
    n = len(sql)
    in_single = False
    while i < n:
        ch = sql[i]
        if in_single:
            if ch == "'":
                if i + 1 < n and sql[i + 1] == "'":
                    out.append("''")
                    i += 2
                    continue
                in_single = False
            out.append("%%" if ch == "%" else ch)
            i += 1
            continue
        if ch == "'":
            in_single = True
            out.append(ch)
            i += 1
            continue
        if ch == "?":
            out.append("%s")
            i += 1
            continue
        if ch == "%":
            out.append("%%")
            i += 1
            continue
        out.append(ch)
        i += 1
    text = "".join(out)
    return _convert_insert_or(text)


def _append_conflict_clause(sql: str, clause: str) -> str:
    """在 INSERT 语句的 RETURNING 之前（或末尾）追加 ON CONFLICT 子句。"""
    body = sql.rstrip()
    semi = ""
    if body.endswith(";"):
        semi = ";"
        body = body[:-1].rstrip()
    m = re.search(r"\bRETURNING\b", body, re.I)
    if m:
        return body[:m.start()] + clause + " " + body[m.start():] + semi
    return body + " " + clause + semi


def _convert_insert_or(text: str) -> str:
    m = re.match(r"^(\s*)INSERT\s+OR\s+IGNORE\s+INTO\b", text, re.I)
    if m:
        text = text[:m.start()] + m.group(1) + "INSERT INTO" + text[m.end():]
        return _append_conflict_clause(text, "ON CONFLICT DO NOTHING")
    m = re.match(r"^(\s*)INSERT\s+OR\s+REPLACE\s+INTO\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(([^)]*)\)", text, re.I)
    if m:
        cols = [c.strip().strip('"`') for c in m.group(3).split(",") if c.strip()]
        if cols:
            updates = ", ".join(f"{c}=EXCLUDED.{c}" for c in cols)
            clause = f"ON CONFLICT DO UPDATE SET {updates}"
        else:
            clause = "ON CONFLICT DO NOTHING"
        replaced = m.group(1) + "INSERT INTO " + m.group(2) + " (" + m.group(3) + ")" + text[m.end():]
        return _append_conflict_clause(replaced, clause)
    return text


def prepare_pg_write_sql(sql: str):
    """翻译写语句；需要自增 id 的 INSERT 追加 ``RETURNING id``。

    返回 ``(pg_sql, needs_returning)``。``needs_returning`` 为 True 时，调用方应从游标
    读取第一行的第一列作为 lastrowid。
    """
    pg_sql = translate_sql(sql)
    m = re.match(r"^\s*INSERT\s+INTO\s+[\"`]?([A-Za-z_][A-Za-z0-9_]*)", pg_sql, re.I)
    if (
        m
        and m.group(1).lower() in PG_ID_TABLES
        and not re.search(r"\bRETURNING\b", pg_sql, re.I)
    ):
        body = pg_sql.rstrip()
        semi = ""
        if body.endswith(";"):
            semi = ";"
            body = body[:-1].rstrip()
        return body + " RETURNING id" + semi, True
    return pg_sql, False


def pg_schema_from_sqlite(schema: str) -> str:
    """把 SQLite 建表脚本转成 PostgreSQL 建表脚本（幂等，可重复执行）。"""
    text = schema.replace("INTEGER PRIMARY KEY AUTOINCREMENT", "BIGSERIAL PRIMARY KEY")
    text = re.sub(r"\bREAL\b", "DOUBLE PRECISION", text)
    return text


def _has_sql_content(stmt: str) -> bool:
    """判断一段语句是否包含实际 SQL（排除纯空行和 -- 注释行）。"""
    for line in stmt.splitlines():
        bare = line.strip()
        if bare and not bare.startswith("--"):
            return True
    return False


def split_sql_statements(script: str):
    """按分号拆分 SQL 脚本（跳过字符串字面量与 -- 行注释里的分号）。"""
    stmts = []
    buf = []
    i = 0
    n = len(script)
    in_single = False
    while i < n:
        ch = script[i]
        if in_single:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and script[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_single = False
            i += 1
            continue
        if ch == "'":
            in_single = True
            buf.append(ch)
            i += 1
            continue
        if ch == "-" and i + 1 < n and script[i + 1] == "-":
            j = script.find("\n", i)
            if j == -1:
                j = n
            buf.append(script[i:j + 1] if j < n else script[i:j])
            i = j + 1 if j < n else j
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt and _has_sql_content(stmt):
                stmts.append(stmt)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail and _has_sql_content(tail):
        stmts.append(tail)
    return stmts


# ====================================================================== 数据库门面
class Database:
    """双模数据库门面：默认 SQLite，设置 PostgreSQL 的 DATABASE_URL 后自动切到 PostgreSQL。"""

    def __init__(self, path: str, database_url: str = None):
        if database_url is None:
            database_url = os.environ.get("DATABASE_URL", "")
        self.database_url = (database_url or "").strip()
        self.backend = "postgres" if is_postgres_url(self.database_url) else "sqlite"
        self.storage = self.backend
        self.path = path
        self._write_lock = threading.RLock()
        self._local = threading.local()

        if self.backend == "postgres":
            self._pg_dsn = prepare_pg_dsn(self.database_url)
            self._init_pg_schema()
        else:
            parent = os.path.dirname(os.path.abspath(path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            self._init_schema()

    # ================================================================== SQLite 连接与初始化
    def _connect(self):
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

    # ================================================================== PostgreSQL 连接与韧性
    def _pg_is_disconnect(self, exc) -> bool:
        """判断异常是否属于连接层问题（断线 / 休眠关闭 / 网络超时），这类错误可重连重试。"""
        try:
            import psycopg
        except Exception:
            return False
        classes = []
        for name in ("OperationalError", "InterfaceError"):
            cls = getattr(psycopg, name, None)
            if isinstance(cls, type):
                classes.append(cls)
        return bool(classes) and isinstance(exc, tuple(classes))

    def _pg_new_connection(self):
        try:
            import psycopg
        except ImportError as exc:  # pragma: no cover - 依赖缺失时给出明确提示
            raise RuntimeError(
                "已设置 DATABASE_URL 使用 PostgreSQL，但未安装 psycopg。"
                "请先执行：pip install 'psycopg[binary]>=3.2,<4'"
            ) from exc
        return psycopg.connect(
            self._pg_dsn,
            autocommit=True,          # 每条语句自动提交：不留 idle in transaction，Neon 可正常休眠
            prepare_threshold=None,   # 禁用预处理语句，兼容 Neon / PgBouncer 连接池
        )

    def _pg_conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is not None and (getattr(conn, "closed", False) or getattr(conn, "broken", False)):
            self._pg_discard(conn)
            conn = None
        if conn is None:
            conn = self._pg_new_connection()
            self._local.conn = conn
        return conn

    def _pg_discard(self, conn):
        try:
            conn.close()
        except Exception:
            pass
        if getattr(self._local, "conn", None) is conn:
            self._local.conn = None

    def _pg_run(self, fn, attempts: int = PG_RETRY_ATTEMPTS):
        """在线程本地连接上执行 fn(conn)；遇到断线类错误时丢弃死连接并重试一次。"""
        last_exc = None
        for attempt in range(max(1, attempts)):
            try:
                conn = self._pg_conn()
                return fn(conn)
            except Exception as exc:
                if self._pg_is_disconnect(exc):
                    conn = getattr(self._local, "conn", None)
                    if conn is not None:
                        self._pg_discard(conn)
                    last_exc = exc
                    if attempt + 1 < attempts:
                        time.sleep(PG_RETRY_BACKOFF_SEC * (attempt + 1))
                        continue
                raise
        if last_exc is not None:  # pragma: no cover - 循环内已 raise
            raise last_exc

    def _init_pg_schema(self):
        statements = split_sql_statements(pg_schema_from_sqlite(SCHEMA))

        def _do(conn):
            for stmt in statements:
                cur = conn.execute(stmt)
                try:
                    cur.close()
                except Exception:
                    pass
            return True

        with self._write_lock:
            self._pg_run(_do, attempts=PG_INIT_ATTEMPTS)

    # ================================================================== 查询
    def query(self, sql: str, params=()):
        if self.backend != "postgres":
            cur = self._connect().execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
        pg_sql = translate_sql(sql)
        args = tuple(params or ())

        def _do(conn):
            cur = conn.execute(pg_sql, args)
            try:
                names = [getattr(d, "name", d[0]) for d in (cur.description or ())]
                return [dict(Row(names, r)) for r in cur.fetchall()]
            finally:
                cur.close()

        return self._pg_run(_do)

    def query_one(self, sql: str, params=()):
        if self.backend != "postgres":
            cur = self._connect().execute(sql, params)
            row = cur.fetchone()
            return dict(row) if row else None
        pg_sql = translate_sql(sql)
        args = tuple(params or ())

        def _do(conn):
            cur = conn.execute(pg_sql, args)
            try:
                row = cur.fetchone()
                if row is None:
                    return None
                names = [getattr(d, "name", d[0]) for d in (cur.description or ())]
                return dict(Row(names, row))
            finally:
                cur.close()

        return self._pg_run(_do)

    def scalar(self, sql: str, params=(), default=None):
        if self.backend != "postgres":
            cur = self._connect().execute(sql, params)
            row = cur.fetchone()
            if not row:
                return default
            val = row[0]
            return default if val is None else val
        pg_sql = translate_sql(sql)
        args = tuple(params or ())

        def _do(conn):
            cur = conn.execute(pg_sql, args)
            try:
                row = cur.fetchone()
                if not row:
                    return default
                val = row[0]
                return default if val is None else val
            finally:
                cur.close()

        return self._pg_run(_do)

    # ================================================================== 写入
    def execute(self, sql: str, params=()) -> int:
        if self.backend != "postgres":
            with self._write_lock:
                conn = self._connect()
                cur = conn.execute(sql, params)
                conn.commit()
                return cur.lastrowid
        pg_sql, needs_returning = prepare_pg_write_sql(sql)
        args = tuple(params or ())

        def _do(conn):
            cur = conn.execute(pg_sql, args)
            try:
                if not needs_returning:
                    return None
                row = cur.fetchone()
                return row[0] if row else None
            finally:
                cur.close()

        with self._write_lock:
            return self._pg_run(_do)

    def run(self, sql: str, params=()):
        """返回 (lastrowid, rowcount)，用于需要判断影响行数的原子更新。"""
        if self.backend != "postgres":
            with self._write_lock:
                conn = self._connect()
                cur = conn.execute(sql, params)
                conn.commit()
                return cur.lastrowid, cur.rowcount
        pg_sql, needs_returning = prepare_pg_write_sql(sql)
        args = tuple(params or ())

        def _do(conn):
            cur = conn.execute(pg_sql, args)
            try:
                lastrowid = None
                if needs_returning:
                    row = cur.fetchone()
                    lastrowid = row[0] if row else None
                return lastrowid, cur.rowcount
            finally:
                cur.close()

        with self._write_lock:
            return self._pg_run(_do)

    def executemany(self, sql: str, seq):
        if self.backend != "postgres":
            with self._write_lock:
                conn = self._connect()
                cur = conn.executemany(sql, seq)
                conn.commit()
                return cur.rowcount
        pg_sql = translate_sql(sql)
        rows = [tuple(p or ()) for p in seq]

        def _do(conn):
            cur = conn.executemany(pg_sql, rows)
            try:
                rc = cur.rowcount
                return rc if rc is not None else len(rows)
            finally:
                cur.close()

        with self._write_lock:
            return self._pg_run(_do)

    def close(self):
        """关闭当前线程持有的连接（SQLite 与 PostgreSQL 都适用）。"""
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
            self._local.conn = None

    # ================================================================== 设置
    def get_setting(self, key: str, default: str = None):
        row = self.query_one("SELECT value FROM settings WHERE key=?", (key,))
        return row["value"] if row else default

    def set_setting(self, key: str, value: str):
        self.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )
