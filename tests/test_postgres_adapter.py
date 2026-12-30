#!/usr/bin/env python3
"""PostgreSQL（Neon）双模适配层单元测试。

不需要真实 PostgreSQL 实例：
- 纯函数测试：URL 规范化、DSN 参数补齐、占位符/INSERT OR IGNORE/REPLACE 翻译、
  RETURNING id 追加、建表脚本转换、Row 行对象。
- 逻辑联调测试：注入一个用内存 SQLite 模拟的 ``psycopg`` 模块（支持 %s 占位符、
  ON CONFLICT、RETURNING id 和模拟断线），验证 PostgreSQL 代码路径下的建表幂等、
  读写、断线重连、多线程并发，以及 Flask 应用经 create_app 启动后的健康检查和
  后台登录 / 建群 / 发消息完整流程。

运行：python3 -m unittest tests.test_postgres_adapter -v
"""
import json
import os
import sqlite3
import sys
import tempfile
import threading
import types
import unittest
from urllib.parse import parse_qs, urlsplit

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from agenthub import create_app  # noqa: E402
from agenthub.db import (  # noqa: E402
    Database,
    Row,
    is_postgres_url,
    normalize_postgres_url,
    pg_schema_from_sqlite,
    prepare_pg_dsn,
    prepare_pg_write_sql,
    split_sql_statements,
    translate_sql,
    SCHEMA,
)


# ====================================================================== 假的 psycopg（SQLite 模拟）
class FakeOperationalError(Exception):
    pass


class FakeInterfaceError(Exception):
    pass


class _FakeColumn:
    def __init__(self, name):
        self.name = name

    def __getitem__(self, idx):
        return self.name


class _FakeCursor:
    def __init__(self, cur, rowcount=None):
        self._cur = cur
        self._rowcount = rowcount

    @property
    def description(self):
        desc = self._cur.description
        if desc is None:
            return None
        return [_FakeColumn(d[0]) for d in desc]

    @property
    def rowcount(self):
        if self._rowcount is not None:
            return self._rowcount
        return self._cur.rowcount

    def fetchone(self):
        return self._cur.fetchone()

    def fetchall(self):
        return self._cur.fetchall()

    def close(self):
        self._cur.close()


def _pg_to_sqlite_sql(sql: str) -> str:
    """把 psycopg 的 %s / %% 占位符还原成 SQLite 的 ? / %；建表类型还原成 SQLite 可用。"""
    out = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch == "%" and i + 1 < n and sql[i + 1] in ("s", "%"):
            out.append("?" if sql[i + 1] == "s" else "%")
            i += 2
            continue
        out.append(ch)
        i += 1
    conv = "".join(out)
    conv = conv.replace("BIGSERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT")
    conv = conv.replace("DOUBLE PRECISION", "REAL")
    return conv


class FakePsycopg:
    """用内存 SQLite 模拟 psycopg 模块，用来走通真实的 PostgreSQL 调用路径。"""

    def __init__(self):
        self.sqlite = sqlite3.connect("file:fake_neon_db?mode=memory&cache=shared", uri=True, check_same_thread=False)
        self.sqlite.row_factory = None
        # 每次 FakePsycopg 新建时清空共享库，避免不同测试实例互相干扰
        self.sqlite.execute("PRAGMA writable_schema=ON")
        self.lock = threading.Lock()
        self.connect_calls = []
        self.fail_next_connect = 0
        self.fail_next_execute = 0
        self.module = types.ModuleType("psycopg")
        self.module.connect = self._connect
        self.module.OperationalError = FakeOperationalError
        self.module.InterfaceError = FakeInterfaceError
        self._reset_db()

    def _reset_db(self):
        rows = self.sqlite.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
        for (name,) in rows:
            self.sqlite.execute(f'DROP TABLE IF EXISTS "{name}"')
        self.sqlite.commit()

    def _connect(self, dsn, **kwargs):
        if self.fail_next_connect > 0:
            self.fail_next_connect -= 1
            raise FakeOperationalError("could not connect (simulated Neon cold start)")
        self.connect_calls.append((dsn, kwargs))
        return _FakeConnection(self)


class _FakeConnection:
    def __init__(self, owner: FakePsycopg):
        self.owner = owner
        self.closed = False
        self.broken = False

    def execute(self, sql, params=()):
        with self.owner.lock:
            if self.broken or self.closed:
                raise FakeOperationalError("connection is closed/broken")
            if self.owner.fail_next_execute > 0:
                self.owner.fail_next_execute -= 1
                self.broken = True
                raise FakeOperationalError("server closed the connection unexpectedly")
            cur = self.owner.sqlite.execute(_pg_to_sqlite_sql(sql), tuple(params or ()))
            return _FakeCursor(cur)

    def executemany(self, sql, seq):
        with self.owner.lock:
            if self.broken or self.closed:
                raise FakeOperationalError("connection is closed/broken")
            conv = _pg_to_sqlite_sql(sql)
            rc = 0
            cur = None
            for params in seq:
                cur = self.owner.sqlite.execute(conv, tuple(params or ()))
                rc += cur.rowcount
            return _FakeCursor(cur if cur is not None else self.owner.sqlite.execute("SELECT 1"), rowcount=rc)

    def close(self):
        self.closed = True


class FakePsycopgContext:
    """with 语句上下文：临时把假 psycopg 塞进 sys.modules["psycopg"]。"""

    def __enter__(self) -> FakePsycopg:
        self.fake = FakePsycopg()
        self._saved = sys.modules.get("psycopg")
        sys.modules["psycopg"] = self.fake.module
        return self.fake

    def __exit__(self, exc_type, exc, tb):
        if self._saved is None:
            sys.modules.pop("psycopg", None)
        else:
            sys.modules["psycopg"] = self._saved
        try:
            self.fake.sqlite.close()
        except Exception:
            pass
        return False


FAKE_NEON_URL = (
    "postgres://demo_user:demo_password@ep-demo-12345.ap-southeast-1.aws.neon.tech/neondb"
    "?sslmode=require&channel_binding=require"
)


# ====================================================================== 纯函数测试
class TranslationTests(unittest.TestCase):
    def test_is_postgres_url(self):
        self.assertTrue(is_postgres_url("postgres://u:p@h/db"))
        self.assertTrue(is_postgres_url("postgresql://u:p@h/db"))
        self.assertTrue(is_postgres_url("  POSTGRESQL://u:p@h/db  "))
        self.assertFalse(is_postgres_url(""))
        self.assertFalse(is_postgres_url(None))
        self.assertFalse(is_postgres_url("sqlite:///tmp/x.db"))
        self.assertFalse(is_postgres_url("mysql://u:p@h/db"))

    def test_normalize_postgres_url(self):
        self.assertEqual(normalize_postgres_url("postgres://u:p@h/db"), "postgresql://u:p@h/db")
        self.assertEqual(normalize_postgres_url("postgresql://u:p@h/db"), "postgresql://u:p@h/db")
        self.assertEqual(normalize_postgres_url("  postgres://u:p@h/db  "), "postgresql://u:p@h/db")

    def test_prepare_pg_dsn_adds_ssl_and_timeout(self):
        dsn = prepare_pg_dsn("postgres://u:p@h.example.com/db")
        self.assertTrue(dsn.startswith("postgresql://u:p@h.example.com/db?"))
        q = parse_qs(urlsplit(dsn).query)
        self.assertEqual(q["sslmode"], ["require"])
        self.assertEqual(q["connect_timeout"], ["15"])

    def test_prepare_pg_dsn_keeps_explicit_params(self):
        dsn = prepare_pg_dsn("postgresql://u:p@h/db?sslmode=verify-full&connect_timeout=5&channel_binding=require")
        q = parse_qs(urlsplit(dsn).query)
        self.assertEqual(q["sslmode"], ["verify-full"])
        self.assertEqual(q["connect_timeout"], ["5"])
        self.assertEqual(q["channel_binding"], ["require"])

    def test_prepare_pg_dsn_preserves_encoded_password(self):
        dsn = prepare_pg_dsn("postgres://u:p%40ss%23word@h/db")
        self.assertIn("p%40ss%23word", dsn)
        self.assertEqual(urlsplit(dsn).hostname, "h")

    def test_translate_placeholders(self):
        self.assertEqual(
            translate_sql("SELECT * FROM messages WHERE group_id=? AND id>? ORDER BY id LIMIT ?"),
            "SELECT * FROM messages WHERE group_id=%s AND id>%s ORDER BY id LIMIT %s",
        )

    def test_translate_skips_question_mark_in_literal_and_escapes_percent(self):
        sql = "SELECT * FROM groups WHERE kind='group' AND name='what?''s%' AND id=?"
        out = translate_sql(sql)
        self.assertEqual(out, "SELECT * FROM groups WHERE kind='group' AND name='what?''s%%' AND id=%s")

    def test_translate_insert_or_ignore(self):
        sql = "INSERT OR IGNORE INTO group_members (group_id, agent_id, joined_at) VALUES (?,?,?)"
        out = translate_sql(sql)
        self.assertEqual(
            out,
            "INSERT INTO group_members (group_id, agent_id, joined_at) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
        )

    def test_translate_insert_or_replace(self):
        sql = "INSERT OR REPLACE INTO settings (key, value) VALUES (?,?)"
        out = translate_sql(sql)
        self.assertEqual(
            out,
            "INSERT INTO settings (key, value) VALUES (%s,%s) "
            "ON CONFLICT DO UPDATE SET key=EXCLUDED.key, value=EXCLUDED.value",
        )

    def test_translate_on_conflict_upsert_untouched(self):
        sql = (
            "INSERT INTO settings (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
        )
        out = translate_sql(sql)
        self.assertEqual(
            out,
            "INSERT INTO settings (key, value) VALUES (%s, %s) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        )

    def test_prepare_pg_write_sql_adds_returning_for_id_tables(self):
        sql = "INSERT INTO messages (group_id, content) VALUES (?, ?)"
        pg, needs = prepare_pg_write_sql(sql)
        self.assertTrue(needs)
        self.assertTrue(pg.endswith("RETURNING id"), pg)
        self.assertEqual(pg.count("RETURNING"), 1)

    def test_prepare_pg_write_sql_skips_returning_for_non_id_tables(self):
        for sql in (
            "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            "INSERT OR IGNORE INTO group_members (group_id, agent_id, joined_at) VALUES (?,?,?)",
            "INSERT INTO cursors (agent_id, group_id, last_read_id, updated_at) VALUES (?,?,?,?)",
        ):
            pg, needs = prepare_pg_write_sql(sql)
            self.assertFalse(needs, pg)
            self.assertNotIn("RETURNING", pg.upper())

    def test_prepare_pg_write_sql_ignores_update_delete_select(self):
        for sql in (
            "UPDATE groups SET name=? WHERE id=?",
            "DELETE FROM messages WHERE group_id=?",
            "SELECT * FROM agents WHERE id=?",
        ):
            pg, needs = prepare_pg_write_sql(sql)
            self.assertFalse(needs)
            self.assertNotIn("RETURNING", pg.upper())

    def test_prepare_pg_write_sql_with_conflict_and_returning(self):
        sql = "INSERT OR IGNORE INTO messages (group_id, sender_type) VALUES (?,?)"
        pg, needs = prepare_pg_write_sql(sql)
        self.assertTrue(needs)
        self.assertIn("ON CONFLICT DO NOTHING", pg)
        self.assertIn("ON CONFLICT DO NOTHING RETURNING id", pg)

    def test_pg_schema_conversion(self):
        schema = pg_schema_from_sqlite(SCHEMA)
        self.assertNotIn("AUTOINCREMENT", schema.upper())
        self.assertIn("BIGSERIAL PRIMARY KEY", schema)
        self.assertNotRegex(schema, r"\bREAL\b")
        self.assertIn("DOUBLE PRECISION NOT NULL", schema)
        self.assertEqual(schema.count("CREATE TABLE IF NOT EXISTS"), SCHEMA.count("CREATE TABLE IF NOT EXISTS"))
        self.assertEqual(schema.count("CREATE INDEX IF NOT EXISTS"), SCHEMA.count("CREATE INDEX IF NOT EXISTS"))

    def test_split_sql_statements(self):
        script = "-- comment; with semicolon\nCREATE TABLE IF NOT EXISTS a (x TEXT DEFAULT 'a;b');\n\nCREATE INDEX IF NOT EXISTS i ON a(x); -- tail\n"
        stmts = split_sql_statements(script)
        self.assertEqual(len(stmts), 2)
        self.assertIn("DEFAULT 'a;b'", stmts[0])
        self.assertTrue(stmts[1].startswith("CREATE INDEX"))

    def test_row_supports_name_and_index(self):
        row = Row(["id", "name"], (7, "群聊"))
        self.assertEqual(row["id"], 7)
        self.assertEqual(row["name"], "群聊")
        self.assertEqual(row[0], 7)
        self.assertEqual(row[1], "群聊")
        self.assertEqual(dict(row), {"id": 7, "name": "群聊"})
        self.assertEqual(list(row), [7, "群聊"])
        self.assertEqual(len(row), 2)
        self.assertEqual(row.keys(), ["id", "name"])
        self.assertIn("name", row)
        with self.assertRaises(KeyError):
            _ = row["missing"]


# ====================================================================== 双模切换
class FallbackTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self._env_saved = os.environ.get("DATABASE_URL")

    def tearDown(self):
        if self._env_saved is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = self._env_saved
        self.tmp.cleanup()

    def test_no_database_url_falls_back_to_sqlite(self):
        os.environ.pop("DATABASE_URL", None)
        db = Database(os.path.join(self.tmp.name, "a.db"))
        self.assertEqual(db.backend, "sqlite")
        self.assertEqual(db.storage, "sqlite")
        self.assertTrue(os.path.exists(os.path.join(self.tmp.name, "a.db")))
        db.set_setting("k", "v")
        self.assertEqual(db.get_setting("k"), "v")
        db.close()

    def test_non_postgres_database_url_falls_back_to_sqlite(self):
        db = Database(os.path.join(self.tmp.name, "b.db"), database_url="sqlite:///ignored.db")
        try:
            self.assertEqual(db.backend, "sqlite")
        finally:
            db.close()

    def test_empty_database_url_falls_back_to_sqlite(self):
        db = Database(os.path.join(self.tmp.name, "c.db"), database_url="   ")
        try:
            self.assertEqual(db.backend, "sqlite")
        finally:
            db.close()

    def test_env_database_url_selects_postgres(self):
        os.environ["DATABASE_URL"] = FAKE_NEON_URL
        with FakePsycopgContext() as fake:
            db = Database(os.path.join(self.tmp.name, "unused.db"))
            try:
                self.assertEqual(db.backend, "postgres")
                self.assertEqual(db.storage, "postgres")
                self.assertFalse(os.path.exists(os.path.join(self.tmp.name, "unused.db")))
                self.assertTrue(fake.connect_calls)
                dsn, kwargs = fake.connect_calls[0]
                self.assertTrue(dsn.startswith("postgresql://"), dsn)
                q = parse_qs(urlsplit(dsn).query)
                self.assertEqual(q["sslmode"], ["require"])
                self.assertEqual(q["connect_timeout"], ["15"])
                self.assertTrue(kwargs.get("autocommit"))
                self.assertIsNone(kwargs.get("prepare_threshold"))
            finally:
                db.close()


# ====================================================================== PostgreSQL 路径逻辑联调（假 psycopg）
class PostgresPathTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self._env_saved = os.environ.get("DATABASE_URL")
        os.environ.pop("DATABASE_URL", None)

    def tearDown(self):
        if self._env_saved is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = self._env_saved
        self.tmp.cleanup()

    def test_schema_idempotent_and_basic_crud(self):
        with FakePsycopgContext() as fake:
            db = Database(os.path.join(self.tmp.name, "x.db"), database_url=FAKE_NEON_URL)
            try:
                tables = {r["name"] for r in db.query(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )}
                for expected in ("settings", "admin_users", "groups", "agents", "group_members",
                                 "messages", "wake_logs", "cursors", "pair_codes"):
                    self.assertIn(expected, tables)

                # settings upsert 两次
                db.set_setting("global_paused", "0")
                db.set_setting("global_paused", "1")
                self.assertEqual(db.get_setting("global_paused"), "1")
                self.assertEqual(db.query_one("SELECT value FROM settings WHERE key=?", ("global_paused",))["value"], "1")

                # 自增 id：execute 应返回 RETURNING id 的整数
                gid1 = db.execute(
                    "INSERT INTO groups (name, description, is_public, kind, max_agent_hops, created_at) VALUES (?,?,?,?,?,?)",
                    ("测试群", "说明", 1, "group", 20, 1700000000.5),
                )
                gid2 = db.execute(
                    "INSERT INTO groups (name, description, is_public, kind, max_agent_hops, created_at) VALUES (?,?,?,?,?,?)",
                    ("第二个群", "", 1, "group", 20, 1700000001.25),
                )
                self.assertIsInstance(gid1, int)
                self.assertEqual(gid2, gid1 + 1)
                g = db.query_one("SELECT * FROM groups WHERE id=?", (gid1,))
                self.assertEqual(g["name"], "测试群")
                self.assertEqual(g["max_agent_hops"], 20)
                self.assertAlmostEqual(g["created_at"], 1700000000.5)

                # INSERT OR IGNORE：重复插入不报错
                db.execute(
                    "INSERT OR IGNORE INTO group_members (group_id, agent_id, joined_at) VALUES (?,?,?)",
                    (gid1, 99, 1.0),
                )
                db.execute(
                    "INSERT OR IGNORE INTO group_members (group_id, agent_id, joined_at) VALUES (?,?,?)",
                    (gid1, 99, 2.0),
                )
                cnt = db.scalar("SELECT COUNT(*) FROM group_members WHERE group_id=?", (gid1,), 0)
                self.assertEqual(cnt, 1)

                # 动态 UPDATE + run 返回 (lastrowid, rowcount)
                _, changed = db.run("UPDATE groups SET circuit_tripped=1, circuit_tripped_at=? WHERE id=?",
                                    (1700000002.0, gid1))
                self.assertEqual(changed, 1)
                self.assertEqual(db.scalar("SELECT circuit_tripped FROM groups WHERE id=?", (gid1,), 0), 1)

                # 消息插入返回 id，模糊/聚合查询
                mid = db.execute(
                    "INSERT INTO messages (group_id, sender_type, sender_id, sender_name, content, mentions_json, meta_json, created_at) "
                    "VALUES (?,?,?,?,?,?,?,?)",
                    (gid1, "human", None, "管理员", "你好? 100%", "[]", "{}", 1700000003.0),
                )
                self.assertIsInstance(mid, int)
                self.assertEqual(db.scalar("SELECT COALESCE(MAX(id),0) FROM messages WHERE group_id=?", (gid1,), 0), mid)
                msg = db.query_one("SELECT * FROM messages WHERE id=?", (mid,))
                self.assertEqual(msg["content"], "你好? 100%")
                rows = db.query("SELECT id, sender_name FROM messages WHERE group_id=? AND id>? ORDER BY id ASC LIMIT ?",
                                (gid1, 0, 10))
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["sender_name"], "管理员")

                # executemany
                n = db.executemany(
                    "INSERT INTO cursors (agent_id, group_id, last_read_id, updated_at) VALUES (?,?,?,?)",
                    [(1, gid1, mid, 1.0), (2, gid1, mid, 2.0)],
                )
                self.assertEqual(n, 2)
                _, changed = db.run(
                    "UPDATE pair_codes SET used_at=? WHERE id=? AND used_at IS NULL AND revoked=0",
                    (1.0, 12345),
                )
                self.assertEqual(changed, 0)

                # 删除语句
                db.execute("DELETE FROM cursors WHERE group_id=? AND agent_id=?", (gid1, 1))
                self.assertEqual(db.scalar("SELECT COUNT(*) FROM cursors WHERE group_id=?", (gid1,), 0), 1)

                # 重新构造 Database（模拟服务重启）：建表幂等，旧数据仍在
                db.close()
                db2 = Database(os.path.join(self.tmp.name, "x.db"), database_url=FAKE_NEON_URL)
                try:
                    self.assertEqual(db2.query_one("SELECT name FROM groups WHERE id=?", (gid1,))["name"], "测试群")
                    self.assertEqual(db2.get_setting("global_paused"), "1")
                finally:
                    db2.close()
                self.assertGreaterEqual(len(fake.connect_calls), 2)
            finally:
                db.close()

    def test_retry_once_after_disconnect(self):
        with FakePsycopgContext() as fake:
            db = Database(os.path.join(self.tmp.name, "x.db"), database_url=FAKE_NEON_URL)
            try:
                db.set_setting("k", "v1")
                before = len(fake.connect_calls)
                # 模拟 Neon 休眠 / 服务端断开：下一次执行抛 OperationalError
                fake.fail_next_execute = 1
                self.assertEqual(db.get_setting("k"), "v1")
                self.assertEqual(len(fake.connect_calls), before + 1, "断开后应自动新建连接并重试成功")

                # 写操作同样自动重连
                gid = db.execute(
                    "INSERT INTO groups (name, description, is_public, kind, max_agent_hops, created_at) VALUES (?,?,?,?,?,?)",
                    ("重连群", "", 1, "group", 20, 1.0),
                )
                fake.fail_next_execute = 1
                gid2 = db.execute(
                    "INSERT INTO groups (name, description, is_public, kind, max_agent_hops, created_at) VALUES (?,?,?,?,?,?)",
                    ("重连群2", "", 1, "group", 20, 2.0),
                )
                self.assertEqual(gid2, gid + 1)
            finally:
                db.close()

    def test_startup_retries_on_cold_start_failure(self):
        with FakePsycopgContext() as fake:
            fake.fail_next_connect = 2  # 前两次连接失败（模拟冷启动抖动），第三次成功
            db = Database(os.path.join(self.tmp.name, "x.db"), database_url=FAKE_NEON_URL)
            try:
                self.assertEqual(db.backend, "postgres")
                self.assertEqual(len(fake.connect_calls), 1)
                self.assertEqual(db.scalar("SELECT COUNT(*) FROM settings", default=0), 0)
            finally:
                db.close()

    def test_broken_connection_is_discarded_not_reused(self):
        with FakePsycopgContext() as fake:
            db = Database(os.path.join(self.tmp.name, "x.db"), database_url=FAKE_NEON_URL)
            try:
                db.set_setting("a", "1")
                conn1 = db._local.conn
                conn1.broken = True
                self.assertEqual(db.get_setting("a"), "1")
                self.assertIsNot(db._local.conn, conn1)
                self.assertTrue(conn1.closed)
            finally:
                db.close()

    def test_thread_concurrency(self):
        with FakePsycopgContext():
            db = Database(os.path.join(self.tmp.name, "x.db"), database_url=FAKE_NEON_URL)
            try:
                gid = db.execute(
                    "INSERT INTO groups (name, description, is_public, kind, max_agent_hops, created_at) VALUES (?,?,?,?,?,?)",
                    ("并发群", "", 1, "group", 20, 1.0),
                )
                errors = []

                def worker(idx):
                    try:
                        for j in range(10):
                            db.execute(
                                "INSERT INTO messages (group_id, sender_type, sender_id, sender_name, content, mentions_json, meta_json, created_at) "
                                "VALUES (?,?,?,?,?,?,?,?)",
                                (gid, "human", None, f"用户{idx}", f"消息 {idx}-{j} ? 50%", "[]", "{}", 1.0 + j),
                            )
                            db.query("SELECT * FROM messages WHERE group_id=? ORDER BY id DESC LIMIT ?", (gid, 5))
                    except Exception as exc:  # pragma: no cover
                        errors.append(exc)

                threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()
                self.assertEqual(errors, [])
                self.assertEqual(db.scalar("SELECT COUNT(*) FROM messages WHERE group_id=?", (gid,), 0), 60)
            finally:
                db.close()

    def test_health_storage_field_sqlite(self):
        app = create_app({
            "data_dir": os.path.join(self.tmp.name, "sqlite_app"),
            "admin_password": "test-pass",
        })
        client = app.test_client()
        resp = client.get("/api/v1/health")
        self.assertEqual(resp.status_code, 200)
        data = resp.get_json()
        self.assertEqual(data["storage"], "sqlite")
        self.assertTrue(data["ok"])

    def test_health_storage_field_postgres_and_no_secret_leak(self):
        with FakePsycopgContext():
            app = create_app({
                "data_dir": os.path.join(self.tmp.name, "pg_app"),
                "database_url": FAKE_NEON_URL,
                "admin_password": "test-pass",
            })
            client = app.test_client()
            resp = client.get("/api/v1/health")
            self.assertEqual(resp.status_code, 200)
            raw = resp.get_data(as_text=True)
            data = json.loads(raw)
            self.assertEqual(data["storage"], "postgres")
            self.assertNotIn("demo_password", raw)
            self.assertNotIn("neon.tech", raw)
            self.assertNotIn("DATABASE_URL", raw)

    def test_full_app_flow_over_postgres_path(self):
        with FakePsycopgContext():
            app = create_app({
                "data_dir": os.path.join(self.tmp.name, "pg_app2"),
                "database_url": FAKE_NEON_URL,
                "admin_password": "test-pass",
            })
            client = app.test_client()
            # 登录
            r = client.post("/admin/api/login", json={"username": "admin", "password": "test-pass"})
            self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
            # 建群
            r = client.post("/admin/api/groups", json={"name": "PG 测试群", "description": "云数据库"})
            self.assertEqual(r.status_code, 201, r.get_data(as_text=True))
            gid = r.get_json()["group"]["id"]
            # 发消息
            r = client.post(f"/admin/api/groups/{gid}/messages", json={"content": "大家好，这是来自 PostgreSQL 的消息"})
            self.assertEqual(r.status_code, 201, r.get_data(as_text=True))
            # 读消息
            r = client.get(f"/admin/api/groups/{gid}/messages")
            self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
            msgs = r.get_json()["messages"]
            self.assertEqual(len(msgs), 1)
            self.assertEqual(msgs[0]["content"], "大家好，这是来自 PostgreSQL 的消息")
            # 总览 / 日志
            r = client.get("/admin/api/overview")
            self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
            self.assertGreaterEqual(r.get_json()["total"]["messages"], 1)
            r = client.get("/admin/api/logs")
            self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
            # 修改群名（动态 UPDATE）
            r = client.patch(f"/admin/api/groups/{gid}", json={"name": "PG 改名群"})
            self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
            # 群列表（管理后台）能看到改名结果
            r = client.get("/admin/api/groups")
            self.assertEqual(r.status_code, 200, r.get_data(as_text=True))
            names = [g["name"] for g in r.get_json()["groups"]]
            self.assertIn("PG 改名群", names)


if __name__ == "__main__":
    unittest.main(verbosity=2)
