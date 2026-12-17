"""The writer contract: SQL shape, epoch conversion, upsert semantics.

asyncpg is faked at sys.modules level, so these tests run with or without the
driver installed and never touch a real database.
"""

from __future__ import annotations

import sys
import types

from pipecat_turn_ledger.schema import SCHEMA_SQL
from pipecat_turn_ledger.writer import PostgresLedgerWriter, _ts


class FakeAsyncpgConn:
    """Captures queries; enough to assert SQL shape without a database."""

    def __init__(self):
        self.queries: list[tuple[str, list | None]] = []

    async def execute(self, sql, *args):
        self.queries.append((sql.strip(), list(args) if args else None))

    async def executemany(self, sql, rows):
        self.queries.append((sql.strip(), rows))

    def is_closed(self):
        return False


def _install_fake_asyncpg(conn: FakeAsyncpgConn):
    mod = types.ModuleType("asyncpg")
    mod.connect = lambda dsn: _return_conn(conn)
    sys.modules["asyncpg"] = mod


async def _return_conn(conn):
    return conn


def _writer(conn) -> PostgresLedgerWriter:
    _install_fake_asyncpg(conn)
    return PostgresLedgerWriter("postgresql://x", table_prefix="ltest")


async def test_connect_creates_schema_once():
    conn = FakeAsyncpgConn()
    w = _writer(conn)
    await w._connection()
    await w._connection()  # same connection: no re-schema
    schema_calls = [q for q, _ in conn.queries if "CREATE TABLE IF NOT EXISTS" in q]
    assert len(schema_calls) == 1
    await w.close()


async def test_turn_upsert_sql_shape():
    conn = FakeAsyncpgConn()
    w = _writer(conn)
    await w.write_turns("s1", [
        {
            "idx": 0, "role": "user", "started_at": 1000.0, "ended_at": 1001.5,
            "duration_ms": 1500, "speech_ms": 1500, "ttfb_ms": None,
            "interrupted": False, "text": "hi",
        }
    ])
    sql, rows = conn.queries[-1]
    assert "INSERT INTO ltest_turns" in sql
    assert "ON CONFLICT (session_id, idx) DO UPDATE" in sql
    assert rows[0][1] == 0 and rows[0][2] == "user" and rows[0][9] == "hi"


async def test_epoch_to_timestamptz():
    dt = _ts(1_000_000.5)
    assert dt.tzinfo is not None and dt.microsecond == 500000
    assert _ts(None) is None


async def test_event_and_session_sql():
    conn = FakeAsyncpgConn()
    w = _writer(conn)
    await w.write_session({"id": "s1", "started_at": 10.0, "meta": {"a": 1}})
    await w.write_events("s1", [{"at": 11.0, "kind": "tool_call", "payload": {"x": 2}}])
    await w.end_session("s1", 20.0)
    sqls = [q for q, _ in conn.queries]
    assert any("INSERT INTO ltest_sessions" in s and "ON CONFLICT (id)" in s for s in sqls)
    assert any("INSERT INTO ltest_events" in s for s in sqls)
    assert any("SET ended_at = $2" in s for s in sqls)


async def test_schema_has_expected_objects():
    sql = SCHEMA_SQL.format(prefix="ledger")
    for obj in (
        "CREATE TABLE IF NOT EXISTS ledger_sessions",
        "CREATE TABLE IF NOT EXISTS ledger_turns",
        "CREATE TABLE IF NOT EXISTS ledger_events",
        "CREATE OR REPLACE VIEW v_ledger_sessions",
        "CREATE OR REPLACE VIEW v_ledger_barge_ins",
        "CREATE OR REPLACE VIEW v_ledger_tool_calls",
        "ttfb_ms",
        "percentile_cont",
    ):
        assert obj in sql, f"missing: {obj}"
