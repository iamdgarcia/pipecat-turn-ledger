"""The bundled writer: Postgres (Neon and friends) over asyncpg.

One connection, idempotent schema on connect, batched ``executemany`` inserts
with upsert semantics (late STT finals may re-write a turn's text), and a
reconnect on the next write after a dropped connection. ``asyncpg`` is
imported lazily so the frame state machine stays installable without a
database driver — only apps that actually use Postgres pay for it.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from .schema import SCHEMA_SQL

logger = logging.getLogger(__name__)

__all__ = ["PostgresLedgerWriter"]

_TURN_SQL = """
INSERT INTO {prefix}_turns
  (session_id, idx, role, started_at, ended_at, duration_ms, speech_ms,
   ttfb_ms, interrupted, text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (session_id, idx) DO UPDATE SET
  ended_at = EXCLUDED.ended_at,
  duration_ms = EXCLUDED.duration_ms,
  speech_ms = EXCLUDED.speech_ms,
  ttfb_ms = EXCLUDED.ttfb_ms,
  interrupted = EXCLUDED.interrupted,
  text = EXCLUDED.text
"""

_EVENT_SQL = """
INSERT INTO {prefix}_events (session_id, at, kind, payload)
VALUES ($1, $2, $3, $4::jsonb)
"""

_SESSION_SQL = """
INSERT INTO {prefix}_sessions (id, started_at, meta)
VALUES ($1, $2, $3::jsonb)
ON CONFLICT (id) DO UPDATE SET meta = EXCLUDED.meta
"""

_END_SQL = "UPDATE {prefix}_sessions SET ended_at = $2 WHERE id = $1 AND ended_at IS NULL"


def _ts(epoch: float | None) -> datetime | None:
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


class PostgresLedgerWriter:
    """Writes ledger batches to Postgres.

    Args:
        dsn: Postgres connection string. A Neon connection string works
            as-is (``postgresql://user:pass@ep-...neon.tech/db?sslmode=require``).
        table_prefix: Prefix for the table names, so several environments can
            share one database. Views are always ``v_{table_prefix}*``.
    """

    def __init__(self, dsn: str, *, table_prefix: str = "ledger"):
        self._dsn = dsn
        self._prefix = table_prefix
        self._conn: Any = None
        self._schema_ready = False

    async def _connection(self):
        if self._conn is not None and not self._conn.is_closed():
            return self._conn
        import asyncpg  # lazy: only Postgres users pay for the driver

        self._conn = await asyncpg.connect(self._dsn)
        if not self._schema_ready:
            await self._conn.execute(SCHEMA_SQL.format(prefix=self._prefix))
            self._schema_ready = True
        return self._conn

    async def write_session(self, session: dict):
        conn = await self._connection()
        await conn.execute(
            _SESSION_SQL.format(prefix=self._prefix),
            session["id"],
            _ts(session["started_at"]),
            json.dumps(session.get("meta") or {}),
        )

    async def write_turns(self, session_id: str, turns: list[dict]):
        conn = await self._connection()
        await conn.executemany(
            _TURN_SQL.format(prefix=self._prefix),
            [
                (
                    session_id,
                    t["idx"],
                    t["role"],
                    _ts(t["started_at"]),
                    _ts(t["ended_at"]),
                    t["duration_ms"],
                    t["speech_ms"],
                    t["ttfb_ms"],
                    t["interrupted"],
                    t["text"],
                )
                for t in turns
            ],
        )

    async def write_events(self, session_id: str, events: list[dict]):
        conn = await self._connection()
        await conn.executemany(
            _EVENT_SQL.format(prefix=self._prefix),
            [
                (
                    session_id,
                    _ts(e["at"]),
                    e["kind"],
                    json.dumps(e.get("payload") or {}),
                )
                for e in events
            ],
        )

    async def end_session(self, session_id: str, ended_at: float | None):
        conn = await self._connection()
        await conn.execute(_END_SQL.format(prefix=self._prefix), session_id, _ts(ended_at))

    async def close(self):
        if self._conn is not None and not self._conn.is_closed():
            try:
                await self._conn.close()
            except Exception:  # noqa: BLE001 — close is best-effort
                logger.exception("turn-ledger: error closing connection")
        self._conn = None
