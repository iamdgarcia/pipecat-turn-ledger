"""The turn-gaps view: DDL shape and the gap rule it computes, all offline.

The DDL is Postgres (percentile_cont, LATERAL-free but windowed), so without
a database in the loop the view is checked two ways: statically against
SCHEMA_SQL, and semantically against synthetic turn rows through the Python
mirror of its rule (tests.conftest.turn_gaps).
"""

from __future__ import annotations

from pipecat_turn_ledger.schema import SCHEMA_SQL
from tests.conftest import turn_gaps


async def test_turn_gaps_view_ddl_shape():
    sql = SCHEMA_SQL.format(prefix="ledger")
    assert "CREATE OR REPLACE VIEW v_ledger_turn_gaps" in sql
    assert "lag(ended_at) OVER (PARTITION BY session_id ORDER BY idx)" in sql
    assert "WHERE prev_ended_at IS NOT NULL AND started_at IS NOT NULL" in sql
    assert "GROUP BY session_id, next_role" in sql
    assert "AS gap_ms_p50" in sql and "AS gap_ms_p95" in sql


async def test_turn_gaps_known_values():
    turns = [
        {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0},
        {"idx": 1, "role": "bot", "started_at": 1.4, "ended_at": 2.4},   # gap to bot: 400 ms
        {"idx": 2, "role": "user", "started_at": 3.0, "ended_at": 3.5},  # gap to user: 600 ms
        {"idx": 3, "role": "bot", "started_at": 4.0, "ended_at": 5.0},   # gap to bot: 500 ms
    ]
    g = turn_gaps(turns)
    assert g["bot"]["gaps"] == 2 and g["user"]["gaps"] == 1
    assert round(g["bot"]["gap_ms_p50"]) == 450  # percentile_cont interpolates
    assert round(g["bot"]["gap_ms_p95"]) == 495
    assert round(g["user"]["gap_ms_p50"]) == 600


async def test_turn_without_ended_at_counts_no_gap():
    turns = [
        {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0},
        {"idx": 1, "role": "bot", "started_at": 1.5, "ended_at": None},  # never closed
        {"idx": 2, "role": "user", "started_at": 3.0, "ended_at": 3.5},
    ]
    g = turn_gaps(turns)
    # the gap into the open turn is real (the previous turn closed): 500 ms
    assert g["bot"]["gaps"] == 1 and round(g["bot"]["gap_ms_p50"]) == 500
    # an open turn ends nothing: no gap out of it, so the user gap vanishes
    assert "user" not in g
