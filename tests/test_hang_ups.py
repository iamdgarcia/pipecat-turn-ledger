"""The hang-ups view: DDL shape and the hang-up rule it computes, offline.

Same two-way check as the interrupt-cost tests: statically against
SCHEMA_SQL, and semantically against synthetic turn rows through the Python
mirror of its rule (tests.conftest.hang_ups).
"""

from __future__ import annotations

from pipecat_turn_ledger.schema import SCHEMA_SQL
from tests.conftest import hang_ups


async def test_hang_ups_view_ddl_shape():
    sql = SCHEMA_SQL.format(prefix="ledger")
    assert "CREATE OR REPLACE VIEW v_ledger_hang_ups" in sql
    # the filter is the session's last bot turn, not the absence of a later
    # user turn: the cut itself usually creates that turn
    assert "max(t.idx) FROM ledger_turns t" in sql
    view_sql = sql[sql.index("CREATE OR REPLACE VIEW v_ledger_hang_ups"):]
    assert "NOT EXISTS" not in view_sql  # (IF NOT EXISTS of the tables is fine)
    assert "s.ended_at IS NOT NULL" in sql
    assert "b.ended_at IS NOT NULL" in sql
    assert "extract(epoch FROM (s.ended_at - b.ended_at)) * 1000" in sql
    assert "AS spoken_fraction" in sql
    assert "AS hangup_delay_ms" in sql


async def test_hang_up_known_values_both_shapes():
    # The packet's worked example: the last bot turn ran 1200 ms on the
    # clock with 800 ms of speech, was cut with its row closing at 4.2, and
    # the session closed at 4.5. Shape (a): the user cut the bot and left,
    # no turn after the cut.
    turns = [
        {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0,
         "duration_ms": 1000, "speech_ms": 900, "interrupted": False},
        {"idx": 1, "role": "bot", "started_at": 1.2, "ended_at": 2.9,
         "duration_ms": 1700, "speech_ms": 1700, "interrupted": False},
        {"idx": 2, "role": "bot", "started_at": 3.0, "ended_at": 4.2,
         "duration_ms": 1200, "speech_ms": 800, "interrupted": True},
    ]
    rows = hang_ups(turns, session_ended_at=4.5)
    assert len(rows) == 1
    r = rows[0]
    assert r["bot_turn_idx"] == 2
    assert r["bot_speech_ms"] == 800 and r["bot_duration_ms"] == 1200
    assert round(r["spoken_fraction"], 4) == 0.6667
    assert round(r["hangup_delay_ms"]) == 300

    # Shape (b): the same cut, then the user says their last words (a user
    # turn after the cut, no bot after) and the session closes at 4.6. Still
    # exactly one row: the delay now covers those last words. This is why
    # the view does not filter on a later user turn.
    turns.append({"idx": 3, "role": "user", "started_at": 4.0, "ended_at": 4.4,
                  "duration_ms": 400, "speech_ms": 400, "interrupted": False})
    rows = hang_ups(turns, session_ended_at=4.6)
    assert len(rows) == 1
    assert rows[0]["bot_turn_idx"] == 2
    assert round(rows[0]["hangup_delay_ms"]) == 400


async def test_recovered_bot_open_session_and_no_bots_are_excluded():
    user = {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0,
            "duration_ms": 1000, "speech_ms": 900, "interrupted": False}
    fine = {"idx": 1, "role": "bot", "started_at": 1.2, "ended_at": 2.9,
            "duration_ms": 1700, "speech_ms": 1700, "interrupted": False}
    cut = {"idx": 2, "role": "bot", "started_at": 3.0, "ended_at": 4.2,
           "duration_ms": 1200, "speech_ms": 800, "interrupted": True}
    # the bot recovers after the cut: the last bot turn finished its answer,
    # so the call did not end on a cut, whatever happened before
    recovered = [user, fine, cut,
                 {"idx": 3, "role": "bot", "started_at": 4.4, "ended_at": 5.0,
                  "duration_ms": 600, "speech_ms": 600, "interrupted": False}]
    assert hang_ups(recovered, session_ended_at=5.2) == []
    # the session never closed: excluded by the SQL's s.ended_at IS NOT NULL
    assert hang_ups([user, fine, cut], session_ended_at=None) == []
    # no bot turns at all: nothing to have been cut
    assert hang_ups([user], session_ended_at=2.0) == []
    # the cut bot turn whose row never closed: excluded like in interrupt_cost
    open_cut = [user, fine, dict(cut, ended_at=None, duration_ms=None,
                                 speech_ms=None)]
    assert hang_ups(open_cut, session_ended_at=5.0) == []
