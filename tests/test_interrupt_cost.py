"""The interrupt-cost view: DDL shape and the cost rule it computes, offline.

Same two-way check as the turn-gaps tests: statically against SCHEMA_SQL,
and semantically against synthetic turn rows through the Python mirror of
its rule (tests.conftest.interrupt_costs).
"""

from __future__ import annotations

from pipecat_turn_ledger.schema import SCHEMA_SQL
from tests.conftest import interrupt_costs


async def test_interrupt_cost_view_ddl_shape():
    sql = SCHEMA_SQL.format(prefix="ledger")
    assert "CREATE OR REPLACE VIEW v_ledger_interrupt_cost" in sql
    assert "b.speech_ms::numeric / b.duration_ms" in sql
    assert "extract(epoch FROM (b.ended_at - u.started_at)) * 1000" in sql
    assert "WHERE b.interrupted AND b.ended_at IS NOT NULL" in sql
    assert "AS spoken_fraction" in sql
    assert "AS overlap_ms" in sql
    assert "AS user_turn_idx" in sql


async def test_interrupt_cost_known_values():
    # Built to the packet's example: the interrupted bot turn ran 1200 ms on
    # the clock with 800 ms of speech, and its row closed 400 ms after the
    # cutting user turn started.
    turns = [
        {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0,
         "duration_ms": 1000, "speech_ms": 900, "interrupted": False},
        {"idx": 1, "role": "bot", "started_at": 1.2, "ended_at": 2.4,
         "duration_ms": 1200, "speech_ms": 800, "interrupted": False},
        {"idx": 2, "role": "bot", "started_at": 2.6, "ended_at": 3.4,
         "duration_ms": 1200, "speech_ms": 800, "interrupted": True},
        {"idx": 3, "role": "user", "started_at": 3.0, "ended_at": 3.5,
         "duration_ms": 500, "speech_ms": 500, "interrupted": False},
    ]
    costs = interrupt_costs(turns)
    assert len(costs) == 1
    c = costs[0]
    assert c["bot_turn_idx"] == 2 and c["user_turn_idx"] == 3
    assert c["bot_speech_ms"] == 800 and c["bot_duration_ms"] == 1200
    assert round(c["spoken_fraction"], 4) == 0.6667
    assert round(c["overlap_ms"]) == 400


async def test_uninterrupted_and_open_turns_are_excluded():
    turns = [
        {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0,
         "duration_ms": 1000, "speech_ms": 900, "interrupted": False},
        # not interrupted: never a cost row, however long it ran
        {"idx": 1, "role": "bot", "started_at": 1.2, "ended_at": 2.4,
         "duration_ms": 1200, "speech_ms": 800, "interrupted": False},
        # interrupted but the row never closed: excluded by the WHERE
        {"idx": 2, "role": "bot", "started_at": 2.6, "ended_at": None,
         "duration_ms": None, "speech_ms": None, "interrupted": True},
        {"idx": 3, "role": "user", "started_at": 3.0, "ended_at": 3.5,
         "duration_ms": 500, "speech_ms": 500, "interrupted": False},
    ]
    assert interrupt_costs(turns) == []
