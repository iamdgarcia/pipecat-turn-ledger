"""The v_sessions speak-time columns: DDL shape and the coalesce rule.

Same two-way check as the interrupt-cost tests: statically against
SCHEMA_SQL, and semantically against synthetic turn rows through the
Python mirror of its rule (tests.conftest.sessions).
"""

from __future__ import annotations

from pipecat_turn_ledger.schema import SCHEMA_SQL
from tests.conftest import sessions


async def test_sessions_view_ddl_shape():
    sql = SCHEMA_SQL.format(prefix="ledger")
    assert "CREATE OR REPLACE VIEW v_ledger_sessions" in sql
    assert "AS user_speech_ms" in sql
    assert "AS bot_speech_ms" in sql
    assert "END AS talk_ratio" in sql
    # the speak-time sums take speech_ms with a duration_ms fallback, not the
    # raw duration the view summed before O-0037 (user, bot, ratio num, ratio den)
    assert sql.count("sum(coalesce(t.speech_ms, t.duration_ms))") == 4


async def test_sessions_known_values():
    # Built to the packet's example: one interrupted bot turn (speech frozen
    # at 800 of 1200 ms), one uninterrupted bot turn (speech == duration) and
    # one user turn. The view must count the bot's frozen speech, not the
    # full duration its rows span.
    turns = [
        {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0,
         "duration_ms": 1000, "speech_ms": 1000, "interrupted": False},
        {"idx": 1, "role": "bot", "started_at": 1.2, "ended_at": 2.4,
         "duration_ms": 1200, "speech_ms": 800, "interrupted": True},
        {"idx": 2, "role": "bot", "started_at": 2.6, "ended_at": 3.5,
         "duration_ms": 900, "speech_ms": 900, "interrupted": False},
    ]
    s = sessions(turns)
    assert s["user_speech_ms"] == 1000
    assert s["bot_speech_ms"] == 1700  # 800 frozen + 900 spoken, not 2100 of duration
    assert round(s["talk_ratio"], 6) == 1.7


async def test_speech_none_falls_back_to_duration():
    # Compatibility with the pre-O-0037 value: a bot turn closed without
    # BotStoppedSpeakingFrame and without an interruption has speech_ms None
    # and must sum its duration_ms; a bot with speech == duration sums the
    # same either way.
    turns = [
        {"idx": 0, "role": "user", "started_at": 0.0, "ended_at": 1.0,
         "duration_ms": 1000, "speech_ms": 1000, "interrupted": False},
        {"idx": 1, "role": "bot", "started_at": 1.2, "ended_at": 2.4,
         "duration_ms": 900, "speech_ms": None, "interrupted": False},
        {"idx": 2, "role": "bot", "started_at": 2.6, "ended_at": 3.5,
         "duration_ms": 600, "speech_ms": 600, "interrupted": False},
    ]
    s = sessions(turns)
    assert s["user_speech_ms"] == 1000
    assert s["bot_speech_ms"] == 1500 == 900 + 600
    assert round(s["talk_ratio"], 6) == 1.5
