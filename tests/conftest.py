"""Shared fakes: a sink to pass frames through, a manual clock, a writer spy.

The ledger is a frame state machine, so tests drive it with frames and a
clock with no database anywhere. The writer is a spy that records every call
and can be told to fail.
"""

from __future__ import annotations

import asyncio

from pipecat.clocks.system_clock import SystemClock
from pipecat.frames.frames import Frame, StartFrame
from pipecat.processors.frame_processor import (
    FrameDirection,
    FrameProcessor,
    FrameProcessorSetup,
)
from pipecat.utils.asyncio.task_manager import TaskManager

from pipecat_turn_ledger.ledger import TurnLedgerParams, TurnLedgerProcessor


class Sink(FrameProcessor):
    """Collects everything that passes through, and passes it on."""

    def __init__(self):
        super().__init__()
        self.frames: list[Frame] = []

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        self.frames.append(frame)
        await self.push_frame(frame, direction)


class FakeClock:
    """Manual epoch clock: advance(t) moves time forward, in seconds."""

    def __init__(self, start: float = 1_000_000.0):
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float):
        self.t += seconds


class FakeWriter:
    """Records calls; `fail_on` makes the next N writes raise."""

    def __init__(self):
        self.sessions: list[dict] = []
        self.turns: list[tuple[str, list[dict]]] = []
        self.events: list[tuple[str, list[dict]]] = []
        self.ended: list[tuple[str, float | None]] = []
        self.fail_on: int | None = None  # index of the call to fail
        self.calls = 0

    async def write_session(self, session: dict):
        self._maybe_fail()
        self.sessions.append(session)

    async def write_turns(self, session_id: str, turns: list[dict]):
        self._maybe_fail()
        self.turns.append((session_id, turns))

    async def write_events(self, session_id: str, events: list[dict]):
        self._maybe_fail()
        self.events.append((session_id, events))

    async def end_session(self, session_id: str, ended_at: float | None):
        self._maybe_fail()
        self.ended.append((session_id, ended_at))

    async def close(self):
        pass

    def _maybe_fail(self):
        self.calls += 1
        if self.fail_on is not None and self.calls > self.fail_on:
            raise RuntimeError("database gone")


async def make_ledger(writer: FakeWriter | None = None, clock: FakeClock | None = None, **params):
    """A started ledger wired to a sink, with the frames collected."""
    writer = writer or FakeWriter()
    clock = clock or FakeClock()
    processor = TurnLedgerProcessor(
        params=TurnLedgerParams(writer=writer, clock=clock, **params)
    )
    sink = Sink()
    task_manager = TaskManager(loop=asyncio.get_running_loop())
    setup = FrameProcessorSetup(
        clock=SystemClock(), task_manager=task_manager, pipeline_worker=None
    )
    await processor.setup(setup)
    await sink.setup(setup)
    processor.link(sink)

    async def push(frame: Frame):
        await processor.process_frame(frame, FrameDirection.DOWNSTREAM)
        await asyncio.sleep(0)  # let scheduled flush tasks run one step

    await push(StartFrame())
    return processor, sink, push, writer, clock


async def flush_out(processor: TurnLedgerProcessor):
    """Wait for the flush chain to drain."""
    while processor._flush_task and not processor._flush_task.done():
        await processor._flush_task
        await asyncio.sleep(0)


def _cont(sorted_vals: list[float], p: float) -> float:
    """percentile_cont: Postgres' linear interpolation over sorted values."""
    k = (len(sorted_vals) - 1) * p
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def turn_gaps(turns: list[dict]) -> dict[str, dict]:
    """The v_{prefix}_turn_gaps view in Python, over the in-memory turn rows
    of one session: for consecutive turns by idx, the gap from the previous
    turn's ended_at to the next turn's started_at, in ms, counted only when
    both are present (an open turn with ended_at None ends nothing). One
    result per next_role: gap count, percentile_cont p50/p95, and the raw
    values (negative = the turns overlapped, e.g. a barge-in)."""
    rows = sorted(turns, key=lambda t: t["idx"])
    gaps: dict[str, list[float]] = {}
    for prev, nxt in zip(rows, rows[1:]):
        if prev["ended_at"] is None or nxt["started_at"] is None:
            continue
        gaps.setdefault(nxt["role"], []).append((nxt["started_at"] - prev["ended_at"]) * 1000)
    return {
        role: {
            "gaps": len(vals),
            "gap_ms_p50": _cont(vals, 0.5),
            "gap_ms_p95": _cont(vals, 0.95),
            "values_ms": vals,
        }
        for role, vals in ((r, sorted(v)) for r, v in gaps.items())
    }


def interrupt_costs(turns: list[dict]) -> list[dict]:
    """The v_{prefix}_interrupt_cost view in Python, over the in-memory turn
    rows of one session: one row per closed interrupted bot turn, with how
    much of the bot's answer got through (spoken_fraction = speech_ms over
    duration_ms) and how long the two voices overlapped (overlap_ms: the
    bot's row closed after the user's row started). bot_turn_idx joins the
    words of v_{prefix}_barge_ins; user_turn_idx is the turn that cut in."""
    rows = sorted(turns, key=lambda t: t["idx"])
    out = []
    for i, b in enumerate(rows):
        if b["role"] != "bot" or not b["interrupted"] or b["ended_at"] is None:
            continue
        u = next((t for t in rows[i + 1:] if t["role"] == "user"), None)
        if u is None:
            continue  # the LATERAL join is inner: no following user turn, no row
        out.append({
            "bot_turn_idx": b["idx"],
            "bot_speech_ms": b["speech_ms"],
            "bot_duration_ms": b["duration_ms"],
            "spoken_fraction": (b["speech_ms"] / b["duration_ms"])
            if b["duration_ms"] else None,
            "overlap_ms": (b["ended_at"] - u["started_at"]) * 1000,
            "user_turn_idx": u["idx"],
        })
    return out


def sessions(turns: list[dict]) -> dict:
    """The speak-time columns of the v_{prefix}_sessions view in Python, over
    the in-memory turn rows of one session: the same coalesce rule as the SQL
    (speech_ms is the real spoken audio, frozen at the cut for interrupted
    bot turns; duration_ms is the fallback where the ledger wrote none)."""
    def speak(role: str) -> int:
        return sum(
            t["speech_ms"] if t["speech_ms"] is not None else t["duration_ms"]
            for t in turns if t["role"] == role
        )

    user, bot = speak("user"), speak("bot")
    return {
        "user_speech_ms": user,
        "bot_speech_ms": bot,
        "talk_ratio": bot / user if user > 0 else None,
    }


def hang_ups(turns: list[dict], session_ended_at: float | None) -> list[dict]:
    """The v_{prefix}_hang_ups view in Python, over the in-memory turn rows
    of one session: one row when the session's LAST bot turn was cut
    (interrupted, row closed) and the session itself is closed, so the last
    time the bot spoke in that call it never finished the answer. Both
    hang-up shapes count, the user cutting and leaving (no turn after the
    cut) and the user cutting, saying a last word and hanging up (a user
    turn after the cut, no bot after); no filter on that later user turn,
    the cut itself usually creates one. Unlike the other mirrors this needs
    the session's end time as a second argument: it is the one number the
    turn rows do not carry (sessions.ended_at), and None (an open session)
    means no rows, like the SQL's s.ended_at IS NOT NULL."""
    if session_ended_at is None:
        return []
    bots = [t for t in turns if t["role"] == "bot"]
    if not bots:
        return []
    b = max(bots, key=lambda t: t["idx"])
    if not b["interrupted"] or b["ended_at"] is None:
        return []
    return [{
        "bot_turn_idx": b["idx"],
        "bot_speech_ms": b["speech_ms"],
        "bot_duration_ms": b["duration_ms"],
        "spoken_fraction": (b["speech_ms"] / b["duration_ms"])
        if b["duration_ms"] else None,
        "hangup_delay_ms": (session_ended_at - b["ended_at"]) * 1000,
    }]
