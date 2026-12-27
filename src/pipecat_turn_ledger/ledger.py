"""The ledger: one pass-through processor that turns a conversation into rows.

Place it anywhere in the downstream chain (after the transport input is the
usual spot). It observes the frames flowing through, maintains a small state
machine per conversation, and hands batches of turns and events to a writer
whenever the buffer fills or the session ends. It never blocks the pipeline:
writes are scheduled in the background, a failing writer drops the batch and
keeps counting, and every frame — including the ones it cares about — is
pushed downstream exactly as it arrived.

What one row means: a *turn* is one user utterance (VAD window, text from the
transcription frames seen during it, plus late STT finals until the bot
starts answering) or one bot utterance (from the first ``TTSTextFrame`` of a
reply until the transport reports the bot's mouth closed). Bot turns carry
``ttfb_ms`` — the time from the user's last stop to the bot starting to
speak — when the reply answered a user turn within the freshness window.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from typing import Any, Callable

from pipecat.frames.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    EndFrame,
    Frame,
    FunctionCallInProgressFrame,
    FunctionCallResultFrame,
    InterruptionFrame,
    StartFrame,
    TranscriptionFrame,
    TTSTextFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

logger = logging.getLogger(__name__)

__all__ = ["TurnLedgerParams", "TurnLedgerProcessor"]

#: A bot reply counts as an answer if the user stopped speaking at most this
#: long before it started. Older than that and it is a prompt or a greeting,
#: not a response.
TTFB_WINDOW_S = 30.0

# Late STT finals only attach while no new turn has started; anything older
# is an orphan and gets logged as one instead of glued to the wrong turn.
ORPHAN_MAX_S = 5.0


class TurnLedgerParams:
    """Knobs for the ledger.

    Args:
        flush_turns: Buffer this many closed turns before scheduling a write.
        flush_events: Same, for events.
        meta: Arbitrary JSON-safe context stored on the session row (model,
            pipeline, deployment, whatever the app wants to slice by later).
        writer: Anything implementing ``write_session`` / ``write_turns`` /
            ``write_events`` / ``end_session`` / ``close``. The bundled
            Postgres writer is :class:`pipecat_turn_ledger.writer.
            PostgresLedgerWriter`; tests use fakes.
        clock: Epoch-seconds callable, injectable for tests.
    """

    def __init__(
        self,
        *,
        flush_turns: int = 25,
        flush_events: int = 100,
        meta: dict[str, Any] | None = None,
        writer: Any = None,
        clock: Callable[[], float] = time.time,
    ):
        self.flush_turns = flush_turns
        self.flush_events = flush_events
        self.meta = meta or {}
        self.writer = writer
        self.clock = clock


class TurnLedgerProcessor(FrameProcessor):
    """Persists turns, interruptions and tool calls to a ledger writer.

    The processor is pass-through: every frame continues downstream untouched.
    It only reads. Wiring it in cannot change what the rest of the pipeline
    sees.

    Rows are plain dicts with epoch-float timestamps; the writer converts to
    the database types. ``dropped_rows`` counts rows lost to writer failures
    so dashboards can alert on a broken connection.
    """

    def __init__(self, *, params: TurnLedgerParams | None = None):
        super().__init__()
        self._params = params or TurnLedgerParams()
        self._clock = self._params.clock

        self._session_id: str | None = None
        self._session_started: float | None = None
        self._ended: bool = False

        self._turn_idx = 0
        self._turns: list[dict] = []  # closed turns, awaiting flush
        self._events: list[dict] = []

        # Open state: at most one open turn per role, plus the last user turn
        # which stays text-open for late STT finals.
        self._open_user: dict | None = None
        self._open_bot: dict | None = None
        self._last_user_turn: dict | None = None
        self._last_user_stop: float | None = None
        self._orphan_text: tuple[str, float] | None = None  # (text, at)
        self._interrupted: bool = False
        self._calls: dict[str, tuple[str, float]] = {}  # tool_call_id -> (name, started)

        self._flush_task: asyncio.Task | None = None
        #: Rows a write failure has dropped, for dashboards.
        self.dropped_rows: int = 0

    # -- lifecycle ---------------------------------------------------------

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        try:
            self._observe(frame, direction)
        except Exception:  # noqa: BLE001 — the ledger must never break the call
            logger.exception("turn-ledger: failed to observe a frame")
        await self.push_frame(frame, direction)

    async def cleanup(self):
        if self._flush_task:
            self._flush_task.cancel()
            self._flush_task = None
        if self._params.writer:
            try:
                await self._params.writer.close()
            except Exception:  # noqa: BLE001
                logger.exception("turn-ledger: writer close failed")
        await super().cleanup()

    # -- state machine -----------------------------------------------------

    def _observe(self, frame: Frame, direction: FrameDirection):
        now = self._clock()

        if isinstance(frame, StartFrame) and direction == FrameDirection.DOWNSTREAM:
            self._session_id = str(uuid.uuid4())
            self._session_started = now
            return

        if isinstance(frame, EndFrame) and direction == FrameDirection.DOWNSTREAM:
            self._end(now)
            return

        if isinstance(frame, UserStartedSpeakingFrame):
            seed = self._seal_orphan_text(now)
            self._open_user = {
                "role": "user",
                "idx": self._turn_idx,
                "started_at": now,
                "ended_at": None,
                "duration_ms": None,
                "speech_ms": None,
                "ttfb_ms": None,
                "interrupted": False,
                "text": seed or "",
            }
            self._turn_idx += 1
            self._last_user_turn = self._open_user
            return

        if isinstance(frame, UserStoppedSpeakingFrame):
            turn = self._open_user
            if turn:
                turn["ended_at"] = now
                turn["duration_ms"] = int(round((now - turn["started_at"]) * 1000))
                turn["speech_ms"] = turn["duration_ms"]
                self._turns.append(turn)
                self._open_user = None
                self._maybe_flush()
            self._last_user_stop = now
            return

        if isinstance(frame, TranscriptionFrame):
            text = frame.text or ""
            if not text:
                return
            if self._open_user:
                self._append_text(self._open_user, text)
            elif self._last_user_turn is not None:
                self._append_text(self._last_user_turn, text)
            else:
                self._orphan_text = (text, now)
            return

        if isinstance(frame, TTSTextFrame):
            turn = self._open_bot
            if turn is None:
                ttfb = None
                if self._last_user_stop is not None and now - self._last_user_stop <= TTFB_WINDOW_S:
                    ttfb = int((now - self._last_user_stop) * 1000)
                turn = self._open_bot = {
                    "role": "bot",
                    "idx": self._turn_idx,
                    "started_at": now,
                    "ended_at": None,
                    "duration_ms": None,
                    "speech_ms": None,
                    "ttfb_ms": ttfb,
                    "interrupted": False,
                    "text": "",
                }
                self._turn_idx += 1
            self._append_text(turn, frame.text or "")
            return

        if isinstance(frame, BotStartedSpeakingFrame):
            if self._open_bot is None:
                # Audio without text frames (voice-to-voice services): still a
                # turn, just a wordless one until text shows up.
                self._open_bot = {
                    "role": "bot",
                    "idx": self._turn_idx,
                    "started_at": now,
                    "ended_at": None,
                    "duration_ms": None,
                    "speech_ms": None,
                    "ttfb_ms": None,
                    "interrupted": False,
                    "text": "",
                }
                self._turn_idx += 1
            return

        if isinstance(frame, BotStoppedSpeakingFrame):
            turn = self._open_bot
            if turn:
                turn["ended_at"] = now
                turn["duration_ms"] = int(round((now - turn["started_at"]) * 1000))
                turn["speech_ms"] = (
                    turn["speech_ms"]
                    if turn["speech_ms"] is not None
                    else turn["duration_ms"]
                )
                turn["interrupted"] = self._interrupted
                self._turns.append(turn)
                self._open_bot = None
                self._maybe_flush()
            self._interrupted = False
            return

        if isinstance(frame, InterruptionFrame):
            self._interrupted = True
            # the pipeline cut stops the audio here, not BotStopped: freeze what got through
            bot = self._open_bot
            if bot is not None and bot["speech_ms"] is None:
                bot["speech_ms"] = int(round((now - bot["started_at"]) * 1000))
            self._events.append({
                "at": now,
                "kind": "interruption",
                "payload": {"bot_open": self._open_bot is not None},
            })
            self._maybe_flush()
            return

        if isinstance(frame, FunctionCallInProgressFrame):
            self._calls[frame.tool_call_id] = (frame.function_name, now)
            return

        if isinstance(frame, FunctionCallResultFrame):
            started = self._calls.pop(frame.tool_call_id, None)
            self._events.append({
                "at": now,
                "kind": "tool_call",
                "payload": {
                    "function_name": frame.function_name,
                    "tool_call_id": frame.tool_call_id,
                    "duration_ms": int(round((now - started[1]) * 1000)) if started else None,
                    "error": frame.error,
                    "has_result": frame.result is not None,
                },
            })
            self._maybe_flush()
            return

    def _append_text(self, turn: dict, text: str):
        turn["text"] = f"{turn['text']} {text}".strip() if turn["text"] else text

    def _seal_orphan_text(self, now: float) -> str | None:
        """Close the orphan window; fresh text seeds the starting user turn
        (STT partials commonly arrive before VAD fires), stale text is logged."""
        orphan, self._orphan_text = self._orphan_text, None
        if not orphan:
            return None
        text, at = orphan
        if now - at <= ORPHAN_MAX_S:
            return text
        self._events.append({
            "at": at,
            "kind": "transcript_orphan",
            "payload": {"text": text},
        })
        return None

    def _end(self, now: float):
        if self._ended or self._session_id is None:
            return
        self._ended = True
        for turn in (self._open_user, self._open_bot):
            if turn:
                turn["ended_at"] = now
                turn["duration_ms"] = int(round((now - turn["started_at"]) * 1000))
                if turn["role"] == "user":
                    turn["speech_ms"] = turn["duration_ms"]
                turn["interrupted"] = turn["interrupted"] or self._interrupted
                self._turns.append(turn)
        self._open_user = None
        self._open_bot = None
        self._schedule_flush(final=True)

    # -- flush -------------------------------------------------------------

    def _maybe_flush(self):
        if len(self._turns) >= self._params.flush_turns or len(self._events) >= self._params.flush_events:
            self._schedule_flush()

    def _schedule_flush(self, final: bool = False):
        if not self._session_id or not self._params.writer:
            return
        turns = self._turns
        events = self._events
        self._turns = []
        self._events = []
        session = {
            "id": self._session_id,
            "started_at": self._session_started,
            "meta": self._params.meta,
        }
        final_end = self._clock() if final else None
        prev = self._flush_task
        # Chained flushes serialize writes (one asyncpg connection) without
        # ever cancelling a batch in flight: nothing is lost, nothing races.
        self._flush_task = asyncio.create_task(
            self._flush(prev, session, turns, events, final, final_end)
        )

    async def _flush(
        self,
        prev: asyncio.Task | None,
        session: dict,
        turns: list[dict],
        events: list[dict],
        final: bool,
        final_end: float | None,
    ):
        if prev:
            try:
                await prev
            except asyncio.CancelledError:
                pass
        writer = self._params.writer
        try:
            await writer.write_session(session)
            if turns:
                await writer.write_turns(session["id"], turns)
            if events:
                await writer.write_events(session["id"], events)
            if final:
                await writer.end_session(session["id"], final_end)
        except Exception:  # noqa: BLE001 — drop, count, keep the call alive
            logger.exception("turn-ledger: write failed, dropping %d rows", len(turns) + len(events))
            self.dropped_rows += len(turns) + len(events)
