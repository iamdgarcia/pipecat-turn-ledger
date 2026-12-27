"""The state machine: turns, late transcripts, interruptions, tools, flushes."""

from __future__ import annotations

from pipecat.frames.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    EndFrame,
    FunctionCallInProgressFrame,
    FunctionCallResultFrame,
    InterruptionFrame,
    TextFrame,
    TranscriptionFrame,
    TTSTextFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection

from pipecat_turn_ledger.ledger import TurnLedgerParams, TurnLedgerProcessor
from tests.conftest import FakeWriter, flush_out, make_ledger


async def test_every_frame_passes_through():
    processor, sink, push, writer, clock = await make_ledger()
    for frame in (TextFrame("noise"), UserStartedSpeakingFrame(), UserStoppedSpeakingFrame()):
        await push(frame)
    kinds = [type(f) for f in sink.frames]
    assert TextFrame in kinds and UserStartedSpeakingFrame in kinds


async def test_user_then_bot_turn_rows():
    processor, sink, push, writer, clock = await make_ledger(flush_turns=1)
    clock.advance(0.0)
    await push(UserStartedSpeakingFrame())
    clock.advance(1.2)
    await push(TranscriptionFrame("hello there", "u1", "", ""))
    clock.advance(0.1)
    await push(UserStoppedSpeakingFrame())  # user turn: 1300ms of speech

    clock.advance(0.5)
    await push(TTSTextFrame("Hi!", "sentence"))  # ttfb = 500ms since user stop
    clock.advance(0.7)
    await push(BotStartedSpeakingFrame())
    clock.advance(0.3)
    await push(BotStoppedSpeakingFrame())  # bot turn: 1000ms? no — from TTS text start

    # flush_turns=1 triggers a flush on the first closed turn
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    user = [t for t in all_turns if t["role"] == "user"]
    bot = [t for t in all_turns if t["role"] == "bot"]
    assert len(user) == 1 and len(bot) == 1
    assert user[0]["text"] == "hello there"
    assert user[0]["duration_ms"] == 1300
    assert user[0]["speech_ms"] == 1300
    assert bot[0]["text"] == "Hi!"
    assert bot[0]["ttfb_ms"] == 500
    # bot turn measured from first TTS text frame (0.5 after stop) to stop
    assert bot[0]["duration_ms"] == 1000
    assert bot[0]["interrupted"] is False
    # session row exists with the injected meta
    assert writer.sessions and writer.sessions[0]["id"]


async def test_late_stt_final_attaches_to_its_turn():
    processor, sink, push, writer, clock = await make_ledger()
    await push(UserStartedSpeakingFrame())
    await push(TranscriptionFrame("par", "u1", "", ""))
    await push(UserStoppedSpeakingFrame())
    clock.advance(0.4)  # the STT final lands after the stop
    await push(TranscriptionFrame("partial", "u1", "", ""))
    await push(TTSTextFrame("ok", "sentence"))
    await push(BotStartedSpeakingFrame())
    await push(BotStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    user = next(t for t in all_turns if t["role"] == "user")
    assert user["text"] == "par partial"


async def test_fresh_orphan_seeds_next_user_turn():
    processor, sink, push, writer, clock = await make_ledger()
    # STT partials arrive before VAD fires: pre-speech text joins the utterance
    await push(TranscriptionFrame("ghost", "u1", "", ""))
    await push(UserStartedSpeakingFrame())
    await push(TranscriptionFrame("real", "u1", "", ""))
    await push(UserStoppedSpeakingFrame())
    await push(TTSTextFrame("hm", "sentence"))
    await push(BotStartedSpeakingFrame())
    await push(BotStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    events = [e for _, es in writer.events for e in es]
    assert not [e for e in events if e["kind"] == "transcript_orphan"]
    all_turns = [t for _, ts in writer.turns for t in ts]
    user = next(t for t in all_turns if t["role"] == "user")
    assert user["text"] == "ghost real"


async def test_stale_orphan_becomes_event():
    processor, sink, push, writer, clock = await make_ledger()
    await push(TranscriptionFrame("ghost", "u1", "", ""))
    clock.advance(30)  # nothing started for half a minute: it belongs to nobody
    await push(UserStartedSpeakingFrame())
    await push(TranscriptionFrame("real", "u1", "", ""))
    await push(UserStoppedSpeakingFrame())
    await push(TTSTextFrame("hm", "sentence"))
    await push(BotStartedSpeakingFrame())
    await push(BotStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    events = [e for _, es in writer.events for e in es]
    orphans = [e for e in events if e["kind"] == "transcript_orphan"]
    assert len(orphans) == 1 and orphans[0]["payload"]["text"] == "ghost"
    all_turns = [t for _, ts in writer.turns for t in ts]
    user = next(t for t in all_turns if t["role"] == "user")
    assert user["text"] == "real"


async def test_interruption_marks_bot_turn():
    processor, sink, push, writer, clock = await make_ledger()
    await push(TTSTextFrame("let me explain the whole", "sentence"))
    await push(BotStartedSpeakingFrame())
    clock.advance(1.2)
    await push(InterruptionFrame())  # the cut: 1.2 s of audio got through
    clock.advance(0.5)
    await push(BotStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    bot = next(t for t in all_turns if t["role"] == "bot")
    assert bot["interrupted"] is True
    # speech froze at the interruption; the row still closes at BotStopped
    assert bot["speech_ms"] == 1200 and bot["duration_ms"] == 1700
    events = [e for _, es in writer.events for e in es]
    assert any(e["kind"] == "interruption" for e in events)


async def test_double_interruption_first_wins_and_endframe_keeps_frozen():
    processor, sink, push, writer, clock = await make_ledger()
    await push(TTSTextFrame("long answer", "sentence"))
    await push(BotStartedSpeakingFrame())
    clock.advance(0.8)
    await push(InterruptionFrame())
    clock.advance(0.4)
    await push(InterruptionFrame())  # second cut: the first one already froze speech
    await push(EndFrame())  # the session closes with the bot turn still open
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    bot = next(t for t in all_turns if t["role"] == "bot")
    assert bot["interrupted"] is True
    assert bot["speech_ms"] == 800  # the first interruption wins
    assert bot["duration_ms"] == 1200  # the row still spans to the EndFrame


async def test_tool_call_duration_and_error():
    processor, sink, push, writer, clock = await make_ledger()
    await push(FunctionCallInProgressFrame("get_weather", "c1", {"city": "x"}))
    clock.advance(2.4)
    await push(FunctionCallResultFrame("get_weather", "c1", {"city": "x"}, "sunny", error=None))
    await push(FunctionCallInProgressFrame("slow_tool", "c2", {}))
    clock.advance(1.0)
    await push(FunctionCallResultFrame("slow_tool", "c2", {}, None, error="timeout"))
    await push(EndFrame())
    await flush_out(processor)
    events = [e for _, es in writer.events for e in es if e["kind"] == "tool_call"]
    by_id = {e["payload"]["tool_call_id"]: e["payload"] for e in events}
    assert by_id["c1"]["duration_ms"] == 2400
    assert by_id["c1"]["error"] is None
    assert by_id["c2"]["duration_ms"] == 1000
    assert by_id["c2"]["error"] == "timeout"


async def test_greeting_bot_has_no_ttfb():
    processor, sink, push, writer, clock = await make_ledger()
    await push(TTSTextFrame("Hello!", "sentence"))  # no user turn ever
    await push(BotStartedSpeakingFrame())
    await push(BotStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    bot = next(t for t in all_turns if t["role"] == "bot")
    assert bot["ttfb_ms"] is None


async def test_ttfb_window_expires():
    processor, sink, push, writer, clock = await make_ledger()
    await push(UserStartedSpeakingFrame())
    await push(UserStoppedSpeakingFrame())
    clock.advance(120)  # bot answers two minutes later
    await push(TTSTextFrame("late reply", "sentence"))
    await push(BotStartedSpeakingFrame())
    await push(BotStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    bot = next(t for t in all_turns if t["role"] == "bot")
    assert bot["ttfb_ms"] is None


async def test_writer_failure_drops_and_counts():
    writer = FakeWriter()
    processor, sink, push, _, clock = await make_ledger(writer=writer, flush_turns=1)
    writer.fail_on = 1  # session write succeeds (call 1), everything after fails
    await push(UserStartedSpeakingFrame())
    await push(UserStoppedSpeakingFrame())
    await flush_out(processor)
    assert processor.dropped_rows == 1
    # the ledger keeps working after the failure
    writer.fail_on = None
    await push(UserStartedSpeakingFrame())
    await push(UserStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    assert len(all_turns) == 1  # only the second turn made it


async def test_endframe_flushes_everything_once():
    writer = FakeWriter()
    processor, sink, push, _, clock = await make_ledger(writer=writer)
    await push(UserStartedSpeakingFrame())
    await push(UserStoppedSpeakingFrame())
    await push(UserStartedSpeakingFrame())
    await push(UserStoppedSpeakingFrame())
    await push(EndFrame())
    await flush_out(processor)
    all_turns = [t for _, ts in writer.turns for t in ts]
    assert len(all_turns) == 2
    assert len(writer.ended) == 1
    assert writer.ended[0][1] is not None


async def test_no_writer_still_passes_frames():
    processor = TurnLedgerProcessor(params=TurnLedgerParams(writer=None))
    # no session, no writer: observing must not raise
    await processor.process_frame(TextFrame("x"), FrameDirection.DOWNSTREAM)
    await processor.process_frame(UserStartedSpeakingFrame(), FrameDirection.DOWNSTREAM)
    await processor.process_frame(UserStoppedSpeakingFrame(), FrameDirection.DOWNSTREAM)
