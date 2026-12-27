"""Offline demo: one scripted conversation through the turn ledger.

Run from a checkout of this repo:

    python examples/demo.py

The script replays the frames a real Pipecat pipeline emits (VAD windows, STT
finals, TTS text, a tool call, a barge-in, a backchannel, and a hang-up
that ends the call on a cut answer) against the same
fakes the test suite uses: FakeClock for time, FakeWriter instead of Postgres,
and the pass-through Sink from tests/conftest.py. Nothing leaves the process:
no API keys, no database. The Postgres writer stays opt-in.

It prints the rows the writer would persist, then the summary numbers the
v_ledger_* SQL views compute for this session.

One thing the demo makes visible: in frame terms a backchannel and a barge-in
are the same event, user VAD firing while the bot speaks. The ledger does not
judge intent; the text of the turn that cut in is what tells them apart. That
is the question v_ledger_barge_ins answers on real data. The turn gaps
summary adds the other half: the dead air between turns comes straight from
the persisted timestamps, and a negative gap is a barge-in in the data, the
bot's row closing after the user's row already started. And the last scene
answers the question the README opens with: the bot's sign-off line is cut
and the caller leaves, the call ends on a cut answer, and v_ledger_hang_ups
is the view that finds calls that ended on a cut.
"""

import asyncio
import sys
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))  # src layout: runs from a checkout, no install needed

from loguru import logger  # noqa: E402

logger.remove()  # pipecat logs to loguru; keep the demo output clean

from pipecat.frames.frames import (  # noqa: E402
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    EndFrame,
    FunctionCallInProgressFrame,
    FunctionCallResultFrame,
    InterruptionFrame,
    TranscriptionFrame,
    TTSTextFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from tests.conftest import (  # noqa: E402
    FakeClock,
    FakeWriter,
    flush_out,
    hang_ups,
    interrupt_costs,
    make_ledger,
    sessions,
    turn_gaps,
)


def say(who: str, text: str):
    print(f"  {who:<5} {text}")


def short(text: str, n: int = 52) -> str:
    return text if len(text) <= n else text[: n - 1] + "..."


async def conversation():
    writer = FakeWriter()
    clock = FakeClock()
    processor, sink, push, writer, clock = await make_ledger(
        writer=writer, clock=clock, meta={"demo": "examples/demo.py"}
    )
    t0 = clock.t

    print("conversation (frames a pipeline would emit, FakeClock advances between them):")
    print()

    # 1. A clean user turn and the answer. ttfb starts when the user stops.
    say("user", "Hi, I need to cancel order 42.")
    await push(UserStartedSpeakingFrame())
    clock.advance(1.3)
    await push(TranscriptionFrame("Hi, I need to cancel order 42.", "user", "", ""))
    await push(UserStoppedSpeakingFrame())
    clock.advance(0.42)
    say("bot", "Of course, cancelling order 42 now.          [ttfb 420 ms]")
    await push(TTSTextFrame("Of course, cancelling order 42 now.", "sentence"))
    await push(BotStartedSpeakingFrame())
    clock.advance(0.6)
    await push(BotStoppedSpeakingFrame())

    # 2. A tool call runs before the bot can confirm; its time lands in ttfb.
    say("bot", "(runs cancel_order)")
    await push(FunctionCallInProgressFrame("cancel_order", "c1", {"order_id": 42}))
    clock.advance(1.8)
    await push(FunctionCallResultFrame("cancel_order", "c1", {"order_id": 42}, "cancelled"))
    clock.advance(0.3)
    say("bot", "Done, order 42 is cancelled.               [ttfb 3120 ms, tool time in it]")
    await push(TTSTextFrame("Done, order 42 is cancelled.", "sentence"))
    await push(BotStartedSpeakingFrame())
    clock.advance(0.4)
    await push(BotStoppedSpeakingFrame())

    # 3. Barge-in: the user talks over the bot mid-sentence.
    clock.advance(0.5)
    say("bot", "Your refund will arrive in five to seven business days...")
    await push(TTSTextFrame(
        "Your refund will arrive in five to seven business days and you will get an email.",
        "sentence",
    ))
    await push(BotStartedSpeakingFrame())
    clock.advance(1.2)
    say("user", "Actually, can you expedite it?             [barge-in]")
    await push(InterruptionFrame())
    await push(UserStartedSpeakingFrame())
    clock.advance(0.5)
    await push(TranscriptionFrame("Actually, can you expedite it?", "user", "", ""))
    await push(UserStoppedSpeakingFrame())
    await push(BotStoppedSpeakingFrame())

    # 4. Backchannel: identical frames, tiny turn. The rows do not judge intent;
    # the text is what tells a backchannel from a real barge-in.
    clock.advance(0.3)
    say("bot", "Let me check expedited options for you.")
    await push(TTSTextFrame("Let me check expedited options for you.", "sentence"))
    await push(BotStartedSpeakingFrame())
    clock.advance(0.8)
    say("user", "Mm-hm.                                     [backchannel]")
    await push(InterruptionFrame())
    await push(UserStartedSpeakingFrame())
    clock.advance(0.3)
    await push(TranscriptionFrame("Mm-hm.", "user", "", ""))
    await push(UserStoppedSpeakingFrame())
    await push(BotStoppedSpeakingFrame())

    # 5. Closing: the user thanks, the bot says goodbye.
    clock.advance(0.4)
    say("user", "Thanks, that's all.")
    await push(UserStartedSpeakingFrame())
    clock.advance(0.7)
    await push(TranscriptionFrame("Thanks, that's all.", "user", "", ""))
    await push(UserStoppedSpeakingFrame())
    clock.advance(0.35)
    say("bot", "Anytime. Goodbye!")
    await push(TTSTextFrame("Anytime. Goodbye!", "sentence"))
    await push(BotStartedSpeakingFrame())
    clock.advance(0.4)
    await push(BotStoppedSpeakingFrame())

    # 6. Hang-up: the bot starts one more line, the user cuts it and leaves.
    # The hang-up itself is not a turn: no user turn follows the cut and no
    # bot turn either, so the call ends on the cut answer. That is the shape
    # v_ledger_hang_ups finds, and why it does not filter on a later user
    # turn: the usual barge-in does create one, hanging up does not.
    clock.advance(0.5)
    say("bot", "One more thing, would you rate this call...  [cut, hang-up]")
    await push(TTSTextFrame("One more thing, would you rate this call out of ten?", "sentence"))
    await push(BotStartedSpeakingFrame())
    clock.advance(0.9)
    await push(InterruptionFrame())
    clock.advance(0.3)  # the transport needs a beat to stop the cut audio
    await push(BotStoppedSpeakingFrame())

    # 7. The line is dead: EndFrame seals the session and flushes everything once.
    clock.advance(0.2)
    await push(EndFrame())
    await flush_out(processor)

    # Rows: what the writer persisted (the SQL views read these tables).
    turns = [t for _, batch in writer.turns for t in batch]
    events = sorted((e for _, batch in writer.events for e in batch), key=lambda e: e["at"])

    print("\nrows the writer would persist (a Postgres ledger would hold these):")
    for t in sorted(turns, key=lambda t: t["idx"]):
        txt = short(t["text"])
        if t["role"] == "bot":
            ttfb = "none" if t["ttfb_ms"] is None else t["ttfb_ms"]
            window = f"ttfb {ttfb:>5} ms"
            flag = "  INTERRUPTED" if t["interrupted"] else ""
        else:
            window, flag = "speech", ""
        print(f'  #{t["idx"]} {t["role"]:<4} {t["duration_ms"]:>5} ms {window:<15}{flag} "{txt}"')

    print("events:")
    for e in events:
        p = e["payload"]
        if e["kind"] == "tool_call":
            state = f'error: {p["error"]}' if p["error"] else "ok"
            print(f'  {e["at"] - t0:>5.2f}s  tool_call {p["function_name"]}: '
                  f'{p["duration_ms"]} ms, {state}')
        else:
            mid = "mid-turn" if p["bot_open"] else "between turns"
            print(f'  {e["at"] - t0:>5.2f}s  interruption ({mid})')

    # Summary: the numbers the v_ledger_* views compute for this session.
    bots = [t for t in turns if t["role"] == "bot"]
    users = [t for t in turns if t["role"] == "user"]
    ttfbs = [t["ttfb_ms"] for t in bots if t["ttfb_ms"] is not None]
    barge = [t for t in bots if t["interrupted"]]
    costs = interrupt_costs(turns)
    hang = hang_ups(turns, writer.ended[0][1])
    tools = [e["payload"] for e in events if e["kind"] == "tool_call"]
    gaps = turn_gaps(turns)
    bot_g, user_g = gaps["bot"], gaps["user"]
    neg = sum(1 for g in gaps.values() for v in g["values_ms"] if v < 0)

    print("\nsummary (the numbers the v_ledger_* views compute for this session):")
    print(f"  turns       : {len(turns)} ({len(users)} user, {len(bots)} bot)")
    print(f"  ttfb        : {', '.join(map(str, ttfbs))} ms | median {int(median(ttfbs))} ms")
    pct = 100 * len(barge) // len(bots)
    print(f"  barge-ins   : {len(barge)} of {len(bots)} bot turns interrupted ({pct}%)")
    icost = " | ".join(
        f'#{c["bot_turn_idx"]}: {round(100 * c["spoken_fraction"])}% of the answer'
        f" spoken, overlap {round(c['overlap_ms'])} ms"
        for c in costs
    )
    print(f"  interrupt   : {icost}")
    hup = " | ".join(
        f"#{u['bot_turn_idx']}: {round(100 * u['spoken_fraction'])}% of the answer"
        f" spoken, call closed {round(u['hangup_delay_ms'])} ms after the cut"
        for u in hang
    ) or "none: every call ended after a completed bot turn"
    print(f"  hang-ups    : {hup}")
    print(f"  tool calls  : {len(tools)}, {sum(1 for t in tools if t['error'])} errors")
    print(
        f"  turn gaps   : to bot {bot_g['gaps']} gaps, p50 {round(bot_g['gap_ms_p50'])} /"
        f" p95 {round(bot_g['gap_ms_p95'])} ms | to user {user_g['gaps']} gaps,"
        f" p50 {round(user_g['gap_ms_p50'])} / p95 {round(user_g['gap_ms_p95'])} ms"
        f" ({neg} negative: barge-in overlap)"
    )
    spk = sessions(turns)
    ratio = f"{spk['talk_ratio']:.2f}" if spk["talk_ratio"] is not None else "n/a"
    print(
        f"  session speech: user {spk['user_speech_ms']} ms,"
        f" bot {spk['bot_speech_ms']} ms, talk ratio {ratio}"
    )
    duration = writer.ended[0][1] - writer.sessions[0]["started_at"]
    print(f"  session     : {duration:.2f} s, {processor.dropped_rows} dropped rows")
    print(f"  pass-through: {len(sink.frames)} frames reached the next processor untouched")

    # Self-check: the ledger must have recorded exactly the scripted conversation.
    assert (len(users), len(bots)) == (4, 6)
    assert len(barge) == 3
    assert len(tools) == 1 and tools[0]["duration_ms"] == 1800 and tools[0]["error"] is None
    assert ttfbs[:4] == [420, 3120, 4020, 300]
    # the last ttfbs cross a millisecond that float clock accumulation can
    # split either way (the ledger truncates to int)
    assert ttfbs[4] in (349, 350)
    assert ttfbs[5] in (1249, 1250)
    # v_ledger_turn_gaps: the tool call shows up as a 2100 ms gap to bot,
    # the barge-in and the backchannel as the two negative gaps to user.
    assert round(bot_g["gap_ms_p50"]) == 460 and round(bot_g["gap_ms_p95"]) == 1700
    assert round(user_g["gap_ms_p50"]) == -300 and bot_g["gaps"] == 6 and neg == 2
    # v_ledger_interrupt_cost: the two interrupted bot turns. The ledger
    # freezes speech_ms at the InterruptionFrame, so spoken_fraction is the
    # part of the answer that got through before the cut, not a flat 100%:
    # 1200 of 1700 ms for the real barge-in, 800 of 1100 for the
    # backchannel. The overlap (500 vs 300 ms) and the words in
    # v_ledger_barge_ins tell the two events apart.
    assert [(c["bot_turn_idx"], c["user_turn_idx"]) for c in costs] == [(3, 4), (5, 6)]
    assert [round(c["overlap_ms"]) for c in costs] == [500, 300]
    assert [(c["bot_speech_ms"], c["bot_duration_ms"]) for c in costs] == [(1200, 1700), (800, 1100)]
    assert [round(100 * c["spoken_fraction"]) for c in costs] == [71, 73]
    # v_ledger_hang_ups: the call ends on the cut survey line, the shape the
    # view exists for. No user turn and no bot turn after the cut: the
    # interruption itself is the goodbye. The ledger freezes speech_ms at
    # the cut (900 of the 1200 ms the row spans) and the session row closes
    # 200 ms after the bot's (teardown of a dead line), which the view
    # reports as hangup_delay_ms.
    assert [(u["bot_turn_idx"], round(u["hangup_delay_ms"])) for u in hang] == [(9, 200)]
    assert (hang[0]["bot_speech_ms"], hang[0]["bot_duration_ms"]) == (900, 1200)
    assert round(100 * hang[0]["spoken_fraction"]) == 75
    # v_sessions speak time: user speech is the VAD windows; bot speech is
    # speech_ms, frozen at each cut (4300 ms actually spoken of the 5400 ms
    # the rows span), so the talk ratio is the spoken 4300/2800, not 5400/2800.
    assert (spk["user_speech_ms"], spk["bot_speech_ms"]) == (2800, 4300)
    assert round(spk["talk_ratio"], 2) == 1.54
    assert processor.dropped_rows == 0 and len(writer.ended) == 1


if __name__ == "__main__":
    asyncio.run(conversation())
