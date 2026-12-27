<div align="center">
  <a href="https://github.com/pipecat-ai/pipecat">
    <img alt="Pipecat" width="220px" height="auto" src="https://raw.githubusercontent.com/pipecat-ai/pipecat/main/pipecat.png">
  </a>
  <p><em>A community integration for <a href="https://github.com/pipecat-ai/pipecat">Pipecat</a></em></p>
</div>

# pipecat-turn-ledger

[![CI](https://github.com/iamdgarcia/pipecat-turn-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/iamdgarcia/pipecat-turn-ledger/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![Python](https://img.shields.io/pypi/pyversions/pipecat-turn-ledger)](https://pypi.org/project/pipecat-turn-ledger)
[![Pipecat](https://img.shields.io/Pipecat-1.15.1-brightgreen)](https://github.com/pipecat-ai/pipecat)

**What you get:** every turn of your realtime voice conversations in Postgres,
and the numbers voice engineers actually debug with — response latency
(time from the user's last word to the bot's mouth opening), the dead air
between turns, barge-ins, tool health — as ready-made SQL views.

**What you do:** drop one pass-through processor into your Pipecat pipeline,
point it at a Postgres connection string, and query. That's the whole
integration.

## Why

Voice agent bugs don't reproduce from logs alone. "Users hang up mid-answer"
is a database question: was the bot slow on those turns? Were they
interrupted? Did a tool stall right before? Nobody keeps that data because
voice pipelines produce frames, not rows, and wiring a conversation into SQL
by hand is a day of plumbing nobody wants to repeat.

This package is that plumbing, once, for everyone. It watches the frames that
already flow through your pipeline — VAD, transcriptions, TTS text, tool
calls, interruptions — and turns them into rows while the call runs. It never
blocks the pipeline, never modifies a frame, and a broken database connection
drops a batch and keeps the call alive.

## Install

```bash
pip install pipecat-turn-ledger            # frame state machine only
pip install "pipecat-turn-ledger[postgres]"  # + asyncpg for the bundled writer
```

## Quickstart (runs on Neon)

```bash
pip install "pipecat-turn-ledger[postgres]"
export DATABASE_URL="postgresql://user:pass@ep-xxx.neon.tech/neondb?sslmode=require"
```

```python
from pipecat_turn_ledger import PostgresLedgerWriter, TurnLedgerParams, TurnLedgerProcessor

ledger = TurnLedgerProcessor(
    params=TurnLedgerParams(
        writer=PostgresLedgerWriter(os.environ["DATABASE_URL"]),
        meta={"model": "gemini-2.0-flash", "stt": "deepgram", "env": "prod"},
    )
)

pipeline = Pipeline(
    [
        transport.input(),          # VAD + transcription frames flow downstream
        stt,
        ledger,                     # <-- anywhere in the chain, both directions
        context_aggregator.user(),
        llm,
        tts,
        transport.output(),
        context_aggregator.assistant(),
    ]
)
```

The schema (tables `ledger_sessions`, `ledger_turns`, `ledger_events`) is
created automatically on first connect. Any managed Postgres works; on
[Neon](https://neon.tech) the free tier is enough to start.

Because everything is plain Postgres, Neon's branching gives you something
batch pipelines don't: a copy of a real session database per pull request, so
you can tune a view or a metric against production-shaped conversations
without touching production.

## The data

One row per turn. A *turn* is one user utterance (VAD window plus the STT
finals that belong to it) or one bot utterance (from the first TTS text frame
of a reply until the transport reports the bot stopped speaking).

| column | meaning |
|--------|---------|
| `role` | `user` or `bot` |
| `started_at` / `ended_at` / `duration_ms` | the utterance window |
| `speech_ms` | speech duration (VAD for users, output transport for bots) |
| `ttfb_ms` | bot turns only: time from the user's last stop to the bot starting to speak. The number users perceive as "the agent is slow" |
| `interrupted` | the user talked over this bot turn |
| `text` | accumulated transcript (STT finals may arrive late; upserts handle it) |

Events are the sparse instruments: `interruption` (with whether the bot was
mid-turn), `tool_call` (paired `FunctionCallInProgressFrame` →
`FunctionCallResultFrame`, so duration and errors come free), and
`transcript_orphan` when a final transcript belongs to no turn.

## The views

| view | question it answers |
|------|---------------------|
| `v_ledger_sessions` | turns per session, ttfb p50/p95, interruption rate, talk ratio |
| `v_ledger_barge_ins` | every interrupted bot turn with the user words that cut it |
| `v_ledger_tool_calls` | calls, error rate and duration p50/p95 per function |
| `v_ledger_turn_gaps` | dead air between turns: gap count and p50/p95 to the next speaker (`bot` gap = felt latency, `user` gap = human silence, negative gap = barge-in overlap) |
| `v_ledger_interrupt_cost` | what each barge-in cost: per interrupted bot turn, how much of the answer got through (`spoken_fraction`) and how long bot and user talked over each other (`overlap_ms`) |
| `v_ledger_hang_ups` | calls that ended on a cut: the closed sessions whose last bot turn was interrupted, how much of that answer got through (`spoken_fraction`) and how long after the cut the call itself ended (`hangup_delay_ms`) |

```sql
-- Which sessions had the user waiting longest?
SELECT session_id, ttfb_ms_p95, interruptions, talk_ratio
FROM v_ledger_sessions
ORDER BY ttfb_ms_p95 DESC NULLS LAST
LIMIT 10;

-- What do users say right after they interrupt the bot?
SELECT bot_text, user_text, count(*) OVER () AS total
FROM v_ledger_barge_ins
ORDER BY user_started_at
LIMIT 20;

-- Is any tool quietly failing?
SELECT function_name, calls, errors, duration_ms_p95
FROM v_ledger_tool_calls
WHERE errors > 0 OR duration_ms_p95 > 3000;

-- Which sessions leave users waiting in the gaps between turns?
SELECT session_id,
       max(gap_ms_p95) FILTER (WHERE next_role = 'bot') AS bot_gap_ms_p95,
       max(gap_ms_p95) FILTER (WHERE next_role = 'user') AS user_gap_ms_p95
FROM v_ledger_turn_gaps
GROUP BY session_id
ORDER BY bot_gap_ms_p95 DESC NULLS LAST
LIMIT 10;

-- What did each barge-in cost the bot's answer, and how long
-- did the two voices talk over each other?
SELECT session_id, bot_turn_idx, spoken_fraction, overlap_ms, user_turn_idx
FROM v_ledger_interrupt_cost
ORDER BY overlap_ms DESC NULLS LAST
LIMIT 20;

-- How many calls end with the bot cut off mid-answer, and how much
-- of that last answer gets through on average?
SELECT count(*) AS hang_ups, avg(spoken_fraction) AS avg_spoken_fraction
FROM v_ledger_hang_ups;
```

## Example (offline, no database)

From a checkout of this repo:

```bash
python examples/demo.py
```

One scripted conversation (a cancellation flow) runs through the ledger with
the same fakes the test suite uses: `FakeClock` for time, an in-memory
`FakeWriter` instead of Postgres, and the pass-through `Sink`. No keys, no
database, nothing leaves the process. It prints the rows the writer would
persist and the summary numbers the SQL views compute: turns, ttfb,
barge-ins, tool health, turn gaps.

The demo also makes one property of the data visible: in frame terms a
backchannel and a barge-in are the same event, user VAD firing while the bot
speaks. The ledger does not judge intent; the text of the turn that cut in is
what tells them apart. That is exactly the question `v_ledger_barge_ins`
answers on real data. `v_ledger_interrupt_cost` adds the numbers: how much of
the answer was already spoken and how long the two voices overlapped. And the
last scene answers the question the Why section opens with: the bot's sign-off
is cut and the caller leaves, and `v_ledger_hang_ups` is the view that finds
calls that ended on a cut.

## Design notes

- **Pass-through, always.** Every frame is pushed downstream exactly as it
  arrived. The ledger observes; it never drives the pipeline.
- **Writes are background tasks**, batched (default: 25 turns or 100 events)
  and chained, so one asyncpg connection never sees two writes at once. A
  write failure drops the batch, counts it in `processor.dropped_rows`, and
  the call continues. The final flush happens at `EndFrame`.
- **Any writer works.** The processor duck-types five methods
  (`write_session`, `write_turns`, `write_events`, `end_session`, `close`);
  the state machine has zero database dependencies. Point it at a different
  sink (DuckDB, ClickHouse, a test fake) by implementing those.
- **Timestamps are epoch floats in memory**, converted to `timestamptz` at
  the writer boundary. All times are arrival times at the processor — the
  same perspective as the user's ear.
- **Prefix-friendly schema** (`table_prefix`) for sharing one database across
  environments. Views use `CREATE OR REPLACE`, so a version bump upgrades an
  existing database in place.

## Related

The latency shape this package stores — user stop to bot speech, and where
the milliseconds go — is the subject of our research on realtime
conversational agents:
[trajectory-grammars-voice](https://github.com/iamdgarcia/trajectory-grammars-voice).

## License

MIT. See [LICENSE](LICENSE).
