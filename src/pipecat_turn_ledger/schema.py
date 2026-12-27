"""SQL schema created by PostgresLedgerWriter on first connect.

Three tables (sessions, turns, events) and six views for the numbers a
voice engineer actually opens a database for: latency, the dead air between
turns, barge-ins, what each barge-in cost the bot's answer, which calls
ended on a cut, tool health. Plain Postgres — runs as-is on Neon or any
other managed Postgres.
"""

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS {prefix}_sessions (
  id uuid PRIMARY KEY,
  started_at timestamptz NOT NULL,
  ended_at timestamptz,
  meta jsonb NOT NULL DEFAULT '{{}}'::jsonb
);

CREATE TABLE IF NOT EXISTS {prefix}_turns (
  session_id uuid NOT NULL REFERENCES {prefix}_sessions(id) ON DELETE CASCADE,
  idx int NOT NULL,
  role text NOT NULL CHECK (role IN ('user','bot')),
  started_at timestamptz NOT NULL,
  ended_at timestamptz,
  duration_ms int,
  speech_ms int,
  ttfb_ms int,
  interrupted boolean NOT NULL DEFAULT false,
  text text NOT NULL DEFAULT '',
  PRIMARY KEY (session_id, idx)
);

CREATE TABLE IF NOT EXISTS {prefix}_events (
  session_id uuid NOT NULL REFERENCES {prefix}_sessions(id) ON DELETE CASCADE,
  at timestamptz NOT NULL,
  kind text NOT NULL,
  payload jsonb NOT NULL DEFAULT '{{}}'::jsonb
);

CREATE INDEX IF NOT EXISTS ix_{prefix}_events_session_at
  ON {prefix}_events (session_id, at);

CREATE OR REPLACE VIEW v_{prefix}_sessions AS
SELECT
  s.id AS session_id,
  s.started_at,
  s.ended_at,
  count(t.*) FILTER (WHERE t.role = 'user') AS user_turns,
  count(t.*) FILTER (WHERE t.role = 'bot') AS bot_turns,
  count(t.*) FILTER (WHERE t.interrupted) AS interruptions,
  percentile_cont(0.5) WITHIN GROUP (ORDER BY t.ttfb_ms)
    FILTER (WHERE t.role = 'bot' AND t.ttfb_ms IS NOT NULL) AS ttfb_ms_p50,
  percentile_cont(0.95) WITHIN GROUP (ORDER BY t.ttfb_ms)
    FILTER (WHERE t.role = 'bot' AND t.ttfb_ms IS NOT NULL) AS ttfb_ms_p95,
  -- speech over duration: speech_ms freezes at the cut (O-0037), duration_ms is the fallback
  coalesce(sum(coalesce(t.speech_ms, t.duration_ms)) FILTER (WHERE t.role = 'user'), 0) AS user_speech_ms,
  coalesce(sum(coalesce(t.speech_ms, t.duration_ms)) FILTER (WHERE t.role = 'bot'), 0) AS bot_speech_ms,
  CASE WHEN sum(t.duration_ms) FILTER (WHERE t.role = 'user') > 0
       THEN sum(coalesce(t.speech_ms, t.duration_ms)) FILTER (WHERE t.role = 'bot')::numeric
            / sum(coalesce(t.speech_ms, t.duration_ms)) FILTER (WHERE t.role = 'user')
  END AS talk_ratio
FROM {prefix}_sessions s
LEFT JOIN {prefix}_turns t ON t.session_id = s.id
GROUP BY s.id;

CREATE OR REPLACE VIEW v_{prefix}_barge_ins AS
SELECT
  b.session_id,
  b.idx AS bot_turn_idx,
  b.text AS bot_text,
  u.started_at AS user_started_at,
  u.text AS user_text
FROM {prefix}_turns b
JOIN LATERAL (
  SELECT * FROM {prefix}_turns u
  WHERE u.session_id = b.session_id AND u.idx > b.idx AND u.role = 'user'
  ORDER BY u.idx
  LIMIT 1
) u ON true
WHERE b.interrupted;

CREATE OR REPLACE VIEW v_{prefix}_tool_calls AS
SELECT
  session_id,
  payload->>'function_name' AS function_name,
  count(*) AS calls,
  count(*) FILTER (WHERE payload->>'error' IS NOT NULL) AS errors,
  percentile_cont(0.5) WITHIN GROUP (ORDER BY (payload->>'duration_ms')::numeric)
    FILTER (WHERE payload->>'duration_ms' IS NOT NULL) AS duration_ms_p50,
  percentile_cont(0.95) WITHIN GROUP (ORDER BY (payload->>'duration_ms')::numeric)
    FILTER (WHERE payload->>'duration_ms' IS NOT NULL) AS duration_ms_p95
FROM {prefix}_events
WHERE kind = 'tool_call'
GROUP BY session_id, payload->>'function_name';

-- Dead air between turns: for every turn, the gap from the previous turn's
-- end to this turn's start. Gap to 'bot' is the silence the user waits
-- through (felt response latency); gap to 'user' is the human's own pause.
-- A negative gap means the turns overlapped: a barge-in, where the user's
-- row starts before the bot's row closes.
CREATE OR REPLACE VIEW v_{prefix}_turn_gaps AS
WITH ordered AS (
  SELECT
    session_id,
    role AS next_role,
    started_at,
    lag(ended_at) OVER (PARTITION BY session_id ORDER BY idx) AS prev_ended_at
  FROM {prefix}_turns
)
SELECT
  session_id,
  next_role,
  count(*) AS gaps,
  percentile_cont(0.5) WITHIN GROUP (ORDER BY (extract(epoch FROM (started_at - prev_ended_at)) * 1000)) AS gap_ms_p50,
  percentile_cont(0.95) WITHIN GROUP (ORDER BY (extract(epoch FROM (started_at - prev_ended_at)) * 1000)) AS gap_ms_p95
FROM ordered
WHERE prev_ended_at IS NOT NULL AND started_at IS NOT NULL
GROUP BY session_id, next_role;

-- The cost of each barge-in: for every interrupted bot turn, how much of
-- the answer the bot got through (spoken_fraction) and how long the two
-- voices talked over each other (overlap_ms: the bot's row closes after
-- the user's row started, so the overlap is the delay of the cut). The
-- words of the same rows live in v_{prefix}_barge_ins, joinable by
-- (session_id, bot_turn_idx); this view holds the numbers.
CREATE OR REPLACE VIEW v_{prefix}_interrupt_cost AS
SELECT
  b.session_id,
  b.idx AS bot_turn_idx,
  b.speech_ms AS bot_speech_ms,
  b.duration_ms AS bot_duration_ms,
  CASE WHEN b.duration_ms > 0
       THEN b.speech_ms::numeric / b.duration_ms
  END AS spoken_fraction,
  (extract(epoch FROM (b.ended_at - u.started_at)) * 1000) AS overlap_ms,
  u.idx AS user_turn_idx
FROM {prefix}_turns b
JOIN LATERAL (
  SELECT * FROM {prefix}_turns u
  WHERE u.session_id = b.session_id AND u.idx > b.idx AND u.role = 'user'
  ORDER BY u.idx
  LIMIT 1
) u ON true
WHERE b.interrupted AND b.ended_at IS NOT NULL;

-- Calls that ended on a cut: closed sessions whose LAST bot turn was
-- interrupted with its row closed, so the last time the bot spoke in that
-- call it never finished the answer. Both hang-up shapes count, with or
-- without a final user turn; deliberately no NOT EXISTS on a later user
-- turn: the cut itself usually creates one (the barge-in's transcription),
-- and filtering it out would hide the typical abandonment.
CREATE OR REPLACE VIEW v_{prefix}_hang_ups AS
SELECT
  b.session_id,
  b.idx AS bot_turn_idx,
  b.speech_ms AS bot_speech_ms,
  b.duration_ms AS bot_duration_ms,
  CASE WHEN b.duration_ms > 0
       THEN b.speech_ms::numeric / b.duration_ms
  END AS spoken_fraction,
  s.ended_at AS session_ended_at,
  (extract(epoch FROM (s.ended_at - b.ended_at)) * 1000) AS hangup_delay_ms
FROM {prefix}_turns b
JOIN {prefix}_sessions s ON s.id = b.session_id
WHERE s.ended_at IS NOT NULL
  AND b.ended_at IS NOT NULL
  AND b.interrupted
  AND b.idx = (SELECT max(t.idx) FROM {prefix}_turns t
               WHERE t.session_id = b.session_id AND t.role = 'bot');
"""

#: The DDL runs once per writer on connect; views use OR REPLACE so a version
#: bump upgrades an existing database in place.
