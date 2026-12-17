"""SQL schema created by PostgresLedgerWriter on first connect.

Three tables (sessions, turns, events) and three views for the numbers a
voice engineer actually opens a database for: latency, barge-ins, tool
health. Plain Postgres — runs as-is on Neon or any other managed Postgres.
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
  coalesce(sum(t.duration_ms) FILTER (WHERE t.role = 'user'), 0) AS user_speech_ms,
  coalesce(sum(t.duration_ms) FILTER (WHERE t.role = 'bot'), 0) AS bot_speech_ms,
  CASE WHEN sum(t.duration_ms) FILTER (WHERE t.role = 'user') > 0
       THEN sum(t.duration_ms) FILTER (WHERE t.role = 'bot')::numeric
            / sum(t.duration_ms) FILTER (WHERE t.role = 'user')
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
"""

#: The DDL runs once per writer on connect; views use OR REPLACE so a version
#: bump upgrades an existing database in place.
