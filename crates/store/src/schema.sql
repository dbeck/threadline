CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE blob (
  hash  TEXT PRIMARY KEY,
  kind  TEXT NOT NULL,
  bytes INTEGER NOT NULL,
  codec TEXT NOT NULL DEFAULT 'none',
  path  TEXT NOT NULL
);

CREATE TABLE turn (
  turn_id       TEXT PRIMARY KEY,
  session_id    TEXT NOT NULL,
  seq           INTEGER NOT NULL,
  kind          TEXT NOT NULL,
  status        TEXT NOT NULL,
  end_reason    TEXT,
  started_ts_us INTEGER NOT NULL,
  ended_ts_us   INTEGER
);
CREATE INDEX turn_by_session ON turn(session_id, seq);

CREATE TABLE step (
  step_id                TEXT PRIMARY KEY,
  turn_id                TEXT,
  session_id             TEXT NOT NULL,
  seq                    INTEGER,
  kind                   TEXT NOT NULL,
  direction              TEXT NOT NULL,
  parent_id              TEXT,
  content_hash           TEXT,
  bytes                  INTEGER,
  ts_us                  INTEGER,
  position               INTEGER,
  provider_id            TEXT,
  provider_index         INTEGER,
  call_id                TEXT,
  finish_reason          TEXT,
  response_id            TEXT,
  response_created       INTEGER,
  served_model           TEXT,
  prompt_tokens          INTEGER,
  completion_tokens      INTEGER,
  total_tokens           INTEGER,
  reasoning_tokens       INTEGER,
  cached_tokens          INTEGER,
  cache_write_tokens     INTEGER,
  cache_write_5m_tokens  INTEGER,
  cache_write_1h_tokens  INTEGER,
  provider_type          TEXT,
  user_agent             TEXT,
  sdk_fingerprint        TEXT,
  retry_count            INTEGER,
  requested_model        TEXT,
  provider_request_id    TEXT,
  lb_request_id          TEXT,
  provider_receive_time  TEXT,
  provenance             TEXT NOT NULL
);
CREATE INDEX step_by_turn ON step(turn_id, seq);

CREATE TABLE section (
  section_id   TEXT PRIMARY KEY,
  step_id      TEXT NOT NULL,
  parent_id    TEXT,
  position     INTEGER NOT NULL,
  kind         TEXT NOT NULL,
  content_hash TEXT,
  bytes        INTEGER
);
CREATE INDEX section_by_step ON section(step_id, position);

CREATE TABLE context_entry (
  context_entry_id TEXT PRIMARY KEY,
  step_id          TEXT NOT NULL,
  position         INTEGER NOT NULL,
  kind             TEXT NOT NULL,
  target_id        TEXT NOT NULL,
  content_hash     TEXT NOT NULL,
  provenance       TEXT NOT NULL
);
CREATE INDEX context_by_step ON context_entry(step_id, position);
