CREATE TABLE session (
  session_id         TEXT PRIMARY KEY,
  started_ts_us      INTEGER NOT NULL,
  last_ts_us         INTEGER NOT NULL,
  harness_id         TEXT,
  group_session_id   TEXT,
  group_device_id    TEXT,
  group_account_uuid TEXT,
  harness_role       TEXT,
  cache_retention    TEXT
);
CREATE INDEX session_by_group ON session(group_session_id, group_device_id, group_account_uuid);

ALTER TABLE step ADD COLUMN exchange_id TEXT NOT NULL;
CREATE INDEX step_by_exchange ON step(exchange_id);

CREATE TABLE capture_issue (
  issue_id        TEXT PRIMARY KEY,
  exchange_id     TEXT NOT NULL,
  ts_us           INTEGER NOT NULL,
  stage           TEXT NOT NULL,
  kind            TEXT NOT NULL,
  detail          TEXT NOT NULL,
  candidates_json TEXT
);
CREATE INDEX capture_issue_by_exchange ON capture_issue(exchange_id, ts_us);

CREATE TABLE parsed_change (
  change_seq         INTEGER PRIMARY KEY CHECK (change_seq > 0),
  source_key         TEXT NOT NULL UNIQUE,
  exchange_id        TEXT NOT NULL,
  parser_version     INTEGER NOT NULL,
  derivation_version INTEGER NOT NULL,
  inputs_json        TEXT NOT NULL
);
CREATE INDEX parsed_change_by_exchange ON parsed_change(exchange_id, change_seq);

CREATE TABLE checkpoint (
  id              INTEGER PRIMARY KEY CHECK (id = 1),
  format          INTEGER NOT NULL,
  last_change_seq INTEGER NOT NULL CHECK (last_change_seq >= 0),
  ts_us           INTEGER NOT NULL,
  state           BLOB NOT NULL
);
