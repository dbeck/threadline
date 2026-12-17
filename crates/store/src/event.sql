CREATE TABLE event (
  event_id    TEXT PRIMARY KEY,
  exchange_id TEXT NOT NULL,
  type        TEXT NOT NULL,
  ts_us       INTEGER NOT NULL,
  payload     TEXT NOT NULL,
  blobs       TEXT NOT NULL
);
CREATE INDEX event_by_exchange ON event(exchange_id, ts_us);
CREATE INDEX event_by_type ON event(type, ts_us);
