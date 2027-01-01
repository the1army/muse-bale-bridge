-- D1 schema for the Bale sleep wake-up / relay worker.
-- worker.js also creates these tables on first run (ensureSchema),
-- so applying this file is optional but makes the shape explicit.
-- queue.payload holds the update JSON only until the daemon acks
-- durable local queueing; the ack sets payload=NULL and only the
-- dedupe row (update_id) remains. Dedupe rows (done queue rows and
-- local_commands update_ids) are retained at least 30 days.
CREATE TABLE IF NOT EXISTS queue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  update_id INTEGER UNIQUE,
  message_id INTEGER,
  chat_id INTEGER,
  user_id INTEGER,
  payload TEXT,
  ts INTEGER,
  done INTEGER DEFAULT 0,
  acked_at INTEGER,
  status_message_id INTEGER,
  attempts INTEGER DEFAULT 0,
  lease_until INTEGER,
  held INTEGER DEFAULT 0,
  held_notified INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
-- Signed daemon-request replay guard (nonce single-use).
CREATE TABLE IF NOT EXISTS nonces(nonce TEXT PRIMARY KEY, ts INTEGER);
CREATE TABLE IF NOT EXISTS local_commands(
  update_id INTEGER PRIMARY KEY,
  ts INTEGER
);
-- Relay outbound idempotency: minimal result (ids only, no text).
CREATE TABLE IF NOT EXISTS idempotency(
  key TEXT PRIMARY KEY,
  method TEXT,
  state TEXT,
  result TEXT,
  ts INTEGER
);
-- Status bubbles awaiting a confirmed delete (cron retries).
CREATE TABLE IF NOT EXISTS status_cleanup(
  chat_id INTEGER,
  message_id INTEGER,
  attempts INTEGER DEFAULT 0,
  next_try INTEGER DEFAULT 0,
  ts INTEGER,
  PRIMARY KEY(chat_id, message_id)
);
