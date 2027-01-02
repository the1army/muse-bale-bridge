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
  held_notified INTEGER DEFAULT 0,
  bubble_claim TEXT,
  bubble_claim_until INTEGER
);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
-- Gap recovery state is one CAS-updated meta row: k='gap_state',
-- v=JSON {last_seen,pending{start,end,attempts,next_try,accounted},
-- cursor,lease_owner,lease_until,lease_gen,last_result}.
-- Signed daemon-request replay guard (nonce single-use).
CREATE TABLE IF NOT EXISTS nonces(nonce TEXT PRIMARY KEY, ts INTEGER);
CREATE TABLE IF NOT EXISTS local_commands(
  update_id INTEGER PRIMARY KEY,
  ts INTEGER,
  state TEXT,
  payload TEXT,
  hash TEXT,
  attempts INTEGER DEFAULT 0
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
-- Owner code registry (first claim wins; hash only, no text).
CREATE TABLE IF NOT EXISTS owner_codes(
  code TEXT PRIMARY KEY,
  content_hash TEXT,
  first_update_id INTEGER,
  state TEXT,
  ts INTEGER,
  receipt_message_id INTEGER,
  receipt_at INTEGER
);
-- Tracked visible receipt per update (bubble/answer/ack/fallback).
CREATE TABLE IF NOT EXISTS visible_receipts(
  update_id INTEGER PRIMARY KEY,
  chat_id INTEGER,
  kind TEXT,
  state TEXT,
  receipt_message_id INTEGER,
  receipt_at INTEGER,
  ts INTEGER
);
