-- D1 schema for the Bale sleep wake-up worker.
-- worker.js also creates these tables on first run (ensureSchema),
-- so applying this file is optional but makes the shape explicit.
CREATE TABLE IF NOT EXISTS queue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  update_id INTEGER UNIQUE,
  message_id INTEGER,
  chat_id INTEGER,
  user_id INTEGER,
  payload TEXT,
  ts INTEGER,
  done INTEGER DEFAULT 0,
  acked_at INTEGER
);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS local_commands(
  update_id INTEGER PRIMARY KEY,
  ts INTEGER
);
