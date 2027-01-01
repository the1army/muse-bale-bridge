// Muse Bale Bridge — sleep wake-up + optional full-relay worker
// (Cloudflare Worker + D1 + Durable Object).
//
// Direct mode (default): awake, the local daemon long-polls Bale
// getUpdates and heartbeats POST /heartbeat every ~10s; the Bale
// webhook is OFF. Asleep, heartbeat stops -> cron arms the webhook
// (setWebhook to <WORKER_URL>/webhook/<WEBHOOK_SECRET>; Bale has no
// webhook secret header, so the secret is the last URL path segment
// and is never logged or returned). Updates queue in D1 and a wake
// email (NO message text, fixed template only) goes via Yahoo SMTP
// to Muse Mail. The daemon's first heartbeat deletes the webhook
// (reclaiming polling) and drains GET /queue.
//
// Relay mode (daemon heartbeats {relay:true}): the webhook stays
// armed permanently and the daemon never talks to tapi.bale.ai.
// Updates queue in D1 (dedupe by update_id) and are pushed to the
// daemon over a WebSocket held by the RelayHub Durable Object
// (hibernation API); the daemon acks only after durable local
// queueing, and the ack deletes the payload text from D1 (only the
// dedupe row remains). Outbound calls go through the authenticated,
// method-allowlisted POST /relay/api (idempotency keys dedupe
// retries), files stream through POST /relay/upload and
// GET /relay/file without being stored. Local commands are answered
// by the daemon while it is awake and by this worker while it
// sleeps, exactly as in direct mode. A heartbeat without relay:true
// switches back to direct mode and deletes the webhook (rollback).
//
// Secrets (Cloudflare Secrets, never in code/chat/logs):
//   BOT_TOKEN, MAIL_APP_PASSWORD (Yahoo app password for FROM_EMAIL),
//   WEBHOOK_SECRET (inbound, >=32 chars, last webhook URL segment),
//   QUEUE_SECRET (daemon -> worker sleep/queue endpoints),
//   RELAY_SECRET (optional, daemon -> worker /relay/* endpoints;
//   falls back to QUEUE_SECRET). Daemon requests are HMAC-signed
//   with a timestamp + single-use nonce; see verifyDaemonAuth.
// Plain vars: ALLOWED_USER_ID, WAKE_EMAIL, FROM_EMAIL, WORKER_URL
// Bindings: DB (D1), RELAY_HUB (Durable Object). Cron: every minute
// (see wrangler.toml.example); cron never delivers updates, it only
// arms/repairs the webhook, retries wake email and cleans up.
// cloudflare:sockets is imported lazily in smtpSend so the module can
// be unit-tested offline under plain Node with a mocked SMTP.

import { watchdogTick, watchdogHealth, bumpCounter, ensureWatchdogSchema } from "./watchdog.js";

export const LEASE_TTL = 35; // heartbeat lease seconds (10s beats)
export const WAKE_BACKOFF = [60, 120, 240, 480, 900];
export const WAKE_MAX_PER_HOUR = 6;
export const CLAIMED_TTL = 6 * 3600;
export const MAX_FILE_BYTES = 20 * 1024 * 1024; // relay media cap
export const IDEMPOTENCY_TTL = 86400;
export const IDEMPOTENCY_PENDING_STALE = 120;
export const MAX_WEBHOOK_BYTES = 256 * 1024; // update JSON cap
export const MAX_JSON_BODY_BYTES = 64 * 1024; // daemon JSON cap
export const MIN_SECRET_LEN = 32; // webhook/queue/relay secrets
export const HMAC_WINDOW_SECS = 300; // signed-request clock window
export const PUSH_LEASE_SECS = 60; // row lease after a WS push
export const MAX_PUSH_ATTEMPTS = 50; // then held + owner notified
export const PENDING_PAYLOAD_TTL = 7 * 86400; // payload retention cap
export const DEDUPE_RETENTION_SECS = 30 * 86400; // update_id uniqueness
export const WS_BACKPRESSURE_BYTES = 1024 * 1024;
export const INBOX_BACKOFF = [5, 15, 30, 60, 120, 300];
export const INBOX_MAX_ATTEMPTS = 50;
export const INBOX_MAX_ACTIVE = 1000;

const BUTTON_CMDS = {
  "🏓 پینگ": "/ping",
  "📊 وضعیت": "/status",
  "🪙 مصرف توکن ها": "/tokens",
  "🛑 لغو": "/cancel",
};
const LOCAL_COMMANDS = new Set(
  ["/start", "/help", "/ping", "/status", "/tokens", "/cancel", "/voice"]);
// Live status bubble, sent the moment a message queues in sleep (the
// local daemon adopts it on drain and edits it during long work).
export const STATUS_TEXT = "⏳ پیامت رسید، دارم جواب می‌دم…";
export const STATUS_CANCEL = { inline_keyboard: [[
  { text: "🛑 لغو", callback_data: "__cancel__" }]] };

// ---------------------------------------------------------------- schema
let schemaPromise = null;
export function ensureSchema(env) {
  if (!schemaPromise) {
    schemaPromise = (async () => {
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS queue(
           id INTEGER PRIMARY KEY AUTOINCREMENT,
           update_id INTEGER UNIQUE,
           message_id INTEGER,
           chat_id INTEGER,
           user_id INTEGER,
           payload TEXT,
           ts INTEGER,
           done INTEGER DEFAULT 0,
           acked_at INTEGER,
           status_message_id INTEGER)`).run();
      // Older deployments: add the column in place (duplicate-column
      // on fresh schemas is expected and ignored).
      await env.DB.prepare(
        `ALTER TABLE queue ADD COLUMN status_message_id INTEGER`
      ).run().catch(() => {});
      for (const col of ["attempts INTEGER DEFAULT 0",
                         "lease_until INTEGER",
                         "held INTEGER DEFAULT 0",
                         "held_notified INTEGER DEFAULT 0"]) {
        await env.DB.prepare(`ALTER TABLE queue ADD COLUMN ${col}`)
          .run().catch(() => {});
      }
      // Signed-request replay guard: one row per accepted nonce,
      // cleaned up after the HMAC window (see cleanupOldQueue).
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS nonces(
           nonce TEXT PRIMARY KEY, ts INTEGER)`).run();
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)`).run();
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS local_commands(
           update_id INTEGER PRIMARY KEY, ts INTEGER)`).run();
      for (const col of ["state TEXT", "payload TEXT", "hash TEXT",
                         "attempts INTEGER DEFAULT 0"]) {
        await env.DB.prepare(
          `ALTER TABLE local_commands ADD COLUMN ${col}`)
          .run().catch(() => {});
      }
      // Relay outbound idempotency: one row per logical send, with a
      // minimal result (ids only, never message text) so a retry
      // after a lost response returns the first result instead of
      // sending twice.
      // Status bubbles whose delete Bale has not confirmed yet
      // (sleep-cancel path): retried by cron until gone, so a
      // transient delete failure never leaves a bubble hanging.
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS status_cleanup(
           chat_id INTEGER, message_id INTEGER,
           attempts INTEGER DEFAULT 0, next_try INTEGER DEFAULT 0,
           ts INTEGER, PRIMARY KEY(chat_id, message_id))`).run();
      await ensureWatchdogSchema(env);
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS idempotency(
           key TEXT PRIMARY KEY, method TEXT, state TEXT,
           result TEXT, ts INTEGER)`).run();
    })().catch((e) => { schemaPromise = null; throw e; });
  }
  return schemaPromise;
}
// Test hook: forget memoized schema between fake-DB runs.
export function _resetSchemaForTests() { schemaPromise = null; }

// ---------------------------------------------------------------- helpers
export async function timingSafeEqualStr(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || !a || !b) return false;
  const enc = new TextEncoder();
  const [ha, hb] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(a)),
    crypto.subtle.digest("SHA-256", enc.encode(b)),
  ]);
  const va = new Uint8Array(ha), vb = new Uint8Array(hb);
  let diff = 0;
  for (let i = 0; i < va.length; i++) diff |= va[i] ^ vb[i];
  return diff === 0;
}

// ------------------------------------------------- signed daemon auth
// Every daemon -> worker request carries, besides the bearer secret,
// an HMAC-SHA256 signature over
//   v1\nMETHOD\npath?query\ntimestamp\nnonce\nsha256(body)
// with a 300s clock window and a single-use nonce (D1), so a captured
// request cannot be replayed and the body cannot be swapped. Relay
// endpoints use RELAY_SECRET when set (separate from QUEUE_SECRET,
// rotated independently); otherwise they fall back to QUEUE_SECRET.
// Secrets shorter than MIN_SECRET_LEN fail closed.
const _enc = new TextEncoder();
export async function sha256Hex(data) {
  const buf = typeof data === "string" ? _enc.encode(data) : data;
  const digest = await crypto.subtle.digest("SHA-256", buf);
  return [...new Uint8Array(digest)]
    .map((b) => b.toString(16).padStart(2, "0")).join("");
}
export async function hmacHex(secret, text) {
  const key = await crypto.subtle.importKey(
    "raw", _enc.encode(secret), { name: "HMAC", hash: "SHA-256" },
    false, ["sign"]);
  const sig = await crypto.subtle.sign("HMAC", key, _enc.encode(text));
  return [...new Uint8Array(sig)]
    .map((b) => b.toString(16).padStart(2, "0")).join("");
}
export function daemonSecret(env, relay) {
  if (relay && typeof env.RELAY_SECRET === "string"
      && env.RELAY_SECRET.length >= MIN_SECRET_LEN) {
    return env.RELAY_SECRET;
  }
  return typeof env.QUEUE_SECRET === "string"
    && env.QUEUE_SECRET.length >= MIN_SECRET_LEN
    ? env.QUEUE_SECRET : "";
}
// Per-isolate failure bucket: slows secret guessing / replay floods
// on this isolate. (Edge-wide limiting is Cloudflare's job; this is
// the in-worker floor, not a distributed guarantee.)
const _failBucket = { windowStart: 0, count: 0 };
export function authFailureLimited(now) {
  if (now - _failBucket.windowStart >= 60) {
    _failBucket.windowStart = now; _failBucket.count = 0;
  }
  return _failBucket.count >= 60;
}
function noteAuthFailure(now) {
  if (now - _failBucket.windowStart >= 60) {
    _failBucket.windowStart = now; _failBucket.count = 0;
  }
  _failBucket.count += 1;
}
export function _resetAuthBucketForTests() {
  _failBucket.windowStart = 0; _failBucket.count = 0;
}
// bodyHashHex: sha256 of the exact body bytes (for upload, the
// client-declared file hash, verified while streaming).
// Returns true, or an HTTP status number to reject with.
export async function verifyDaemonAuth(req, env, url, bodyHashHex,
                                       relay = false) {
  const now = nowSec();
  if (authFailureLimited(now)) return 429;
  const secret = daemonSecret(env, relay);
  const fail = (status) => { noteAuthFailure(now); return status; };
  if (!secret) return fail(403);
  if (!(await timingSafeEqualStr(
        req.headers.get("Authorization"), "Bearer " + secret))) {
    return fail(403);
  }
  const ts = Number(req.headers.get("X-Bridge-Timestamp"));
  const nonce = req.headers.get("X-Bridge-Nonce") || "";
  const sig = req.headers.get("X-Bridge-Signature") || "";
  if (!Number.isInteger(ts) || Math.abs(now - ts) > HMAC_WINDOW_SECS
      || !/^[A-Za-z0-9._-]{16,64}$/.test(nonce)
      || !/^[0-9a-f]{64}$/.test(sig)
      || !/^[0-9a-f]{64}$/.test(bodyHashHex || "")) {
    return fail(403);
  }
  const canonical = ["v1", req.method, url.pathname + url.search,
                     String(ts), nonce, bodyHashHex].join("\n");
  const expected = await hmacHex(secret, canonical);
  if (!(await timingSafeEqualStr(sig, expected))) return fail(403);
  const ins = await env.DB.prepare(
    "INSERT OR IGNORE INTO nonces(nonce,ts) VALUES(?,?)"
  ).bind(nonce, now).run().catch(() => null);
  if (!ins || !(ins.meta && ins.meta.changes)) return fail(409);
  return true;
}
const _K256 = new Uint32Array([
  0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,
  0x923f82a4,0xab1c5ed5,0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,
  0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,0xe49b69c1,0xefbe4786,
  0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
  0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,
  0x06ca6351,0x14292967,0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,
  0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,0xa2bfe8a1,0xa81a664b,
  0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
  0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,
  0x5b9cca4f,0x682e6ff3,0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,
  0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2]);
export class Sha256Stream {
  constructor() {
    this.h = new Uint32Array([0x6a09e667,0xbb67ae85,0x3c6ef372,
      0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19]);
    this.buf = new Uint8Array(0);
    this.len = 0;
  }
  _block(block, off) {
    const w = new Uint32Array(64);
    for (let i = 0; i < 16; i++) {
      w[i] = (block[off + i * 4] << 24) | (block[off + i * 4 + 1] << 16)
        | (block[off + i * 4 + 2] << 8) | block[off + i * 4 + 3];
    }
    const rotr = (x, n) => (x >>> n) | (x << (32 - n));
    for (let i = 16; i < 64; i++) {
      const s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >>> 3);
      const s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
    }
    let [a, b, c, d, e, f, g, h] = this.h;
    for (let i = 0; i < 64; i++) {
      const S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
      const ch = (e & f) ^ (~e & g);
      const t1 = (h + S1 + ch + _K256[i] + w[i]) | 0;
      const S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (S0 + maj) | 0;
      h = g; g = f; f = e; e = (d + t1) | 0;
      d = c; c = b; b = a; a = (t1 + t2) | 0;
    }
    this.h[0] = (this.h[0] + a) | 0; this.h[1] = (this.h[1] + b) | 0;
    this.h[2] = (this.h[2] + c) | 0; this.h[3] = (this.h[3] + d) | 0;
    this.h[4] = (this.h[4] + e) | 0; this.h[5] = (this.h[5] + f) | 0;
    this.h[6] = (this.h[6] + g) | 0; this.h[7] = (this.h[7] + h) | 0;
  }
  update(chunk) {
    this.len += chunk.byteLength;
    let data = chunk;
    if (this.buf.byteLength) {
      data = new Uint8Array(this.buf.byteLength + chunk.byteLength);
      data.set(this.buf); data.set(chunk, this.buf.byteLength);
    }
    let off = 0;
    while (data.byteLength - off >= 64) { this._block(data, off); off += 64; }
    this.buf = data.slice(off);
  }
  digestHex() {
    const bitLenHi = Math.floor(this.len / 0x20000000);
    const bitLenLo = (this.len << 3) >>> 0;
    const padLen = ((this.buf.byteLength + 9 + 63) >> 6 << 6)
      - this.buf.byteLength;
    const tail = new Uint8Array(this.buf.byteLength + padLen);
    tail.set(this.buf);
    tail[this.buf.byteLength] = 0x80;
    const dv = new DataView(tail.buffer);
    dv.setUint32(tail.byteLength - 8, bitLenHi);
    dv.setUint32(tail.byteLength - 4, bitLenLo);
    for (let off = 0; off < tail.byteLength; off += 64) {
      this._block(tail, off);
    }
    return [...this.h].map((x) => (x >>> 0).toString(16)
      .padStart(8, "0")).join("");
  }
}
// Read a request body with a hard cap, streaming (never buffering
// past the cap). Returns Uint8Array, or null when over the cap.
export async function readBodyCapped(req, cap) {
  const declared = Number(req.headers.get("content-length"));
  if (Number.isInteger(declared) && declared > cap) return null;
  if (!req.body) return new Uint8Array(0);
  const reader = req.body.getReader();
  const chunks = [];
  let total = 0;
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > cap) {
      try { await reader.cancel(); } catch (e) { /* gone */ }
      return null;
    }
    chunks.push(value);
  }
  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) { out.set(c, off); off += c.byteLength; }
  return out;
}

function safeErr(e, stage = "error") {
  const code = (String((e && e.message) || e || "").match(/\b(\d{3})\b/) || [])[1];
  return code ? `${stage}:${code}` : stage;
}

export async function bale(env, method, params) {
  try {
    const r = await fetch(`https://tapi.bale.ai/bot${env.BOT_TOKEN}/${method}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(params || {}),
      signal: AbortSignal.timeout(10000),
    });
    const out = await r.json().catch(() => ({ ok: false }));
    if (!r.ok && out.ok !== false) {
      const bad = { ok: false, description: `http ${r.status}` };
      await noteBaleError(env, bad.description);
      return bad;
    }
    if (out && out.ok === false) {
      await noteBaleError(env, safeErr(out.description, "bale"));
    }
    return out;
  } catch (e) {
    const bad = { ok: false, description: safeErr(e, "bale") };
    await noteBaleError(env, bad.description);
    return bad;
  }
}

// Delete a status bubble. The (chat_id, message_id) row is
// persisted in status_cleanup BEFORE the first delete attempt, so
// a Worker stop or a failed delete can never lose the bubble id;
// cron retries until Bale confirms (idempotent: "message not
// found" is success). D1 failures are logged, never swallowed.
export async function deleteStatusBubble(env, chatId, messageId, now) {
  if (!Number.isInteger(chatId) || !Number.isInteger(messageId)) {
    return false;
  }
  try {
    await env.DB.prepare(
      "INSERT OR IGNORE INTO status_cleanup"
      + "(chat_id,message_id,attempts,next_try,ts) VALUES(?,?,0,?,?)"
    ).bind(chatId, messageId, now + 60, now).run();
  } catch (e) {
    console.error("status_cleanup persist failed",
                  safeErr(e, "d1"));
    await noteBaleError(env, "status_cleanup_persist_failed");
    return false; // id not durable yet: do not attempt the delete
  }
  const out = await bale(env, "deleteMessage",
    { chat_id: chatId, message_id: messageId }).catch(() => null);
  const desc = String((out && out.description) || "").toLowerCase();
  if ((out && out.ok) || desc.includes("message not found")
      || desc.includes("message to delete not found")) {
    try {
      await env.DB.prepare(
        "DELETE FROM status_cleanup WHERE chat_id=? AND message_id=?"
      ).bind(chatId, messageId).run();
    } catch (e) {
      // Row stays; cron retry gets "message not found" and clears.
      console.error("status_cleanup clear failed", safeErr(e, "d1"));
    }
    return true;
  }
  return false; // row already persisted above; cron retries
}

export async function processStatusCleanup(env, now) {
  let rows = null;
  try {
    rows = await env.DB.prepare(
      "SELECT chat_id,message_id,attempts FROM status_cleanup "
      + "WHERE next_try<=? LIMIT 20"
    ).bind(now).all();
  } catch (e) {
    console.error("status_cleanup scan failed", safeErr(e, "d1"));
    return 0;
  }
  let done = 0;
  for (const r of (rows && rows.results) || []) {
    if (await deleteStatusBubble(env, r.chat_id, r.message_id, now)) {
      done++;
    } else {
      const attempts = (Number(r.attempts) || 0) + 1;
      try {
        await env.DB.prepare(
          "UPDATE status_cleanup SET attempts=?, next_try=? "
          + "WHERE chat_id=? AND message_id=?"
        ).bind(attempts,
               now + Math.min(60 * (2 ** Math.min(attempts, 4)), 900),
               r.chat_id, r.message_id).run();
      } catch (e) {
        console.error("status_cleanup backoff failed",
                      safeErr(e, "d1"));
      }
    }
  }
  return done;
}

async function noteBaleError(env, code) {
  // Health surface: stage/code only, never text, ids or URLs.
  try {
    if (env.DB) await setMeta(env, "last_bale_error",
                              `${nowSec()}:${String(code).slice(0, 40)}`);
  } catch (e) { /* health bookkeeping must not break the call */ }
}
async function getMeta(env, k) {
  try {
    const r = await env.DB.prepare("SELECT v FROM meta WHERE k=?").bind(k).first();
    return r ? r.v : null;
  } catch (e) { return null; }
}
async function setMeta(env, k, v) {
  await env.DB.prepare(
    "INSERT INTO meta(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v"
  ).bind(k, String(v)).run();
}
async function deleteMeta(env, k) {
  await env.DB.prepare("DELETE FROM meta WHERE k=?").bind(k).run();
}
async function pendingCount(env) {
  const r = await env.DB.prepare(
    "SELECT COUNT(*) AS c FROM queue WHERE done=0").first();
  return r ? Number(r.c) || 0 : 0;
}
async function lastHandledUpdateId(env) {
  // Highest update_id the webhook already handled (queued or local
  // command). The daemon advances its getUpdates offset past this on
  // startup, so Bale redelivering webhook updates to polling after
  // wake-up cannot answer e.g. /ping a second time.
  const r = await env.DB.prepare(
    "SELECT MAX(u) AS m FROM (SELECT update_id AS u FROM queue "
    + "UNION ALL SELECT update_id AS u FROM local_commands)").first();
  return r && r.m !== null ? Number(r.m) : null;
}
function nowSec() { return Math.floor(Date.now() / 1000); }
export function ageFa(seconds) {
  const s = Math.max(0, Math.floor(seconds) || 0);
  if (s < 90) return "همین الان ثبت شده";
  if (s < 3600) return `${Math.max(1, Math.floor(s / 60))} دقیقه پیش ثبت شده`;
  if (s < 86400) return `${Math.max(1, Math.floor(s / 3600))} ساعت پیش ثبت شده`;
  return `${Math.max(1, Math.floor(s / 86400))} روز پیش ثبت شده`;
}
async function heartbeatAge(env, now) {
  const v = await getMeta(env, "last_poll");
  return v === null ? null : now - Number(v);
}
export async function relayMode(env) {
  return (await getMeta(env, "relay_mode")) === "1";
}
// Staging-only controlled delivery failure for the Raha-approved
// backlog test: capability env (staging deploy only) AND watchdog
// gate AND a D1 meta switch must all be on. Default off everywhere;
// live deploy binds the capability to "0".
export async function controlledWebhookFail500(env) {
  if (env.STAGING_WEBHOOK_FAIL_500 !== "1"
      || env.WEBHOOK_WATCHDOG_ENABLED !== "1") return false;
  return (await getMeta(env, "staging_webhook_fail_500")) === "1";
}
// Staging-only controlled PRIMARY insert failure (triple-gated like
// the 500 flag): proves the fallback inbox receipt path live.
export async function controlledPrimaryInsertFail(env) {
  if (env.STAGING_WEBHOOK_FAIL_500 !== "1"
      || env.WEBHOOK_WATCHDOG_ENABLED !== "1") return false;
  return (await getMeta(env, "staging_primary_insert_fail")) === "1";
}
async function daemonAwake(env, now) {
  const age = await heartbeatAge(env, now);
  return age !== null && age < LEASE_TTL;
}
// Ack = durable local queueing confirmed by the daemon. The payload
// text is deleted immediately; only the dedupe row (update_id) stays.
export async function ackRows(env, ids, now) {
  let acked = 0;
  for (const id of ids) {
    if (!Number.isInteger(id)) continue;
    const res = await env.DB.prepare(
      "UPDATE queue SET done=1, acked_at=?, payload=NULL, lease_until=NULL "
      + "WHERE id=? AND done=0"
    ).bind(now, id).run();
    acked += (res.meta && res.meta.changes) || 0;
  }
  if (acked) await setMeta(env, "last_ack_at", now).catch(() => {});
  if ((await pendingCount(env)) === 0) {
    await deleteMeta(env, "wake_backoff_state").catch(() => {});
  }
  return acked;
}
// Pending rows in update_id order (Bale's own sequence), so a burst
// is handled in the order it was sent even if webhook inserts raced.
// Held rows (push attempts exhausted / payload expired) are excluded
// from WebSocket pushes but visible to the explicit /queue drain.
// Leased rows (pushed < PUSH_LEASE_SECS ago, ack outstanding) are
// skipped by notify pushes; connect/pull pushes force past leases.
export async function pendingRows(env, opts = {}) {
  const afterUpdateId = Math.max(0, opts.afterUpdateId | 0);
  const limit = Math.max(1, Math.min(200, (opts.limit | 0) || 50));
  const includeHeld = opts.includeHeld ? 1 : 0;
  const leaseBefore = opts.force ? Number.MAX_SAFE_INTEGER
    : (opts.now || nowSec());
  const res = await env.DB.prepare(
    "SELECT id,update_id,payload,ts,status_message_id,attempts,held "
    + "FROM queue WHERE done=0 AND update_id>? "
    + "AND (held=0 OR held IS NULL OR ?=1) "
    + "AND (lease_until IS NULL OR lease_until<=?) "
    + "ORDER BY update_id, id LIMIT ?"
  ).bind(afterUpdateId, includeHeld, leaseBefore, limit).all();
  return (res.results || []).map((r) => {
    let update = null;
    try { update = JSON.parse(r.payload); } catch (e) { /* malformed */ }
    return { id: r.id, update_id: r.update_id, ts: r.ts, update,
             status_message_id: r.status_message_id ?? null,
             attempts: r.attempts || 0, held: !!r.held };
  });
}
export async function heldCount(env) {
  const r = await env.DB.prepare(
    "SELECT COUNT(*) AS c FROM queue WHERE done=0 AND held=1").first()
    .catch(() => null);
  return r ? Number(r.c) || 0 : 0;
}
// Tell the owner (once per batch) that rows were held; counts only,
// never message text. Best-effort: a failed send leaves the flag
// unset so the next cron retries the notice.
export async function notifyHeld(env, count, reason) {
  if (!count) return false;
  const owner = Number(env.ALLOWED_USER_ID);
  if (!Number.isInteger(owner) || owner <= 0) return false;
  const text = reason === "expired"
    ? `⚠️ ${count} پیام بیش از ۷ روز در صف ابری ماند و متن آن از `
      + "Cloudflare حذف شد (پل این مدت بیدار نشد). اگر لازمش داری دوباره بفرست."
    : `⚠️ ${count} پیام بعد از تلاش‌های زیاد به پل نرسید و در صف ابری `
      + "نگه داشته شد (held). پیام گم نشده و با وصل‌شدن دوباره‌ی "
      + "پل خودکار دوباره هل داده می‌شود.";
  const sent = await bale(env, "sendMessage",
                          { chat_id: owner, text }).catch(() => null);
  return !!(sent && sent.ok);
}
function relayStub(env) {
  if (!env.RELAY_HUB) return null;
  try {
    return env.RELAY_HUB.get(env.RELAY_HUB.idFromName("main"));
  } catch (e) { return null; }
}
async function notifyRelay(env) {
  const stub = relayStub(env);
  if (!stub) return 0;
  try {
    const r = await stub.fetch("https://relay/notify", { method: "POST" });
    const out = await r.json().catch(() => ({}));
    return Number(out.pushed) || 0;
  } catch (e) { return 0; }
}

// ------------------------------------------------------------- wake email
export function wakeEmailContent(pending, claimed) {
  // Event data only: no message text, no chat/user ids, no directives.
  const reason = pending > 0 && claimed > 0 ? "pending+claimed"
    : claimed > 0 ? "claimed" : "pending";
  const subject = "رویداد پل بله";
  const lines = [
    "event: bale_bridge_wake",
    `reason: ${reason}`,
    `pending: ${pending}`,
    `unanswered_claimed: ${claimed}`,
  ];
  return { subject, body: lines.join("\n"), reason };
}

async function smtpSend(env, subject, bodyText) {
  const { connect } = await import("cloudflare:sockets");
  // Sender is the owner's registration mailbox (Yahoo by default):
  // smtp.mail.yahoo.com:465 implicit TLS + Yahoo app password.
  // SMTP_HOST/SMTP_PORT vars can point elsewhere; the credential is
  // only ever the MAIL_APP_PASSWORD Cloudflare Secret.
  const socket = connect(
    { hostname: env.SMTP_HOST || "smtp.mail.yahoo.com",
      port: Number(env.SMTP_PORT) || 465 },
    { secureTransport: "on", allowHalfOpen: false });
  const writer = socket.writable.getWriter();
  const reader = socket.readable.getReader();
  const enc = new TextEncoder(), dec = new TextDecoder();
  let buf = "";
  async function readReply() {
    for (;;) {
      const lines = buf.split("\r\n").filter(Boolean);
      if (lines.length && /^\d{3} /.test(lines[lines.length - 1])) break;
      const { value, done } = await reader.read();
      if (done) break;
      buf += dec.decode(value, { stream: true });
    }
    const out = buf; buf = "";
    return out;
  }
  async function cmd(line, expect) {
    await writer.write(enc.encode(line + "\r\n"));
    const r = await readReply();
    if (expect && !r.startsWith(expect)) {
      throw new Error("smtp " + ((r.match(/^\d{3}/) || ["err"])[0]));
    }
    return r;
  }
  try {
    const greet = await readReply();
    if (!greet.startsWith("220")) {
      throw new Error("smtp " + ((greet.match(/^\d{3}/) || ["greet"])[0]));
    }
    await cmd("EHLO muse-bale-bridge", "250");
    await cmd("AUTH LOGIN", "334");
    await cmd(btoa(env.FROM_EMAIL), "334");
    await cmd(btoa(env.MAIL_APP_PASSWORD), "235");
    await cmd(`MAIL FROM:<${env.FROM_EMAIL}>`, "250");
    await cmd(`RCPT TO:<${env.WAKE_EMAIL}>`, "250");
    await cmd("DATA", "354");
    const subjectB64 = btoa(String.fromCharCode(
      ...new TextEncoder().encode(subject)));
    const msg =
      `From: Muse Bale Bridge <${env.FROM_EMAIL}>\r\n` +
      `To: <${env.WAKE_EMAIL}>\r\n` +
      `Subject: =?UTF-8?B?${subjectB64}?=\r\n` +
      "MIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n" +
      bodyText.replace(/\n/g, "\r\n") + "\r\n.\r\n";
    await writer.write(enc.encode(msg));
    const r = await readReply();
    if (!r.startsWith("250")) {
      throw new Error("smtp " + ((r.match(/^\d{3}/) || ["data"])[0]));
    }
    await cmd("QUIT", "221").catch(() => {});
    return "sent";
  } finally {
    try { await socket.close(); } catch (e) { /* already closed */ }
  }
}

let wakeInFlight = false;

async function readWakeState(env) {
  const raw = await getMeta(env, "wake_backoff_state");
  if (!raw) return null;
  try {
    const s = JSON.parse(raw);
    return {
      attempts: Number(s.attempts) || 0,
      next_at: Number(s.next_at) || 0,
      window: Array.isArray(s.window)
        ? s.window.map(Number).filter(Boolean) : [],
    };
  } catch (e) { return null; }
}

async function recordWakeAttempt(env, at) {
  const s = (await readWakeState(env)) || { attempts: 0, next_at: 0, window: [] };
  s.attempts += 1;
  s.window = s.window.filter((x) => x > at - 3600);
  s.window.push(at);
  const gap = WAKE_BACKOFF[Math.min(s.attempts - 1, WAKE_BACKOFF.length - 1)];
  s.next_at = at + gap;
  if (s.window.length >= WAKE_MAX_PER_HOUR) {
    s.next_at = Math.max(s.next_at, s.window[0] + 3600);
  }
  await setMeta(env, "wake_backoff_state", JSON.stringify(s));
  return s;
}

async function claimWakeSlot(env, now, force) {
  // Atomic 30s floor claim BEFORE SMTP so parallel isolates cannot
  // both send. A failed SMTP still consumes the slot + an attempt.
  const upd = await env.DB.prepare(
    "UPDATE meta SET v=? WHERE k='last_wake' AND CAST(v AS INTEGER) <= ?"
  ).bind(String(now), now - 30).run();
  if (upd.meta && upd.meta.changes) return true;
  const ins = await env.DB.prepare(
    "INSERT OR IGNORE INTO meta(k,v) VALUES('last_wake',?)"
  ).bind(String(now)).run();
  if (ins.meta && ins.meta.changes) return true;
  if (force) { await setMeta(env, "last_wake", now); return true; }
  return false;
}

export async function wakeEmail(env, opts = {}, smtp = smtpSend) {
  const force = !!opts.force;
  if (!env.MAIL_APP_PASSWORD || !env.FROM_EMAIL || !env.WAKE_EMAIL) {
    return "no-mail-config";
  }
  const now = nowSec();
  if (!force) {
    const age = await heartbeatAge(env, now);
    if (age !== null && age < LEASE_TTL) return "awake-no-email";
  }
  if (wakeInFlight) return "debounced";
  wakeInFlight = true;
  try {
    if (!force) {
      const st = await readWakeState(env);
      if (st && now < st.next_at) return `backoff-until:${st.next_at}`;
      const win = st ? st.window.filter((x) => x > now - 3600) : [];
      if (win.length >= WAKE_MAX_PER_HOUR) {
        return `backoff-until:${win[0] + 3600}`;
      }
    }
    if (!(await claimWakeSlot(env, now, force))) return "debounced";
    const pending = Number.isInteger(opts.pending)
      ? opts.pending : await pendingCount(env);
    const claimed = Number.isInteger(opts.unansweredClaimed)
      ? opts.unansweredClaimed : 0;
    const { subject, body } = wakeEmailContent(pending, claimed);
    try {
      const out = await smtp(env, subject, body);
      if (!force) await recordWakeAttempt(env, nowSec()).catch(() => {});
      return out;
    } catch (e) {
      if (!force) await recordWakeAttempt(env, now).catch(() => {});
      return "smtp-error:" + safeErr(e, "smtp");
    }
  } finally {
    wakeInFlight = false;
  }
}

// ------------------------------------------------------- webhook arm/off
export function webhookUrl(env) {
  const base = String(env.WORKER_URL || "").replace(/\/+$/, "");
  if (!base || !env.WEBHOOK_SECRET) return "";
  return `${base}/webhook/${env.WEBHOOK_SECRET}`;
}

export async function armWebhook(env) {
  const url = webhookUrl(env);
  if (!url) return "fail:no-webhook-config";
  const out = await bale(env, "setWebhook", { url });
  if (!out.ok) return "fail:" + safeErr(out.description, "setWebhook");
  await setMeta(env, "webhook_armed", "1");
  await setMeta(env, "webhook_armed_at", nowSec());
  return "armed";
}

export async function disarmWebhook(env) {
  const out = await bale(env, "deleteWebhook", {});
  if (out.ok) await setMeta(env, "webhook_armed", "0");
  return out.ok ? "deleted" : "fail:" + safeErr(out.description, "deleteWebhook");
}

// ---------------------------------------------------------- local commands
export function localCommandOf(msg) {
  if (!msg || msg.forward_from || msg.forward_from_chat
      || msg.forward_sender_name || msg.forward_origin) return "";
  const raw = String(msg.text || "").trim();
  if (BUTTON_CMDS[raw]) return BUTTON_CMDS[raw];
  if (!raw.startsWith("/")) return "";
  const cmd = raw.split(/\s+/)[0].split("@")[0].toLowerCase();
  return LOCAL_COMMANDS.has(cmd) ? cmd : "";
}

export function isPrivateOwner(msg, env) {
  const allowed = Number(env.ALLOWED_USER_ID);
  if (!Number.isInteger(allowed) || allowed <= 0) return false;
  const userId = msg && msg.from && msg.from.id;
  const chatId = msg && msg.chat && msg.chat.id;
  return userId === allowed && chatId === allowed;
}

async function handleLocalCommand(env, msg, cmd, now) {
  const chatId = msg.chat.id;
  const age = await heartbeatAge(env, now);
  const awake = age !== null && age < LEASE_TTL;
  const ageText = age === null ? "نامشخص" : `${age} ثانیه`;
  let text;
  if (cmd === "/ping") {
    text = `🏓 pong — ${awake ? "بیدارم" : "خوابم"} (سن ضربان: ${ageText})`;
  } else if (cmd === "/status") {
    text = `وضعیت پل بله\nشنونده: ${awake ? "فعال" : "خواب"}\n`
      + `pending ابری: ${await pendingCount(env)}\nسن ضربان: ${ageText}\n`
      + "مدل بیدار نشد.";
  } else if (cmd === "/tokens") {
    if (awake) {
      text = "مصرف توکن را daemon محلی جواب می‌دهد؛ یک بار دیگر بزن.";
    } else {
      // Last figure the daemon saw/recorded while awake, synced on
      // heartbeat — shown with its age, never as a live number.
      const lastText = await getMeta(env, "last_usage_text");
      const lastTs = Number(await getMeta(env, "last_usage_ts")) || 0;
      text = lastText
        ? `${lastText}\n(خوابم؛ این آخرین عدد ثبت‌شده است، ${ageFa(now - lastTs)}.)`
        : "خوابم و هنوز عدد ثبت‌شده‌ای از مصرف توکن ندارم؛ "
          + "وقتی بیدار شدم ثبتش می‌کنم. مدل بیدار نشد.";
    }
  } else if (cmd === "/cancel") {
    const bubbles = await env.DB.prepare(
      "SELECT status_message_id FROM queue WHERE done=0 AND chat_id=? "
      + "AND message_id<? AND status_message_id IS NOT NULL"
    ).bind(chatId, Number(msg.message_id) || 0).all().catch(() => null);
    for (const r of (bubbles && bubbles.results) || []) {
      await deleteStatusBubble(env, chatId, r.status_message_id, now);
    }
    const res = await env.DB.prepare(
      "UPDATE queue SET done=1, acked_at=?, payload=NULL WHERE done=0 AND chat_id=? "
      + "AND message_id<?"
    ).bind(now, chatId, Number(msg.message_id) || 0).run();
    const n = (res.meta && res.meta.changes) || 0;
    await deleteMeta(env, "wake_backoff_state").catch(() => {});
    // Sleep cancel can only reach the cloud queue: work already
    // drained into the local queue before sleep is NOT cancelled
    // here (the daemon is asleep); say so instead of implying all.
    text = `🛑 ${n} پیام در صف ابری لغو شد. `
      + "درخواست محلیِ قبل از خواب با این دستور لغو نمی‌شود.";
  } else if (cmd === "/voice") {
    text = "انتخاب صدا وقتی بیدارم انجام می‌شود؛ الان خوابم و مدل بیدار نشد.";
  } else { // /start /help
    text = "سلام! پیام بفرست؛ اگر خواب باشم با ایمیل بیدار می‌شم و همین‌جا جواب می‌دم.\n"
      + "دستورهای محلی: /ping /status /tokens /cancel";
  }
  const sent = await bale(env, "sendMessage", { chat_id: chatId, text });
  return sent && sent.ok ? text : null;
}

async function sendStatusBubble(env, chatId) {
  await bale(env, "sendChatAction",
    { chat_id: chatId, action: "typing" }).catch(() => {});
  const sent = await bale(env, "sendMessage", {
    chat_id: chatId, text: STATUS_TEXT, reply_markup: STATUS_CANCEL });
  const mid = sent && sent.ok && sent.result
    && Number.isInteger(sent.result.message_id)
    ? sent.result.message_id : null;
  return mid;
}

export async function processLocalCommandRetries(env, now) {
  let rows = [];
  try {
    const r = await env.DB.prepare(
      "SELECT update_id,payload,attempts FROM local_commands WHERE state='answer_failed' AND payload IS NOT NULL LIMIT 20").all();
    rows = r.results || [];
  } catch (e) { return 0; }
  let done = 0;
  for (const row of rows) {
    let upd = null;
    try { upd = JSON.parse(row.payload); } catch (e) { continue; }
    const cmd = upd.message ? localCommandOf(upd.message) : null;
    if (!cmd) continue;
    const answered = await handleLocalCommand(env, upd.message, cmd, now)
      .catch(() => false);
    if (answered) {
      await env.DB.prepare(
        "UPDATE local_commands SET state='answered', payload=NULL WHERE update_id=?")
        .bind(row.update_id).run().catch(() => {});
      done++;
    } else if ((row.attempts || 0) >= 20) {
      await env.DB.prepare(
        "UPDATE local_commands SET state='dead_letter' WHERE update_id=?")
        .bind(row.update_id).run().catch(() => {});
      await alertOwner(env, "⚠️ پاسخ فرمان محلی پل به dead-letter رفت.").catch(() => {});
    } else {
      await env.DB.prepare(
        "UPDATE local_commands SET attempts=COALESCE(attempts,0)+1 WHERE update_id=?")
        .bind(row.update_id).run().catch(() => {});
    }
  }
  return done;
}

// ------------------------------------------------- durable inbox fallback
// Two-layer receipt: primary D1 insert is layer 1; if it (or any
// pre-insert D1 read) throws, the raw payload is receipted in the
// InboxHub Durable Object (SQLite, alarm mover) as layer 2, and only
// then is HTTP 200 returned. Bale does NOT redeliver on 500 and does
// not report pending for rejected updates (staging evidence), so a
// durable receipt in THIS request is the only rescue point.
export function inboxStub(env) {
  if (!env.INBOX_HUB) return null;
  try { return env.INBOX_HUB.get(env.INBOX_HUB.idFromName("main")); }
  catch (e) { return null; }
}
export async function inboxReceipt(env, rec) {
  const stub = inboxStub(env);
  if (!stub) throw new Error("inbox-unavailable");
  const r = await stub.fetch("https://inbox/receipt", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify(rec) });
  const out = await r.json().catch(() => ({}));
  if (!r.ok || !out.ok) throw new Error("inbox-receipt-failed");
  return out;
}
export async function inboxState(env) {
  const stub = inboxStub(env);
  if (!stub) return null;
  try {
    const r = await stub.fetch("https://inbox/state");
    return await r.json();
  } catch (e) { return null; }
}
async function alertOwner(env, text) {
  const owner = Number(env.ALLOWED_USER_ID);
  if (!Number.isInteger(owner) || owner <= 0) return false;
  const sent = await bale(env, "sendMessage",
    { chat_id: owner, text }).catch(() => null);
  return !!(sent && sent.ok);
}
// Wrap: run primary handler; on throw, receipt raw payload in inbox.
export async function durableWebhook(env, upd, opts = {}) {
  if (!upd || !Number.isInteger(upd.update_id)) {
    const raw = opts.rawPayload || JSON.stringify(upd);
    const hash = await sha256Hex(raw);
    const out = await inboxReceipt(env, { key: "h:" + hash,
      update_id: null, hash, payload: raw, state: "quarantine" });
    return { ok: true, quarantined: true, duplicate: !!out.duplicate };
  }
  try {
    return await handleWebhookUpdate(env, upd, opts);
  } catch (e) {
    const raw = opts.rawPayload || JSON.stringify(upd);
    const hash = await sha256Hex(raw);
    const uid = upd && Number.isInteger(upd.update_id)
      ? upd.update_id : null;
    try {
      const out = await inboxReceipt(env, {
        key: uid !== null ? "u:" + uid : "h:" + hash,
        update_id: uid, hash, payload: raw,
        state: uid !== null ? "inbox" : "quarantine" });
      await bumpCounter(env, "inbox_fallback_received").catch(() => {});
      await bumpCounter(env, "preinsert_error_primary").catch(() => {});
      return { ok: true, queued: true, fallback_inbox: true,
               duplicate: !!out.duplicate, pending: null, wake: "none" };
    } catch (e2) {
      await bumpCounter(env, "receipt_both_failed").catch(() => {});
      await alertOwner(env,
        "⚠️ رسید پیام در هر دو مسیر پل شکست خورد؛ یک پیام ممکن است "
        + "گم شده باشد. زمان: " + new Date().toISOString()
        + " hash: " + hash.slice(0, 12)).catch(() => {});
      throw e2;
    }
  }
}

// --------------------------------------------------------------- webhook in
export async function handleWebhookUpdate(env, upd, opts = {}) {
  const now = nowSec();
  if (!upd || !Number.isInteger(upd.update_id)) {
    await bumpCounter(env, "webhook_rejected_bad_update");
    return { ok: true, ignored: "bad-update" };
  }
  const msg = upd.message || upd.edited_message || null;
  const cq = upd.callback_query || null;
  const actorMsg = msg || (cq && cq.message) || null;
  const actor = msg ? msg.from : cq ? cq.from : null;
  const gateMsg = actorMsg && actor
    ? { from: actor, chat: actorMsg.chat } : null;
  if (!gateMsg || !isPrivateOwner(gateMsg, env)) {
    await bumpCounter(env, "webhook_rejected_not_owner");
    return { ok: true, ignored: "not-owner-private" };
  }
  await setMeta(env, "last_webhook_at", now).catch(() => {});
  // Relay mode + daemon awake: local commands and the glass cancel
  // queue to the daemon like everything else (it answers them
  // locally, richer than the worker can). Relay + asleep, and direct
  // mode always: the worker answers them itself, never queued.
  const relay = await relayMode(env);
  const awake = relay ? await daemonAwake(env, now) : false;
  const queueToDaemon = relay && awake;
  let queuedLocalCommand = "";
  // Local commands: answered by the worker, never queued, no wake.
  if (upd.message) {
    const cmd = localCommandOf(upd.message);
    if (cmd && queueToDaemon) queuedLocalCommand = cmd;
    if (cmd && !queueToDaemon) {
      const ins = await env.DB.prepare(
        "INSERT OR IGNORE INTO local_commands(update_id,ts) VALUES(?,?)"
      ).bind(upd.update_id, now).run();
      if (!(ins.meta && ins.meta.changes)) {
        return { ok: true, local_command: cmd, duplicate: true };
      }
      const answered = await handleLocalCommand(env, upd.message, cmd, now);
      if (!answered) {
        // Keep the durable receipt: cron retries the answer from the
        // stored payload; Bale redelivery is not a recovery path.
        await env.DB.prepare(
          "UPDATE local_commands SET state='answer_failed', payload=?, "
          + "attempts=COALESCE(attempts,0)+1 WHERE update_id=?"
        ).bind(JSON.stringify(upd), upd.update_id).run().catch(() => {});
        return { ok: true, local_command: cmd, queued: false,
                 wake: "none", send_failed: true };
      }
      return { ok: true, local_command: cmd, queued: false, wake: "none" };
    }
  }
  if (cq && cq.data === "__cancel__" && queueToDaemon) {
    queuedLocalCommand = "__cancel__";
  } else if (cq && cq.data === "__cancel__") {
    // Durable receipt first; duplicate cancel is a no-op.
    const cins = await env.DB.prepare(
      "INSERT OR IGNORE INTO local_commands(update_id,ts) VALUES(?,?)"
    ).bind(upd.update_id, now).run();
    if (!(cins.meta && cins.meta.changes)) {
      return { ok: true, local_command: "__cancel__", duplicate: true,
               queued: false, wake: "none", cancelled: 0 };
    }
    // Glass cancel under the status bubble: local, never queued.
    const chatId = actorMsg.chat.id;
    const before = Number(actorMsg.message_id) || 0;
    const bubbles = await env.DB.prepare(
      "SELECT status_message_id FROM queue WHERE done=0 AND chat_id=? "
      + "AND message_id<? AND status_message_id IS NOT NULL"
    ).bind(chatId, before).all().catch(() => null);
    const res = await env.DB.prepare(
      "UPDATE queue SET done=1, acked_at=?, payload=NULL WHERE done=0 AND chat_id=? "
      + "AND message_id<?"
    ).bind(now, chatId, before).run();
    const n = (res.meta && res.meta.changes) || 0;
    for (const r of (bubbles && bubbles.results) || []) {
      await deleteStatusBubble(env, chatId, r.status_message_id, now);
    }
    await deleteStatusBubble(env, chatId, before, now);
    await bale(env, "answerCallbackQuery", {
      callback_query_id: cq.id,
      text: n ? "🛑 لغو شد." : "صف خالیه." }).catch(() => {});
    if (n) {
      await bale(env, "sendMessage",
        { chat_id: chatId, text: "🛑 درخواست در صف ابری لغو شد." })
        .catch(() => {});
    }
    await deleteMeta(env, "wake_backoff_state").catch(() => {});
    return { ok: true, local_command: "__cancel__", queued: false,
             wake: "none", cancelled: n };
  }
  if (cq && !queueToDaemon) {
    // Ack the tap immediately; the work itself queues + wakes. In
    // relay-awake the daemon acks (its toast text must win).
    await bale(env, "answerCallbackQuery",
               { callback_query_id: cq.id }).catch(() => {});
  }
  const messageId = actorMsg && Number.isInteger(actorMsg.message_id)
    ? actorMsg.message_id : null;
  if (await controlledPrimaryInsertFail(env)) {
    throw new Error("controlled-primary-insert-fail");
  }
  const ins = await env.DB.prepare(
    "INSERT OR IGNORE INTO queue(update_id,message_id,chat_id,user_id,payload,ts) "
    + "VALUES(?,?,?,?,?,?)"
  ).bind(upd.update_id, messageId, actorMsg.chat.id, actor.id,
         JSON.stringify(upd), now).run();
  const inserted = !!(ins.meta && ins.meta.changes);
  // Ack (HTTP 200) only after a durable receipt (this insert, or the
  // InboxHub fallback in durableWebhook). A 500 does NOT make Bale
  // redeliver (proven in staging); it is only an error signal.
  await bumpCounter(env, inserted ? "webhook_accepted" : "webhook_duplicate");
  // Live status bubble immediately, even in sleep. Edits get none
  // (the original bubble is still up). A redelivery whose bubble
  // send failed before retries here; a done row never re-bubbles.
  let statusMessageId = null;
  if ((upd.message || cq) && !queuedLocalCommand) {
    const row = await env.DB.prepare(
      "SELECT done,status_message_id FROM queue WHERE update_id=?"
    ).bind(upd.update_id).first().catch(() => null);
    if (row && !row.done) {
      statusMessageId = row.status_message_id || null;
      if (!statusMessageId) {
        statusMessageId = await sendStatusBubble(env, actorMsg.chat.id);
        if (statusMessageId) {
          await env.DB.prepare(
            "UPDATE queue SET status_message_id=? WHERE update_id=? "
            + "AND status_message_id IS NULL"
          ).bind(statusMessageId, upd.update_id).run().catch(() => {});
        }
      }
    }
  }
  const pending = await pendingCount(env);
  // Relay: push to the daemon over the Durable Object WebSocket now
  // (no polling, no cron delivery). A duplicate redelivery of a
  // still-pending row re-pushes; the daemon dedupes locally.
  let pushed = 0;
  if (relay && pending > 0) pushed = await notifyRelay(env);
  // Redelivery of an already-done row must not wake again, and an
  // awake daemon needs no wake email.
  let wake = "none";
  if ((inserted || pending > 0) && !awake) {
    const claimedRaw = await getMeta(env, "unanswered_claimed");
    const claimedAt = Number(await getMeta(env, "unanswered_claimed_at")) || 0;
    const claimed = claimedAt && now - claimedAt <= CLAIMED_TTL
      ? Number(claimedRaw) || 0 : 0;
    wake = await wakeEmail(env, { pending, unansweredClaimed: claimed },
                           opts.smtp);
  }
  return { ok: true, queued: inserted, duplicate: !inserted, pending,
           wake, status_message_id: statusMessageId,
           relay, awake, pushed,
           ...(queuedLocalCommand
             ? { local_command: queuedLocalCommand } : {}) };
}

// ---------------------------------------------------------------- cleanup
export async function cleanupOldQueue(env, now) {
  const last = Number(await getMeta(env, "last_cleanup")) || 0;
  if (now - last < 3600) return "skipped";
  await setMeta(env, "last_cleanup", now);
  await env.DB.prepare("DELETE FROM nonces WHERE ts<?")
    .bind(now - HMAC_WINDOW_SECS - 60).run().catch(() => {});
  // Retention cap: a pending payload (message text) never sits in D1
  // longer than PENDING_PAYLOAD_TTL. Expiry holds the row, deletes
  // the payload and tells the owner; the dedupe row remains so a
  // Bale redelivery cannot resurrect it.
  const expired = await env.DB.prepare(
    "SELECT COUNT(*) AS c FROM queue WHERE done=0 AND payload IS NOT NULL "
    + "AND ts<?").bind(now - PENDING_PAYLOAD_TTL).first().catch(() => null);
  const expiredCount = expired ? Number(expired.c) || 0 : 0;
  if (expiredCount) {
    await env.DB.prepare(
      "UPDATE queue SET held=1, payload=NULL, lease_until=NULL "
      + "WHERE done=0 AND payload IS NOT NULL AND ts<?"
    ).bind(now - PENDING_PAYLOAD_TTL).run().catch(() => {});
    await notifyHeld(env, expiredCount, "expired").catch(() => {});
  }
  // Dedupe/uniqueness rows share one retention floor: done queue
  // rows and local-command update_ids both survive at least 30 days,
  // so a late redelivery cannot be processed twice.
  const dedupeCutoff = now - DEDUPE_RETENTION_SECS;
  await env.DB.prepare(
    "DELETE FROM queue WHERE done=1 AND acked_at IS NOT NULL AND acked_at<?"
  ).bind(dedupeCutoff).run();
  await env.DB.prepare("DELETE FROM local_commands WHERE ts<?")
    .bind(dedupeCutoff).run();
  await env.DB.prepare(
    "DELETE FROM idempotency WHERE ts<?"
  ).bind(now - IDEMPOTENCY_TTL).run().catch(() => {});
  // Legacy acked rows from before payload deletion existed.
  await env.DB.prepare(
    "UPDATE queue SET payload=NULL WHERE done=1 AND payload IS NOT NULL"
  ).run().catch(() => {});
  return "cleaned";
}

// ------------------------------------------------------------- relay out
// Authenticated daemon -> worker -> Bale path. The method allowlist
// and owner-chat gate are the whole surface: even with the queue
// secret, nothing here can message anyone but the owner, arm a
// different webhook, or read message text back.
export const RELAY_METHODS = new Set([
  "getMe", "setMyCommands", "sendMessage", "editMessageText",
  "editMessageReplyMarkup", "deleteMessage", "answerCallbackQuery",
  "sendChatAction", "sendPhoto", "sendVoice", "sendAudio",
  "sendVideo", "sendAnimation", "sendDocument", "getFile",
]);
const RELAY_CHAT_METHODS = new Set([
  "sendMessage", "editMessageText", "editMessageReplyMarkup",
  "deleteMessage", "sendChatAction", "sendPhoto", "sendVoice",
  "sendAudio", "sendVideo", "sendAnimation", "sendDocument",
]);
const RELAY_PARAM_KEYS = new Set([
  "chat_id", "text", "reply_to_message_id", "reply_markup",
  "message_id", "action", "callback_query_id", "show_alert",
  "caption", "photo", "voice", "audio", "video", "animation",
  "document", "file_id", "commands",
]);
const UPLOAD_FIELDS = {
  sendPhoto: "photo", sendVoice: "voice", sendAudio: "audio",
  sendVideo: "video", sendAnimation: "animation",
  sendDocument: "document",
  // Bot profile photo: the file part is named "avatar" and the
  // photo field carries {"type":"static","photo":"attach://avatar"}
  // (Bale docs, setMyProfilePhoto). No chat_id is forwarded.
  setMyProfilePhoto: "avatar",
};

export function validateRelayCall(env, method, params) {
  // Returns {params: cleaned} or {error: string}.
  if (!RELAY_METHODS.has(method)) return { error: "method-not-allowed" };
  if (!params || typeof params !== "object" || Array.isArray(params)) {
    return { error: "bad-params" };
  }
  const clean = {};
  for (const [k, v] of Object.entries(params)) {
    if (RELAY_PARAM_KEYS.has(k)) clean[k] = v;
  }
  const owner = Number(env.ALLOWED_USER_ID);
  if (RELAY_CHAT_METHODS.has(method)) {
    if (clean.chat_id !== owner) return { error: "chat-not-allowed" };
  }
  if (method === "sendMessage" || method === "editMessageText") {
    if (typeof clean.text !== "string" || !clean.text
        || clean.text.length > 16384) return { error: "bad-text" };
  }
  if (["editMessageText", "editMessageReplyMarkup", "deleteMessage"]
      .includes(method)) {
    if (!Number.isInteger(clean.message_id) || clean.message_id <= 0) {
      return { error: "bad-message-id" };
    }
  }
  if (method === "answerCallbackQuery") {
    if (typeof clean.callback_query_id !== "string"
        || !clean.callback_query_id
        || clean.callback_query_id.length > 128) {
      return { error: "bad-callback-id" };
    }
    if (clean.text !== undefined
        && (typeof clean.text !== "string" || clean.text.length > 200)) {
      return { error: "bad-text" };
    }
    // answerCallbackQuery carries its toast in `text`, kept above.
    if (typeof params.text === "string") clean.text = params.text;
  }
  if (method === "sendChatAction") {
    if (!["typing", "upload_photo", "record_voice", "upload_voice",
          "upload_document"].includes(clean.action)) {
      return { error: "bad-action" };
    }
  }
  if (method === "getFile") {
    if (typeof clean.file_id !== "string" || !clean.file_id
        || clean.file_id.length > 512 || /\s/.test(clean.file_id)) {
      return { error: "bad-file-id" };
    }
  }
  if (UPLOAD_FIELDS[method]) {
    // JSON form re-sends a file_id already on Bale's servers.
    const field = UPLOAD_FIELDS[method];
    if (typeof clean[field] !== "string" || !clean[field]
        || clean[field].length > 512 || /\s/.test(clean[field])) {
      return { error: "bad-file-id" };
    }
    if (clean.caption !== undefined
        && (typeof clean.caption !== "string"
            || clean.caption.length > 4096)) {
      return { error: "bad-caption" };
    }
  }
  if (method === "setMyCommands") {
    if (!Array.isArray(clean.commands) || clean.commands.length > 100
        || clean.commands.some((c) => !c || typeof c !== "object"
            || !/^[a-z0-9_]{1,32}$/.test(c.command || "")
            || typeof c.description !== "string"
            || !c.description || c.description.length > 256)) {
      return { error: "bad-commands" };
    }
    clean.commands = clean.commands.map(
      (c) => ({ command: c.command, description: c.description }));
  }
  if (clean.reply_markup !== undefined) {
    if (!clean.reply_markup || typeof clean.reply_markup !== "object"
        || JSON.stringify(clean.reply_markup).length > 8192) {
      return { error: "bad-reply-markup" };
    }
  }
  return { params: clean };
}

function scrubDescription(text, env) {
  let t = String(text || "").slice(0, 300);
  if (env.BOT_TOKEN) t = t.split(env.BOT_TOKEN).join("<redacted>");
  return t.replace(/bot\d{5,}:[\w-]{20,}/g, "bot<redacted>");
}

export function minimalResult(env, out) {
  // Ids and flags only: Bale echoes message text/captions in results,
  // and none of that may be stored in D1 or returned unnecessarily.
  if (!out || typeof out !== "object") {
    return { ok: false, description: "invalid bale response" };
  }
  const minimal = { ok: !!out.ok };
  if (out.error_code !== undefined) minimal.error_code = out.error_code;
  if (out.description) {
    minimal.description = scrubDescription(out.description, env);
  }
  const retryAfter = out.parameters && out.parameters.retry_after;
  if (typeof retryAfter === "number") {
    minimal.parameters = { retry_after: retryAfter };
  }
  const r = out.result;
  if (typeof r === "boolean") minimal.result = r;
  else if (r && typeof r === "object") {
    const keep = {};
    for (const k of ["message_id", "id", "username", "is_bot",
                     "file_id", "file_unique_id", "file_size",
                     "file_path", "date"]) {
      if (r[k] !== undefined) keep[k] = r[k];
    }
    if (r.chat && Number.isInteger(r.chat.id)) keep.chat = { id: r.chat.id };
    for (const kind of ["photo", "voice", "audio", "video",
                        "animation", "document", "sticker"]) {
      const v = r[kind];
      const pick = (o) => o && typeof o === "object" ? {
        file_id: o.file_id, file_unique_id: o.file_unique_id,
        file_size: o.file_size, width: o.width, height: o.height,
        duration: o.duration, mime_type: o.mime_type,
        file_name: o.file_name } : undefined;
      if (Array.isArray(v)) keep[kind] = v.map(pick).filter(Boolean);
      else if (v && typeof v === "object") keep[kind] = pick(v);
    }
    minimal.result = keep;
  }
  return minimal;
}

async function idempotencyClaim(env, key, method, now) {
  // {claimed:true} | {done: result} | {pending:true} | {uncertain:true}
  // | {mismatch:true}
  const ins = await env.DB.prepare(
    "INSERT OR IGNORE INTO idempotency(key,method,state,result,ts) "
    + "VALUES(?,?,?,?,?)"
  ).bind(key, method, "pending", null, now).run();
  if (ins.meta && ins.meta.changes) return { claimed: true };
  const row = await env.DB.prepare(
    "SELECT method,state,result,ts FROM idempotency WHERE key=?"
  ).bind(key).first();
  if (!row) return { pending: true };
  if (row.method !== method) return { mismatch: true };
  if (row.state === "done" && row.result) {
    try { return { done: JSON.parse(row.result) }; } catch (e) { /* fall */ }
  }
  if (now - Number(row.ts || 0) >= IDEMPOTENCY_PENDING_STALE) {
    return { uncertain: true };
  }
  return { pending: true };
}

async function idempotencyFinish(env, key, out, method) {
  const code = out && out.error_code;
  // deleteMessage is idempotent at Bale ("message not found" is
  // success), and status-bubble cleanup retries with one stable
  // key per bubble: a failed delete must release the key so the
  // retry really re-attempts instead of replaying the failure.
  if (method === "deleteMessage" && !(out && out.ok)) {
    const desc = String((out && out.description) || "").toLowerCase();
    if (!desc.includes("message not found")
        && !desc.includes("message to delete not found")) {
      await env.DB.prepare("DELETE FROM idempotency WHERE key=?")
        .bind(key).run().catch(() => {});
      return;
    }
  }
  // Definitive rejections (429 / other 4xx) delivered nothing, so the
  // key is released and a retry may really re-attempt. Ambiguous
  // failures (network, 5xx) keep the stored result: retrying with the
  // same key returns it instead of risking a duplicate send.
  if (code === 429 || (Number.isInteger(code) && code >= 400 && code < 500)) {
    await env.DB.prepare("DELETE FROM idempotency WHERE key=?")
      .bind(key).run().catch(() => {});
    return;
  }
  await env.DB.prepare(
    "UPDATE idempotency SET state='done', result=? WHERE key=?"
  ).bind(JSON.stringify(out), key).run().catch(() => {});
}

const IDEMPOTENCY_KEY_RE = /^[A-Za-z0-9._-]{8,128}$/;

export async function relayApiCall(env, method, params, key) {
  const checked = validateRelayCall(env, method, params);
  if (checked.error) {
    return { status: 400,
             body: { ok: false, error_code: 400,
                     description: checked.error } };
  }
  const now = nowSec();
  if (key !== undefined && key !== null && key !== "") {
    if (typeof key !== "string" || !IDEMPOTENCY_KEY_RE.test(key)) {
      return { status: 400,
               body: { ok: false, error_code: 400,
                       description: "bad-idempotency-key" } };
    }
    const claim = await idempotencyClaim(env, key, method, now);
    if (claim.done) return { status: 200, body: { ...claim.done, deduped: true } };
    if (claim.mismatch) {
      return { status: 409,
               body: { ok: false, error_code: 409,
                       description: "idempotency-key-mismatch" } };
    }
    if (claim.pending || claim.uncertain) {
      return { status: 409,
               body: { ok: false, error_code: 409,
                       description: claim.uncertain
                         ? "idempotency-uncertain" : "in-progress" } };
    }
  }
  const out = minimalResult(env, await bale(env, method, checked.params));
  if (key) await idempotencyFinish(env, key, out, method);
  return { status: 200, body: out };
}

async function drainBody(req) {
  // Bounded discard so a deduped upload client can finish sending
  // and read its stored result; never buffers, never drains past
  // the media cap.
  try {
    if (req.body) {
      const reader = req.body.getReader();
      let seen = 0;
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        seen += value.byteLength;
        if (seen > MAX_FILE_BYTES) {
          try { await reader.cancel(); } catch (e) { /* gone */ }
          break;
        }
      }
    }
  } catch (e) { /* client went away; nothing stored either way */ }
}

export async function relayUpload(env, req, url) {
  // Raw file bytes in, multipart to Bale out, streamed both ways and
  // never stored. Metadata rides the query string (bounded, owner
  // chat only); the body is exactly the file.
  const q = url.searchParams;
  const method = q.get("method") || "";
  const field = UPLOAD_FIELDS[method];
  const chatId = Number(q.get("chat_id"));
  const key = q.get("idempotency_key") || "";
  const filename = String(q.get("filename") || "file")
    .replace(/["\r\n\\/]/g, "_").slice(0, 128) || "file";
  const caption = q.get("caption") || "";
  let replyMarkup = null;
  if (q.get("reply_markup")) {
    try { replyMarkup = JSON.parse(q.get("reply_markup")); }
    catch (e) { return { status: 400, body: { ok: false, description: "bad-reply-markup" } }; }
    if (!replyMarkup || typeof replyMarkup !== "object"
        || JSON.stringify(replyMarkup).length > 8192) {
      return { status: 400, body: { ok: false, description: "bad-reply-markup" } };
    }
  }
  const size = Number(req.headers.get("content-length"));
  if (!field || chatId !== Number(env.ALLOWED_USER_ID)
      || caption.length > 4096
      || (method === "setMyProfilePhoto" && (caption || replyMarkup))) {
    return { status: 400, body: { ok: false, description: "bad-upload" } };
  }
  if (!Number.isInteger(size) || size < 0 || size > MAX_FILE_BYTES) {
    return { status: 413, body: { ok: false, error_code: 413,
                                  description: "file-too-large" } };
  }
  if (key && !IDEMPOTENCY_KEY_RE.test(key)) {
    return { status: 400, body: { ok: false, description: "bad-idempotency-key" } };
  }
  const declaredHash = req.headers.get("X-Bridge-Content-Sha256") || "";
  if (declaredHash && !/^[0-9a-f]{64}$/.test(declaredHash)) {
    return { status: 400, body: { ok: false, description: "bad-content-hash" } };
  }
  if (key) {
    const claim = await idempotencyClaim(env, key, method, nowSec());
    if (!claim.claimed) {
      await drainBody(req);
      if (claim.done) return { status: 200, body: { ...claim.done, deduped: true } };
      return { status: 409,
               body: { ok: false, error_code: 409,
                       description: claim.uncertain
                         ? "idempotency-uncertain" : "in-progress" } };
    }
  }
  const boundary = "----relay" + crypto.randomUUID().replace(/-/g, "");
  const enc = new TextEncoder();
  let prefix = "";
  const addField = (name, value) => {
    prefix += `--${boundary}\r\nContent-Disposition: form-data; `
      + `name="${name}"\r\n\r\n${value}\r\n`;
  };
  if (method === "setMyProfilePhoto") {
    addField("photo", JSON.stringify(
      { type: "static", photo: "attach://avatar" }));
  } else {
    addField("chat_id", chatId);
  }
  if (caption) addField("caption", caption);
  if (replyMarkup) addField("reply_markup", JSON.stringify(replyMarkup));
  const mime = req.headers.get("content-type")
    || "application/octet-stream";
  prefix += `--${boundary}\r\nContent-Disposition: form-data; `
    + `name="${field}"; filename="${filename}"\r\n`
    + `Content-Type: ${mime}\r\n\r\n`;
  const suffix = `\r\n--${boundary}--\r\n`;
  const prefixBytes = enc.encode(prefix);
  const suffixBytes = enc.encode(suffix);
  let sent = 0;
  const reader = req.body ? req.body.getReader() : null;
  // The signed content hash is verified as bytes stream past; on
  // mismatch the multipart body is aborted before its closing
  // boundary, so Bale never receives a complete (wrong) file.
  const hasher = declaredHash ? new Sha256Stream() : null;
  let stage = 0;
  const stream = new ReadableStream({
    async pull(controller) {
      if (stage === 0) { stage = 1; controller.enqueue(prefixBytes); return; }
      if (stage === 1) {
        if (!reader) { stage = 2; }
        else {
          const { value, done } = await reader.read();
          if (done) stage = 2;
          else {
            sent += value.byteLength;
            if (sent > MAX_FILE_BYTES || sent > size) {
              controller.error(new Error("file-too-large"));
              return;
            }
            if (hasher) hasher.update(value);
            controller.enqueue(value);
            return;
          }
        }
      }
      if (stage === 2) {
        stage = 3;
        if (sent !== size) {
          controller.error(new Error("upload-truncated"));
          return;
        }
        if (hasher && hasher.digestHex() !== declaredHash) {
          controller.error(new Error("content-hash-mismatch"));
          return;
        }
        controller.enqueue(suffixBytes);
        controller.close();
      }
    },
  });
  let out;
  try {
    const r = await fetch(
      `https://tapi.bale.ai/bot${env.BOT_TOKEN}/${method}`, {
        method: "POST",
        headers: {
          "Content-Type": `multipart/form-data; boundary=${boundary}`,
          "Content-Length": String(
            prefixBytes.byteLength + size + suffixBytes.byteLength),
        },
        body: stream,
        duplex: "half",
        signal: AbortSignal.timeout(600000),
      });
    out = minimalResult(env, await r.json().catch(
      () => ({ ok: false, description: `http ${r.status}` })));
  } catch (e) {
    out = { ok: false, description: safeErr(e, "bale-upload") };
  }
  if (key) await idempotencyFinish(env, key, out, method);
  return { status: 200, body: out };
}

export async function relayDownload(env, fileId, start = null, end = null) {
  // getFile + streamed file bytes back to the daemon; nothing stored.
  if (typeof fileId !== "string" || !fileId || fileId.length > 512
      || /\s/.test(fileId)) {
    return Response.json({ ok: false, description: "bad-file-id" },
                         { status: 400 });
  }
  const info = await bale(env, "getFile", { file_id: fileId });
  if (!info.ok || !info.result) {
    return Response.json(minimalResult(env, info), { status: 502 });
  }
  const { file_path: filePath, file_size: fileSize } = info.result;
  if (fileSize && fileSize > MAX_FILE_BYTES) {
    return Response.json({ ok: false, error_code: 413,
                           description: "file-too-large" },
                         { status: 413 });
  }
  if (typeof filePath !== "string" || !filePath
      || filePath.startsWith("/") || filePath.includes("\\")
      || filePath.split("/").some((s) => ["", ".", ".."].includes(s))) {
    return Response.json({ ok: false, description: "bad-file-path" },
                         { status: 502 });
  }
  const quoted = filePath.split("/")
    .map((s) => encodeURIComponent(s)).join("/");
  // Optional signed byte range (start/end query): large files are
  // fetched in parallel segments, because a single streamed download
  // can be throttled or cut before 20 MB arrives.
  const ranged = Number.isInteger(start) && Number.isInteger(end)
    && start >= 0 && end >= start
    && Number.isInteger(fileSize) && fileSize > 0 && start < fileSize;
  const segEnd = ranged ? Math.min(end, fileSize - 1) : null;
  let upstream;
  try {
    upstream = await fetch(
      `https://tapi.bale.ai/file/bot${env.BOT_TOKEN}/${quoted}`,
      { signal: AbortSignal.timeout(600000),
        headers: ranged
          ? { Range: `bytes=${start}-${segEnd}` } : {} });
  } catch (e) {
    return Response.json({ ok: false, description: safeErr(e, "bale-file") },
                         { status: 502 });
  }
  if (!upstream.ok || !upstream.body) {
    return Response.json({ ok: false, description: `http ${upstream.status}` },
                         { status: 502 });
  }
  if (ranged && upstream.status !== 206) {
    try { await upstream.body.cancel(); } catch (e) { /* gone */ }
    return Response.json({ ok: false,
                           description: "range-not-supported" },
                         { status: 502 });
  }
  const declared = Number(upstream.headers.get("content-length"));
  if (Number.isInteger(declared) && declared > MAX_FILE_BYTES) {
    try { await upstream.body.cancel(); } catch (e) { /* gone */ }
    return Response.json({ ok: false, error_code: 413,
                           description: "file-too-large" },
                         { status: 413 });
  }
  // Bale's file server may stream chunked without Content-Length, and
  // a body cut by the fetch timeout can close cleanly; the getFile
  // size is the integrity reference either way.
  const expected = ranged ? segEnd - start + 1
    : (Number.isInteger(fileSize) && fileSize > 0 ? fileSize : 0);
  if (!ranged) {
    const buf = await upstream.arrayBuffer().catch(() => null);
    if (!buf || (expected && buf.byteLength !== expected)
        || buf.byteLength > MAX_FILE_BYTES) {
      return Response.json({ ok: false,
                             description: "truncated-download" },
                           { status: 502 });
    }
    const headers = { "Content-Type":
        upstream.headers.get("content-type")
        || "application/octet-stream",
      "Content-Length": String(buf.byteLength),
      "X-Bridge-File-Size": String(buf.byteLength) };
    if (Number.isInteger(fileSize) && fileSize > 0) {
      headers["X-Bridge-Total-Size"] = String(fileSize);
    }
    return new Response(buf, { status: 200, headers });
  }
  let seen = 0;
  const counted = upstream.body.pipeThrough(new TransformStream({
    transform(chunk, controller) {
      seen += chunk.byteLength;
      if (seen > MAX_FILE_BYTES || (expected && seen > expected)) {
        controller.error(new Error("file-too-large"));
        return;
      }
      controller.enqueue(chunk);
    },
    flush(controller) {
      if (expected && seen !== expected) {
        controller.error(new Error("truncated-download"));
      }
    },
  }));
  const headers = { "Content-Type": upstream.headers.get("content-type")
                      || "application/octet-stream" };
  const length = expected
    || (Number.isInteger(declared) && declared > 0 ? declared : 0);
  if (length) {
    headers["Content-Length"] = String(length);
    // Cloudflare drops Content-Length on transformed streams; this
    // header survives and carries the same integrity reference.
    headers["X-Bridge-File-Size"] = String(length);
  }
  if (Number.isInteger(fileSize) && fileSize > 0) {
    headers["X-Bridge-Total-Size"] = String(fileSize);
  }
  if (ranged) {
    headers["Content-Range"] =
      `bytes ${start}-${segEnd}/${fileSize}`;
  }
  return new Response(counted,
                      { status: ranged ? 206 : 200, headers });
}

// ------------------------------------------------- relay Durable Object
// One hub per bridge. Holds the daemon's WebSocket (hibernation API,
// so an idle socket costs nothing), pushes pending D1 rows on
// connect and on every webhook insert, and applies daemon acks
// (payload deleted in D1). At-least-once: rows stay pending until
// acked, so a dropped socket redelivers on reconnect and the daemon
// dedupes by update_id.
export class RelayHub {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this._autoPong = false;
    try {
      // Text "ping" answered without waking the object, when the
      // runtime supports auto-response.
      if (ctx.setWebSocketAutoResponse
          && typeof WebSocketRequestResponsePair !== "undefined") {
        ctx.setWebSocketAutoResponse(
          new WebSocketRequestResponsePair("ping", "pong"));
        this._autoPong = true;
      }
    } catch (e) { /* manual pong in webSocketMessage still works */ }
  }

  sockets() {
    try { return this.ctx.getWebSockets(); } catch (e) { return []; }
  }

  async pushPending(only = null, force = false) {
    const socks = only ? [only] : this.sockets().slice(-1);
    if (!socks.length) return 0;
    const ws = socks[0];
    // Backpressure: a socket that has not drained the last page
    // gets no more until it acks/pulls again (rows stay in D1).
    if (typeof ws.bufferedAmount === "number"
        && ws.bufferedAmount > WS_BACKPRESSURE_BYTES) return 0;
    const now = nowSec();
    const rows = await pendingRows(
      this.env, { limit: 50, force, now });
    if (!rows.length) return 0;
    // Lease + attempt accounting before the send: a crash after the
    // send leaves the lease to expire and the row to redeliver;
    // attempts past the cap hold the row and notify the owner
    // instead of pushing forever.
    const sendable = [];
    let newlyHeld = 0;
    for (const row of rows) {
      if ((row.attempts || 0) >= MAX_PUSH_ATTEMPTS) {
        const res = await this.env.DB.prepare(
          "UPDATE queue SET held=1, lease_until=NULL WHERE id=? "
          + "AND done=0 AND (held=0 OR held IS NULL)"
        ).bind(row.id).run().catch(() => null);
        if (res && res.meta && res.meta.changes) newlyHeld++;
        continue;
      }
      await this.env.DB.prepare(
        "UPDATE queue SET attempts=COALESCE(attempts,0)+1, lease_until=? "
        + "WHERE id=? AND done=0"
      ).bind(now + PUSH_LEASE_SECS, row.id).run().catch(() => {});
      sendable.push(row);
    }
    if (newlyHeld) {
      await notifyHeld(this.env, newlyHeld, "attempts").catch(() => {});
    }
    if (!sendable.length) return 0;
    try {
      ws.send(JSON.stringify({ type: "rows", rows: sendable }));
      return 1;
    } catch (e) { return 0; /* dead socket; lease expiry redelivers */ }
  }

  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname === "/ws") {
      if (req.headers.get("Upgrade") !== "websocket") {
        return Response.json({ ok: false }, { status: 426 });
      }
      const pair = new WebSocketPair();
      // Exactly one active daemon socket: a reconnect replaces any
      // zombie predecessor instead of splitting pushes across both.
      for (const old of this.sockets()) {
        try { old.close(4000, "replaced"); } catch (e) { /* gone */ }
      }
      this.ctx.acceptWebSocket(pair[1]);
      // Held rows (push attempts exhausted while the daemon was
      // unreachable) get a fresh chance on reconnect; payload-less
      // expired rows stay held. Dedupe makes redelivery safe.
      await this.env.DB.prepare(
        "UPDATE queue SET held=0, attempts=0, lease_until=NULL "
        + "WHERE done=0 AND held=1 AND payload IS NOT NULL")
        .run().catch(() => {});
      await this.pushPending(pair[1], true).catch(() => {});
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (url.pathname === "/notify" && req.method === "POST") {
      return Response.json({ ok: true, pushed: await this.pushPending() });
    }
    if (url.pathname === "/state") {
      return Response.json({ ok: true, connected: this.sockets().length });
    }
    return Response.json({ ok: false }, { status: 404 });
  }

  async webSocketMessage(ws, message) {
    if (String(message).length > 65536) {
      try { ws.close(4001, "too-large"); } catch (e) { /* gone */ }
      return;
    }
    let data = null;
    try { data = JSON.parse(String(message)); } catch (e) { /* ping text */ }
    if (!data) {
      if (String(message) === "ping" && !this._autoPong) {
        try { ws.send("pong"); } catch (e) { /* gone */ }
      }
      return;
    }
    if (data.type === "ping") {
      try { ws.send(JSON.stringify({ type: "pong" })); } catch (e) { /* gone */ }
    } else if (data.type === "ack" && Array.isArray(data.ids)) {
      const ids = data.ids.filter((i) => Number.isInteger(i)).slice(0, 200);
      const acked = await ackRows(this.env, ids, nowSec());
      try {
        ws.send(JSON.stringify({ type: "acked", acked, ids }));
      } catch (e) { /* gone; rows already acked in D1 */ }
      // Next page, if the queue was deeper than one push.
      await this.pushPending(ws, true).catch(() => {});
    } else if (data.type === "pull") {
      // Plain pull respects push leases (connect already pushed);
      // force is only for redelivering rows that failed locally.
      await this.pushPending(ws, data.force === true).catch(() => {});
    }
  }

  async webSocketClose(ws) {
    try { ws.close(); } catch (e) { /* already closed */ }
  }
  async webSocketError(ws) {
    try { ws.close(); } catch (e) { /* already closed */ }
  }
}

// ------------------------------------------------- inbox Durable Object
// Layer-2 durable receipt (SQLite). Alarm mover retries the primary
// D1 insert with backoff; payload deleted only after confirmed
// insert/duplicate, tombstone (key+hash) kept >=30 days.
export class InboxHub {
  constructor(ctx, env) {
    this.ctx = ctx; this.env = env;
    ctx.storage.sql.exec(`CREATE TABLE IF NOT EXISTS receipts(
      key TEXT PRIMARY KEY, update_id INTEGER, hash TEXT, payload TEXT,
      state TEXT, attempts INTEGER DEFAULT 0, next_try INTEGER DEFAULT 0,
      created INTEGER, updated INTEGER, last_error TEXT)`);
  }
  sql() { return this.ctx.storage.sql; }
  async schedule() {
    const rows = [...this.sql().exec(
      "SELECT MIN(next_try) AS m FROM receipts WHERE state='inbox'")];
    const m = rows[0] && rows[0].m;
    if (m) await this.ctx.storage.setAlarm(Math.max(Date.now(), m * 1000));
  }
  async fetch(req) {
    const url = new URL(req.url);
    const now = nowSec();
    if (url.pathname === "/receipt" && req.method === "POST") {
      const b = await req.json().catch(() => null);
      if (!b || typeof b.key !== "string" || typeof b.payload !== "string"
          || b.payload.length > MAX_WEBHOOK_BYTES
          || typeof b.hash !== "string") {
        return Response.json({ ok: false }, { status: 400 });
      }
      const existing = [...this.sql().exec(
        "SELECT hash,state FROM receipts WHERE key=?", b.key)][0];
      if (existing) {
        if (existing.hash !== b.hash) {
          this.sql().exec(
            "UPDATE receipts SET state='dead_letter', last_error='hash-conflict', updated=? WHERE key=?",
            now, b.key);
          await alertOwner(this.env,
            "⚠️ تعارض hash رسید پل؛ رکورد به dead-letter رفت.").catch(() => {});
          return Response.json({ ok: true, duplicate: true, conflict: true });
        }
        return Response.json({ ok: true, duplicate: true });
      }
      const active = [...this.sql().exec(
        "SELECT COUNT(*) AS c FROM receipts WHERE state IN ('inbox','quarantine')")][0].c;
      const state = active >= INBOX_MAX_ACTIVE ? "dead_letter"
        : (b.state === "quarantine" ? "quarantine" : "inbox");
      this.sql().exec(
        "INSERT INTO receipts(key,update_id,hash,payload,state,attempts,next_try,created,updated) VALUES(?,?,?,?,?,0,?,?,?)",
        b.key, b.update_id ?? null, b.hash, b.payload, state, now, now, now);
      if (state === "dead_letter") {
        await alertOwner(this.env,
          "⚠️ صندوق رسید پل پر شد؛ رکورد تازه به dead-letter رفت.").catch(() => {});
      }
      await this.schedule();
      return Response.json({ ok: true, duplicate: false, state });
    }
    if (url.pathname === "/state") {
      const q = (st) => [...this.sql().exec(
        "SELECT COUNT(*) AS c, MIN(created) AS m FROM receipts WHERE state=?", st)][0];
      const inbox = q("inbox"), dead = q("dead_letter"), quar = q("quarantine");
      return Response.json({ ok: true,
        inbox_pending: inbox.c,
        inbox_oldest_age_secs: inbox.m ? Math.max(0, now - inbox.m) : null,
        inbox_dead_letter: dead.c, inbox_quarantine: quar.c });
    }
    if (url.pathname === "/replay" && req.method === "POST") {
      const b = await req.json().catch(() => ({}));
      const key = Number.isInteger(b.update_id) ? "u:" + b.update_id : b.key;
      if (typeof key !== "string") return Response.json({ ok: false }, { status: 400 });
      const cur = this.sql().exec(
        "UPDATE receipts SET state='inbox', attempts=0, next_try=?, updated=? WHERE key=? AND payload IS NOT NULL",
        now, now, key);
      await this.schedule();
      return Response.json({ ok: true, replayed: cur.rowsWritten || 0 });
    }
    return Response.json({ ok: false }, { status: 404 });
  }
  async alarm() {
    const now = nowSec();
    await ensureSchema(this.env).catch(() => {});
    const due = [...this.sql().exec(
      "SELECT key,update_id,hash,payload,attempts,created FROM receipts WHERE state='inbox' AND next_try<=? ORDER BY created LIMIT 50", now)];
    for (const r of due) {
      let upd = null;
      try { upd = JSON.parse(r.payload); } catch (e) { /* quarantine below */ }
      try {
        if (!upd || !Number.isInteger(upd.update_id)) {
          this.sql().exec("UPDATE receipts SET state='quarantine', updated=? WHERE key=?", now, r.key);
          continue;
        }
        const msg = upd.message || upd.edited_message || null;
        const cq = upd.callback_query || null;
        const actorMsg = msg || (cq && cq.message) || null;
        const actor = msg ? msg.from : cq ? cq.from : null;
        const ins = await this.env.DB.prepare(
          "INSERT OR IGNORE INTO queue(update_id,message_id,chat_id,user_id,payload,ts) VALUES(?,?,?,?,?,?)"
        ).bind(upd.update_id,
               actorMsg && Number.isInteger(actorMsg.message_id) ? actorMsg.message_id : null,
               actorMsg && actorMsg.chat ? actorMsg.chat.id : null,
               actor ? actor.id : null, r.payload, r.created).run();
        if (!(ins.meta && ins.meta.changes)) {
          const row = await this.env.DB.prepare(
            "SELECT payload FROM queue WHERE update_id=?")
            .bind(upd.update_id).first().catch(() => null);
          const existingHash = row && row.payload
            ? await sha256Hex(row.payload) : null;
          // Payload may already be acked/deleted: dedupe row alone is
          // proof of prior receipt; hash check only when present.
          if (existingHash && existingHash !== r.hash
              && row.payload !== r.payload) {
            this.sql().exec(
              "UPDATE receipts SET state='dead_letter', last_error='hash-conflict', updated=? WHERE key=?",
              now, r.key);
            await alertOwner(this.env,
              "⚠️ تعارض hash رسید پل هنگام انتقال؛ dead-letter شد.").catch(() => {});
            continue;
          }
        }
        this.sql().exec(
          "UPDATE receipts SET state='moved', payload=NULL, updated=? WHERE key=?",
          now, r.key);
        await bumpCounter(this.env, "inbox_moved").catch(() => {});
        await notifyRelay(this.env).catch(() => {});
      } catch (e) {
        const attempts = (r.attempts || 0) + 1;
        if (attempts >= INBOX_MAX_ATTEMPTS || now - r.created >= 86400) {
          this.sql().exec(
            "UPDATE receipts SET state='dead_letter', attempts=?, last_error='move-failed', updated=? WHERE key=?",
            attempts, now, r.key);
          await alertOwner(this.env,
            "⚠️ رسید پل پس از تلاش‌های داخلی به dead-letter رفت.").catch(() => {});
        } else {
          const wait = INBOX_BACKOFF[Math.min(attempts - 1, INBOX_BACKOFF.length - 1)];
          this.sql().exec(
            "UPDATE receipts SET attempts=?, next_try=?, last_error='move-failed', updated=? WHERE key=?",
            attempts, now + wait, now, r.key);
        }
      }
    }
    // Retention: tombstones >=30d, dead payload 7d, quarantine 24h.
    this.sql().exec("DELETE FROM receipts WHERE state='moved' AND updated<?", now - DEDUPE_RETENTION_SECS);
    this.sql().exec("UPDATE receipts SET payload=NULL WHERE state='dead_letter' AND created<?", now - 7 * 86400);
    this.sql().exec("UPDATE receipts SET payload=NULL, state='moved' WHERE state='quarantine' AND created<?", now - 86400);
    await this.schedule();
  }
}

// ------------------------------------------------------------------- main
export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    const path = url.pathname;
    const now = nowSec();
    const deny = (status) =>
      Response.json({ ok: false }, { status });

    // Bale webhook: secret is the last path segment (no secret
    // header). POST only, long secret, capped body, failure bucket;
    // the owner/private gate lives in handleWebhookUpdate.
    if (path.startsWith("/webhook/")) {
      if (req.method !== "POST") return deny(405);
      if (authFailureLimited(now)) return deny(429);
      let given = "";
      try {
        given = decodeURIComponent(path.slice("/webhook/".length));
      } catch (e) { /* malformed escape */ }
      const secretOk = typeof env.WEBHOOK_SECRET === "string"
        && env.WEBHOOK_SECRET.length >= MIN_SECRET_LEN
        && (await timingSafeEqualStr(given, env.WEBHOOK_SECRET));
      if (!secretOk) { noteAuthFailure(now);
        await bumpCounter(env, "webhook_rejected_bad_secret")
          .catch(() => {});
        return deny(403); }
      if (await controlledWebhookFail500(env).catch(() => false)) {
        await bumpCounter(env, "webhook_rejected_controlled_500")
          .catch(() => {});
        return deny(500); // staging-only failure injection
      }
      const raw = await readBodyCapped(req, MAX_WEBHOOK_BYTES);
      if (raw === null) return deny(413);
      const rawText = new TextDecoder().decode(raw);
      let upd = null;
      try { upd = JSON.parse(rawText); } catch (e) { /* malformed */ }
      try {
        const result = await durableWebhook(env, upd,
          { rawPayload: rawText });
        await bumpCounter(env, "webhook_received").catch(() => {});
        return Response.json(result);
      } catch (e) {
        return deny(500); // both receipts failed; alert already tried
      }
    }
    await ensureSchema(env);

    const isRelayPath = path.startsWith("/relay/");
    // Upload signs the declared content hash instead of the body
    // (verified while streaming); everything else signs exact bytes.
    let bodyBytes = new Uint8Array(0);
    let bodyHash = null;
    if (path === "/relay/upload" && req.method === "POST") {
      bodyHash = req.headers.get("X-Bridge-Content-Sha256") || "";
    } else if (req.method === "POST") {
      bodyBytes = await readBodyCapped(req, MAX_JSON_BODY_BYTES);
      if (bodyBytes === null) return deny(413);
      bodyHash = await sha256Hex(bodyBytes);
    } else {
      bodyHash = await sha256Hex(bodyBytes);
    }
    const parseBody = () => {
      try {
        const v = JSON.parse(new TextDecoder().decode(bodyBytes));
        return v && typeof v === "object" ? v : {};
      } catch (e) { return {}; }
    };

    if (path === "/health" && req.method === "GET") {
      const auth = await verifyDaemonAuth(req, env, url, bodyHash);
      if (auth !== true) return Response.json({ ok: true });
      const age = await heartbeatAge(env, now);
      let wsConnected = null;
      const stub = relayStub(env);
      if (stub) {
        try {
          const st = await stub.fetch("https://relay/state");
          wsConnected = (await st.json()).connected ?? null;
        } catch (e) { wsConnected = null; }
      }
      const oldest = await env.DB.prepare(
        "SELECT MIN(ts) AS m FROM queue WHERE done=0").first()
        .catch(() => null);
      const lastWebhook = Number(await getMeta(env, "last_webhook_at")) || 0;
      const lastAck = Number(await getMeta(env, "last_ack_at")) || 0;
      const lastBaleError = await getMeta(env, "last_bale_error");
      return Response.json({
        ok: true,
        awake: age !== null && age < LEASE_TTL,
        heartbeat_age_secs: age,
        pending: await pendingCount(env),
        held: await heldCount(env),
        oldest_pending_age_secs: oldest && oldest.m
          ? Math.max(0, now - Number(oldest.m)) : null,
        webhook_armed: (await getMeta(env, "webhook_armed")) === "1",
        webhook_age_secs: lastWebhook ? now - lastWebhook : null,
        last_ack_age_secs: lastAck ? now - lastAck : null,
        last_bale_error: lastBaleError || null,
        relay_mode: await relayMode(env),
        controlled_webhook_fail_500:
          await controlledWebhookFail500(env),
        watchdog: await watchdogHealth(env),
        inbox: await inboxState(env),
        ws_connected: wsConnected,
        config: {
          bot_token: !!env.BOT_TOKEN,
          mail_app_password: !!env.MAIL_APP_PASSWORD,
          webhook_secret: typeof env.WEBHOOK_SECRET === "string"
            && env.WEBHOOK_SECRET.length >= MIN_SECRET_LEN,
          queue_secret: typeof env.QUEUE_SECRET === "string"
            && env.QUEUE_SECRET.length >= MIN_SECRET_LEN,
          relay_secret: typeof env.RELAY_SECRET === "string"
            && env.RELAY_SECRET.length >= MIN_SECRET_LEN,
          allowed_user_id: !!Number(env.ALLOWED_USER_ID),
          wake_email: !!env.WAKE_EMAIL,
          from_email: !!env.FROM_EMAIL,
          worker_url: !!env.WORKER_URL,
        },
      });
    }

    // Everything below is daemon-side: bearer + HMAC + nonce.
    const auth = await verifyDaemonAuth(
      req, env, url, bodyHash, isRelayPath);
    if (auth !== true) return deny(auth);

    if (path === "/heartbeat" && req.method === "POST") {
      const body = parseBody();
      const prevAge = await heartbeatAge(env, now);
      const wasAsleep = prevAge === null || prevAge >= LEASE_TTL;
      await setMeta(env, "last_poll", now);
      const lu = body.last_usage;
      if (lu && typeof lu.text === "string" && lu.text.trim()
          && Number.isInteger(lu.ts) && lu.ts > 0) {
        const prevTs = Number(await getMeta(env, "last_usage_ts")) || 0;
        if (lu.ts > prevTs) {
          await setMeta(env, "last_usage_text", lu.text.slice(0, 1000));
          await setMeta(env, "last_usage_ts", lu.ts);
        }
      }
      // Write-on-change only: heartbeat is every ~10s and D1 free
      // writes are the binding quota (see docs/SLEEP-WAKE.fa.md).
      const claimed = Number.isInteger(body.unanswered_claimed)
        ? Math.max(0, Math.min(1000, body.unanswered_claimed)) : 0;
      const prevClaimed = Number(
        await getMeta(env, "unanswered_claimed")) || 0;
      if (claimed !== prevClaimed) {
        await setMeta(env, "unanswered_claimed", claimed);
      }
      if (claimed > 0) {
        const prevAt = Number(
          await getMeta(env, "unanswered_claimed_at")) || 0;
        if (!prevAt) await setMeta(env, "unanswered_claimed_at", now);
      } else if (prevClaimed > 0) {
        await deleteMeta(env, "unanswered_claimed_at").catch(() => {});
        await deleteMeta(env, "wake_backoff_state").catch(() => {});
      }
      // Relay switch: {relay:true} keeps the webhook armed
      // permanently; anything else is direct mode and reclaims
      // polling. This heartbeat is the fast rollback path: the
      // first direct heartbeat deletes the webhook BEFORE the
      // daemon's first getUpdates, and the cloud queue (including
      // held rows) drains through GET /queue, so rollback with a
      // non-empty queue loses and duplicates nothing.
      const relay = body.relay === true;
      const wasRelay = await relayMode(env);
      let reclaim = null;
      let arm = null;
      if (relay) {
        if (!wasRelay) await setMeta(env, "relay_mode", "1");
        if (!wasRelay || body.arm_webhook === true
            || (await getMeta(env, "webhook_armed")) !== "1") {
          arm = await armWebhook(env);
        }
      } else {
        if (wasRelay) await setMeta(env, "relay_mode", "0");
        if (wasAsleep || (await getMeta(env, "webhook_armed")) === "1") {
          reclaim = await disarmWebhook(env);
        }
      }
      return Response.json({
        ok: true, awake: true, reclaim, arm, relay,
        pending: await pendingCount(env),
        held: await heldCount(env),
        last_handled_update_id: await lastHandledUpdateId(env),
      });
    }

    if (path === "/queue" && req.method === "GET") {
      const after = Math.max(0, Number(
        url.searchParams.get("after_update_id")) || 0);
      const limit = Math.max(1, Math.min(
        200, Number(url.searchParams.get("limit")) || 50));
      return Response.json({ ok: true, rows: await pendingRows(env, {
        afterUpdateId: after, limit, includeHeld: true, force: true,
      }) });
    }

    if (path === "/queue/ack" && req.method === "POST") {
      const body = parseBody();
      const ids = (Array.isArray(body.ids) ? body.ids : [])
        .filter((i) => Number.isInteger(i)).slice(0, 200);
      const acked = await ackRows(env, ids, now);
      return Response.json({ ok: true, acked, requested: ids.length });
    }

    // Relay outbound (daemon -> Bale through this worker).
    if (path === "/relay/api" && req.method === "POST") {
      const body = parseBody();
      const out = await relayApiCall(
        env, body.method, body.params || {}, body.idempotency_key);
      return Response.json(out.body, { status: out.status });
    }
    if (path === "/relay/upload" && req.method === "POST") {
      const out = await relayUpload(env, req, url);
      return Response.json(out.body, { status: out.status });
    }
    if (path === "/relay/file" && req.method === "GET") {
      const start = url.searchParams.get("start");
      const end = url.searchParams.get("end");
      return relayDownload(env, url.searchParams.get("file_id") || "",
        start === null ? null : Number(start),
        end === null ? null : Number(end));
    }
    if (path === "/relay/ws" && req.method === "GET") {
      const stub = relayStub(env);
      if (!stub) {
        return Response.json({ ok: false, description: "no-relay-hub" },
                             { status: 503 });
      }
      return stub.fetch(new Request("https://relay/ws", req));
    }

    if (path === "/inbox/replay" && req.method === "POST") {
      const stub = inboxStub(env);
      if (!stub) return deny(503);
      const r = await stub.fetch("https://inbox/replay", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify(parseBody()) });
      return Response.json(await r.json().catch(() => ({ ok: false })),
                           { status: r.status });
    }
    if (path === "/setup" && req.method === "POST") {
      return Response.json({ ok: true, arm: await armWebhook(env) });
    }
    if (path === "/webhook-off" && req.method === "POST") {
      return Response.json({ ok: true, reclaim: await disarmWebhook(env) });
    }
    if (path === "/webhook-info" && req.method === "GET") {
      const info = await bale(env, "getWebhookInfo", {});
      const result = (info && info.result) || {};
      // Never echo the registered URL: it contains the webhook secret.
      const errMsg = String(result.last_error_message || "")
        .replace(/https?:\/\/\S+/g, "<url>").slice(0, 160);
      return Response.json({
        ok: !!(info && info.ok),
        webhook_set: !!result.url,
        url_matches_worker: !!result.url
          && result.url.startsWith(String(env.WORKER_URL || "") + "/webhook/"),
        pending_update_count:
          Math.max(0, Number(result.pending_update_count) || 0),
        last_error_date: Number(result.last_error_date) || null,
        last_error_message: errMsg || null,
      });
    }
    if (path === "/test-wake" && req.method === "POST") {
      const force = url.searchParams.get("force") === "1";
      const wake = await wakeEmail(env, { force, pending: await pendingCount(env) });
      return Response.json({ ok: true, wake });
    }

    return Response.json({ ok: false }, { status: 404 });
  },

  async scheduled(event, env, ctx) {
    await ensureSchema(env);
    await processLocalCommandRetries(env, nowSec()).catch(() => {});
    const now = nowSec();
    const age = await heartbeatAge(env, now);
    const asleep = age === null || age >= LEASE_TTL;
    let arm = "awake-no-arm";
    if (env.WEBHOOK_WATCHDOG_ENABLED === "1"
        || await relayMode(env)) {
      // Relay: webhook is permanent. Cron only repairs drift
      // (hourly re-arm), retries the wake email while asleep and
      // cleans up; delivery is the WebSocket push, never cron.
      if (env.WEBHOOK_WATCHDOG_ENABLED === "1") {
        const wd = await watchdogTick(env, {
          now, expectedUrl: webhookUrl(env),
          lastWebhookAt: Number(await getMeta(env, "last_webhook_at")) || 0,
          getInfo: async (e) => { const i = await bale(e, "getWebhookInfo", {});
            return i && i.ok ? (i.result || {}) : null; },
          arm: armWebhook,
          alert: async (e, text) => bale(e, "sendMessage",
            { chat_id: Number(e.ALLOWED_USER_ID), text }),
        }).catch(() => ({ result: "watchdog-error" }));
        arm = "watchdog:" + wd.result;
      } else {
        const armed = (await getMeta(env, "webhook_armed")) === "1";
        const armedAt = Number(await getMeta(env, "webhook_armed_at")) || 0;
        arm = (!armed || now - armedAt >= 3600)
          ? await armWebhook(env) : "already-armed";
      }
      await setMeta(env, "cron_last_tick", now).catch(() => {});
      await setMeta(env, "cron_arm", arm).catch(() => {});
      if (asleep) {
        const pending = await pendingCount(env);
        const claimedAt = Number(
          await getMeta(env, "unanswered_claimed_at")) || 0;
        const claimed = claimedAt && now - claimedAt <= CLAIMED_TTL
          ? Number(await getMeta(env, "unanswered_claimed")) || 0 : 0;
        if (pending > 0 || claimed > 0) {
          const wake = await wakeEmail(
            env, { pending, unansweredClaimed: claimed });
          await setMeta(env, "cron_wake", wake).catch(() => {});
        }
      }
      await processStatusCleanup(env, now).catch(() => {});
      await cleanupOldQueue(env, now).catch(() => {});
      return;
    }
    if (asleep) {
      // Arm once, not every minute: re-arming with setWebhook each
      // cron tick races a just-waking daemon's heartbeat reclaim.
      // Re-arm only when not armed, or hourly to repair drift.
      const armed = (await getMeta(env, "webhook_armed")) === "1";
      const armedAt = Number(await getMeta(env, "webhook_armed_at")) || 0;
      if (!armed || now - armedAt >= 3600) {
        // Re-check the heartbeat right before arming: a daemon that
        // woke during this tick must win (polling, not webhook).
        const ageNow = await heartbeatAge(env, nowSec());
        if (ageNow !== null && ageNow < LEASE_TTL) {
          arm = await disarmWebhook(env);
        } else {
          arm = await armWebhook(env);
        }
      } else {
        arm = "already-armed";
      }
    } else if ((await getMeta(env, "webhook_armed")) === "1") {
      arm = await disarmWebhook(env);
    }
    await setMeta(env, "cron_last_tick", now).catch(() => {});
    await setMeta(env, "cron_arm", arm).catch(() => {});
    // Wake retry: pending cloud work, or claimed-but-unanswered work
    // reported by the last heartbeat (within CLAIMED_TTL).
    if (asleep) {
      const pending = await pendingCount(env);
      const claimedAt = Number(await getMeta(env, "unanswered_claimed_at")) || 0;
      const claimed = claimedAt && now - claimedAt <= CLAIMED_TTL
        ? Number(await getMeta(env, "unanswered_claimed")) || 0 : 0;
      if (pending > 0 || claimed > 0) {
        const wake = await wakeEmail(env, { pending, unansweredClaimed: claimed });
        await setMeta(env, "cron_wake", wake).catch(() => {});
      }
    }
    await processStatusCleanup(env, now).catch(() => {});
      await cleanupOldQueue(env, now).catch(() => {});
  },
};
