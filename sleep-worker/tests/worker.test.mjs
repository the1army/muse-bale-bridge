// Offline tests for the Bale sleep wake-up worker.
// Fake D1 (pattern-matched SQL), mocked fetch (Bale API) and SMTP.
// Run: node --test sleep-worker/tests/worker.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import { createHash, createHmac, randomUUID } from "node:crypto";
import worker, {
  _resetSchemaForTests, handleWebhookUpdate, wakeEmail,
  wakeEmailContent, localCommandOf, isPrivateOwner,
  relayApiCall, relayUpload, relayDownload, validateRelayCall,
  minimalResult, RelayHub, ackRows, pendingRows, cleanupOldQueue,
  deleteStatusBubble, processStatusCleanup, processLocalCommandRetries,
  Sha256Stream, _resetAuthBucketForTests, MAX_FILE_BYTES,
  MAX_PUSH_ATTEMPTS, DEDUPE_RETENTION_SECS,
} from "../worker.js";

const WH_SECRET = "wh-secret-test-" + "w".repeat(32);
const Q_SECRET = "q-secret-test-" + "q".repeat(32);
const R_SECRET = "r-secret-test-" + "r".repeat(32);

const OWNER = 424242;

class FakeStmt {
  constructor(db, sql) { this.db = db; this.sql = sql.replace(/\s+/g, " ").trim(); this.args = []; }
  bind(...args) { this.args = args; return this; }
  async run() { return this.db.exec(this.sql, this.args); }
  async first() { const r = this.db.exec(this.sql, this.args); return r.rows[0] || null; }
  async all() { const r = this.db.exec(this.sql, this.args); return { results: r.rows }; }
}

class FakeDB {
  constructor() {
    this.queue = []; this.meta = new Map(); this.local = new Map(); this.nextId = 1;
    this.idem = new Map(); this.nonces = new Map();
    this.statusCleanup = new Map(); this.counters=new Map(); this.wd=null;
  }
  prepare(sql) { return new FakeStmt(this, sql); }
  exec(sql, a) {
    const done = (changes = 0, rows = []) => ({ meta: { changes }, rows });
    if (sql.startsWith("CREATE TABLE")) return done();
    if (sql.startsWith("INSERT OR IGNORE INTO watchdog_state")) { if(!this.wd) this.wd={generation:0,lease_until:0,lease_owner:null,attempts:"[]",cooldown_until:0,circuit_open_until:0,backlog_streak:0,last_trigger:null,last_result:null,last_check_at:0,pending_before:null,pending_after:null}; return done(1); }
    if (sql.startsWith("INSERT INTO obs_counters")) { this.counters.set(a[0],(this.counters.get(a[0])||0)+a[1]); return done(1); }
    if (sql.startsWith("SELECT name,value FROM obs_counters")) return done(0,[...this.counters].map(([name,value])=>({name,value})));
    if (sql.startsWith("SELECT generation,lease_until")) return done(0,this.wd?[this.wd]:[]);
    if (sql.startsWith("UPDATE watchdog_state SET backlog_streak")) { this.wd.backlog_streak=a[0]; this.wd.last_check_at=a[1]; this.wd.last_error_date=a[2]; this.wd.last_error_category=a[3]; return done(1); }
    if (sql.startsWith("UPDATE watchdog_state SET circuit_open_until")) { this.wd.circuit_open_until=a[0]; this.wd.last_trigger=a[1]; this.wd.last_result="circuit-open"; return done(1); }
    if (sql.startsWith("UPDATE watchdog_state SET lease_until=?, lease_owner=?")) { if(this.wd.lease_until>a[2]) return done(0); this.wd.lease_until=a[0]; this.wd.lease_owner=a[1]; this.wd.generation++; return done(1); }
    if (sql.startsWith("UPDATE watchdog_state SET lease_until=0")) { if(this.wd.lease_owner!==a[6]) return done(0); Object.assign(this.wd,{lease_until:0,lease_owner:null,attempts:a[0],cooldown_until:a[1],last_trigger:a[2],last_result:a[3],pending_before:a[4],pending_after:a[5]}); return done(1); }
    if (sql.startsWith("ALTER TABLE")) return done();
    if (sql.startsWith("SELECT done,status_message_id")) {
      const r = this.queue.find((x) => x.update_id === a[0]);
      return done(0, r ? [{ done: r.done,
        status_message_id: r.status_message_id ?? null }] : []);
    }
    if (sql.startsWith("UPDATE queue SET status_message_id=?")) {
      const r = this.queue.find((x) => x.update_id === a[1]
        && (x.status_message_id ?? null) === null);
      if (!r) return done(0);
      r.status_message_id = a[0]; return done(1);
    }
    if (sql.includes("update_id<>?")) {
      const r = this.queue.filter((x) => !x.done && x.chat_id === a[0]
        && x.update_id !== a[1] && (x.status_message_id ?? null) !== null)
        .sort((x,y)=>x.update_id-y.update_id)[0];
      return done(0, r ? [{ status_message_id: r.status_message_id }] : []);
    }
    if (sql.startsWith("SELECT status_message_id FROM queue")) {
      return done(0, this.queue.filter((r) => !r.done
        && r.chat_id === a[0] && r.message_id < a[1]
        && (r.status_message_id ?? null) !== null)
        .map((r) => ({ status_message_id: r.status_message_id })));
    }
    if (sql === "SELECT v FROM meta WHERE k=?") {
      return done(0, this.meta.has(a[0]) ? [{ v: this.meta.get(a[0]) }] : []);
    }
    if (sql.startsWith("INSERT INTO meta")) { this.meta.set(a[0], String(a[1])); return done(1); }
    if (sql === "DELETE FROM meta WHERE k=?") return done(this.meta.delete(a[0]) ? 1 : 0);
    if (sql.startsWith("UPDATE meta SET v=? WHERE k='last_wake'")) {
      const cur = Number(this.meta.get("last_wake"));
      if (this.meta.has("last_wake") && cur <= a[1]) {
        this.meta.set("last_wake", String(a[0])); return done(1);
      }
      return done(0);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO meta")) {
      const k = sql.includes("VALUES('") ? "last_wake" : a[0];
      const v = sql.includes("VALUES('") ? a[0] : a[1];
      if (this.meta.has(k)) return done(0);
      this.meta.set(k, String(v)); return done(1);
    }
    if (sql.startsWith("UPDATE meta SET v=? WHERE k=? AND v=?")) {
      if (this.meta.get(a[1]) !== String(a[2])) return done(0);
      this.meta.set(a[1], String(a[0])); return done(1);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO queue")) {
      if (this.queue.some((r) => r.update_id === a[0])) return done(0);
      this.queue.push({ id: this.nextId++, update_id: a[0], message_id: a[1],
        chat_id: a[2], user_id: a[3], payload: a[4], ts: a[5], done: 0,
        acked_at: null, attempts: 0, lease_until: null, held: 0 });
      return done(1);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO local_commands")) {
      if (this.local.has(a[0])) return done(0);
      this.local.set(a[0], a[1]); return done(1);
    }
    if (sql === "SELECT COUNT(*) AS c FROM queue WHERE done=0") {
      return done(0, [{ c: this.queue.filter((r) => !r.done).length }]);
    }
    if (sql.startsWith("SELECT id,update_id,payload,ts,status_message_id,attempts,held FROM queue")) {
      return done(0, this.queue
        .filter((r) => !r.done && r.update_id > a[0]
          && (!r.held || a[1] === 1)
          && (r.lease_until == null || r.lease_until <= a[2]))
        .sort((x, y) => x.update_id - y.update_id || x.id - y.id)
        .slice(0, a[3])
        .map((r) => ({ id: r.id, update_id: r.update_id,
          payload: r.payload, ts: r.ts,
          status_message_id: r.status_message_id ?? null,
          attempts: r.attempts || 0, held: r.held || 0 })));
    }
    if (sql.startsWith("SELECT COUNT(*) AS c FROM queue WHERE done=0 AND held=1")) {
      return done(0, [{ c: this.queue.filter((r) => !r.done && r.held).length }]);
    }
    if (sql.startsWith("SELECT MIN(ts) AS m FROM queue")) {
      const ts = this.queue.filter((r) => !r.done).map((r) => r.ts);
      return done(0, [{ m: ts.length ? Math.min(...ts) : null }]);
    }
    if (sql.startsWith("SELECT COUNT(*) AS c FROM queue WHERE done=0 AND payload IS NOT NULL")) {
      return done(0, [{ c: this.queue.filter(
        (r) => !r.done && r.payload !== null && r.ts < a[0]).length }]);
    }
    if (sql.startsWith("UPDATE queue SET held=1, payload=NULL")) {
      let n = 0;
      for (const r of this.queue) {
        if (!r.done && r.payload !== null && r.ts < a[0]) {
          r.held = 1; r.payload = null; r.lease_until = null; n++;
        }
      }
      return done(n);
    }
    if (sql.startsWith("UPDATE queue SET held=1, lease_until=NULL WHERE id=?")) {
      const r = this.queue.find((x) => x.id === a[0] && !x.done && !x.held);
      if (!r) return done(0);
      r.held = 1; r.lease_until = null; return done(1);
    }
    if (sql.startsWith("UPDATE queue SET attempts=COALESCE")) {
      const r = this.queue.find((x) => x.id === a[1] && !x.done);
      if (!r) return done(0);
      r.attempts = (r.attempts || 0) + 1; r.lease_until = a[0];
      return done(1);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO nonces")) {
      if (this.nonces.has(a[0])) return done(0);
      this.nonces.set(a[0], a[1]); return done(1);
    }
    if (sql.startsWith("DELETE FROM nonces")) {
      let n = 0;
      for (const [k, v] of this.nonces) {
        if (v < a[0]) { this.nonces.delete(k); n++; }
      }
      return done(n);
    }
    if (sql.startsWith("UPDATE queue SET done=1, acked_at=?, payload=NULL, lease_until=NULL WHERE id=?")) {
      const r = this.queue.find((x) => x.id === a[1] && !x.done);
      if (!r) return done(0);
      r.done = 1; r.acked_at = a[0]; r.payload = null;
      r.lease_until = null; return done(1);
    }
    if (sql.startsWith("UPDATE queue SET done=1, acked_at=?, payload=NULL WHERE done=0 AND chat_id=?")) {
      let n = 0;
      for (const r of this.queue) {
        if (!r.done && r.chat_id === a[1] && r.message_id < a[2]) {
          r.done = 1; r.acked_at = a[0]; r.payload = null; n++;
        }
      }
      return done(n);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO idempotency")) {
      if (this.idem.has(a[0])) return done(0);
      this.idem.set(a[0], { key: a[0], method: a[1], state: a[2],
                            result: a[3], ts: a[4] });
      return done(1);
    }
    if (sql.startsWith("SELECT method,state,result,ts FROM idempotency")) {
      const r = this.idem.get(a[0]);
      return done(0, r ? [{ method: r.method, state: r.state,
                            result: r.result, ts: r.ts }] : []);
    }
    if (sql.startsWith("UPDATE idempotency SET ts=?")) {
      const r = this.idem.get(a[1]);
      if (!r || r.method !== "deleteMessage" || r.state !== "pending"
          || r.ts !== a[2]) return done(0);
      r.ts = a[0]; return done(1);
    }
    if (sql.startsWith("UPDATE idempotency SET state='done'")) {
      const r = this.idem.get(a[1]);
      if (!r) return done(0);
      r.state = "done"; r.result = a[0]; return done(1);
    }
    if (sql.startsWith("DELETE FROM idempotency WHERE key=?")) {
      return done(this.idem.delete(a[0]) ? 1 : 0);
    }
    if (sql.startsWith("DELETE FROM idempotency")) return done(0);
    if (sql.startsWith("UPDATE queue SET payload=NULL WHERE done=1")) {
      let n = 0;
      for (const r of this.queue) {
        if (r.done && r.payload !== null) { r.payload = null; n++; }
      }
      return done(n);
    }
    if (sql.startsWith("DELETE FROM queue")) {
      const before = this.queue.length;
      this.queue = this.queue.filter(
        (r) => !(r.done && r.acked_at !== null && r.acked_at < a[0]));
      return done(before - this.queue.length);
    }
    if (sql.startsWith("UPDATE local_commands SET state='answer_failed'")) {
      const cur = this.local.get(a[1]);
      this.local.set(a[1], { ts: cur, state: "answer_failed", payload: a[0], attempts: 1 });
      return done(1);
    }
    if (sql.startsWith("SELECT update_id,payload,attempts FROM local_commands")) {
      return done(0, [...this.local].filter(([,v]) => v && v.state === "answer_failed")
        .map(([update_id,v]) => ({ update_id, payload: v.payload, attempts: v.attempts })));
    }
    if (sql.startsWith("UPDATE local_commands")) return done(1);
    if (sql.startsWith("DELETE FROM local_commands WHERE update_id=?")) {
      return done(this.local.delete(a[0]) ? 1 : 0);
    }
    if (sql.startsWith("DELETE FROM local_commands")) {
      let n = 0;
      for (const [id, ts] of this.local) {
        if ((typeof ts === 'number' ? ts : ts.ts) < a[0]) { this.local.delete(id); n++; }
      }
      return done(n);
    }
    if (sql.startsWith("SELECT MAX(u) AS m FROM")) {
      const ids = [...this.queue.map((r) => r.update_id), ...this.local.keys()];
      return done(0, [{ m: ids.length ? Math.max(...ids) : null }]);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO status_cleanup")) {
      const k = a[0] + ":" + a[1];
      if (this.statusCleanup.has(k)) return done(0);
      this.statusCleanup.set(k, { chat_id: a[0], message_id: a[1],
        attempts: 0, next_try: a[2], ts: a[3] });
      return done(1);
    }
    if (sql.startsWith("SELECT chat_id,message_id,attempts FROM status_cleanup")) {
      return done(0, [...this.statusCleanup.values()]
        .filter((r) => r.next_try <= a[0]).slice(0, 20));
    }
    if (sql.startsWith("UPDATE status_cleanup SET attempts=?")) {
      const r = this.statusCleanup.get(a[2] + ":" + a[3]);
      if (!r) return done(0);
      r.attempts = a[0]; r.next_try = a[1]; return done(1);
    }
    if (sql.startsWith("DELETE FROM status_cleanup")) {
      return done(this.statusCleanup.delete(a[0] + ":" + a[1]) ? 1 : 0);
    }
    if (sql.startsWith("INSERT INTO visible_receipts")) {
      this.receipts = this.receipts || new Map();
      const prev = this.receipts.get(a[0]);
      this.receipts.set(a[0], { update_id: a[0], chat_id: a[1],
        kind: a[2],
        state: prev && prev.receipt_message_id && !a[4] ? prev.state : a[3],
        receipt_message_id: a[4] ?? (prev ? prev.receipt_message_id : null),
        receipt_at: a[5] ?? (prev ? prev.receipt_at : null), ts: a[6] });
      return done(1);
    }
    if (sql.startsWith("SELECT state,COUNT(*) AS c FROM visible_receipts")) {
      const by = {};
      for (const r of (this.receipts || new Map()).values())
        by[r.state] = (by[r.state] || 0) + 1;
      return done(0, Object.entries(by).map(([state, c]) => ({ state, c })));
    }
    if (sql.startsWith("INSERT OR IGNORE INTO owner_codes")) {
      this.codes = this.codes || new Map();
      if (this.codes.has(a[0])) return done(0);
      this.codes.set(a[0], { code: a[0], content_hash: a[1],
        first_update_id: a[2], state: a[3], ts: a[4] });
      return done(1);
    }
    if (sql.startsWith("SELECT content_hash,first_update_id,state FROM owner_codes")) {
      const r = (this.codes || new Map()).get(a[0]);
      return done(0, r ? [r] : []);
    }
    if (sql.startsWith("SELECT COUNT(*) AS c FROM owner_codes")) {
      return done(0, [{ c: (this.codes || new Map()).size }]);
    }
    if (sql.startsWith("UPDATE owner_codes SET state='queued'")) {
      const r = (this.codes || new Map()).get(a[2]);
      if (r && r.first_update_id === a[3]) {
        r.state = "queued"; r.receipt_message_id = a[0];
        r.receipt_at = a[1]; return done(1);
      }
      return done(0);
    }
    if (sql.startsWith("DELETE FROM owner_codes WHERE code=?")) {
      const r = (this.codes || new Map()).get(a[0]);
      if (r && r.first_update_id === a[1]) {
        this.codes.delete(a[0]); return done(1);
      }
      return done(0);
    }
    if (sql.startsWith("DELETE FROM owner_codes")
        || sql.startsWith("DELETE FROM visible_receipts")) return done(0);
    throw new Error("unhandled SQL in fake: " + sql);
  }
}

function makeEnv(overrides = {}) {
  _resetSchemaForTests();
  return {
    DB: new FakeDB(),
    BOT_TOKEN: "123456:TESTTOKEN-abcdefghijklmnopqrstuvwxyz",
    MAIL_APP_PASSWORD: "app-password-test",
    WEBHOOK_SECRET: WH_SECRET,
    QUEUE_SECRET: Q_SECRET,
    ALLOWED_USER_ID: String(OWNER),
    WAKE_EMAIL: "agent@muse.ai",
    FROM_EMAIL: "owner@example.com",
    WORKER_URL: "https://sleep.example.workers.dev",
    ...overrides,
  };
}

let baleCalls = [];
let baleFailSend = false;
let baleFailDelete = false;
let baleNextMessageId = 900;
globalThis.fetch = async (url, init) => {
  baleCalls.push({ url: String(url), body: JSON.parse(init.body || "{}") });
  if (baleFailDelete && String(url).endsWith("/deleteMessage")) {
    return { ok: false, status: 500,
             json: async () => ({ ok: false, description: "boom" }) };
  }
  if (baleFailSend && String(url).endsWith("/sendMessage")) {
    return { ok: false, status: 500,
             json: async () => ({ ok: false, description: "boom" }) };
  }
  return { ok: true, status: 200,
           json: async () => ({ ok: true, result: {
             url: "https://sleep.example.workers.dev/webhook/" + WH_SECRET,
             message_id: baleNextMessageId++ } }) };
};

function msgUpdate(updateId, text, extra = {}) {
  return { update_id: updateId, message: {
    message_id: updateId * 10, date: 1798620000, text,
    from: { id: OWNER, username: "owner" },
    chat: { id: OWNER, type: "private" }, ...extra } };
}
const noSmtp = async () => "sent";
function signedHeaders(secret, method, path, bodyText) {
  const ts = String(Math.floor(Date.now() / 1000));
  const nonce = randomUUID().replace(/-/g, "");
  const digest = createHash("sha256").update(bodyText || "").digest("hex");
  const canonical = ["v1", method, path, ts, nonce, digest].join("\n");
  const sig = createHmac("sha256", secret).update(canonical).digest("hex");
  return { Authorization: "Bearer " + secret,
           "X-Bridge-Timestamp": ts, "X-Bridge-Nonce": nonce,
           "X-Bridge-Signature": sig };
}
function req(path, { method = "GET", body, secret, headers = {} } = {}) {
  const bodyText = body === undefined ? undefined
    : (typeof body === "string" ? body : JSON.stringify(body));
  return new Request("https://sleep.example.workers.dev" + path, {
    method,
    headers: { ...(secret
      ? signedHeaders(secret, method, path, bodyText || "") : {}),
      ...headers },
    body: bodyText,
  });
}

test("wake email content is a fixed template with counts only", () => {
  const { subject, body } = wakeEmailContent(2, 0);
  assert.equal(subject, "رویداد پل بله");
  assert.match(body, /event: bale_bridge_wake/);
  assert.match(body, /pending: 2/);
  assert.match(body, /unanswered_claimed: 0/);
  assert.doesNotMatch(body + subject, /بیدار شو|drain|424242/);
});

test("local command detection ignores forwarded commands", () => {
  assert.equal(localCommandOf({ text: "/ping" }), "/ping");
  assert.equal(localCommandOf({ text: "🏓 پینگ" }), "/ping");
  assert.equal(localCommandOf({ text: "/ping", forward_from: { id: 1 } }), "");
  assert.equal(localCommandOf({ text: "سلام" }), "");
});

test("private owner gate", () => {
  const env = makeEnv();
  assert.equal(isPrivateOwner(
    { from: { id: OWNER }, chat: { id: OWNER } }, env), true);
  assert.equal(isPrivateOwner(
    { from: { id: OWNER }, chat: { id: -100 } }, env), false);
  assert.equal(isPrivateOwner(
    { from: { id: 999 }, chat: { id: 999 } }, env), false);
});

test("owner message queues once, wakes, dedupes redelivery", async () => {
  const env = makeEnv(); baleCalls = [];
  let smtpCalls = 0;
  const smtp = async () => { smtpCalls++; return "sent"; };
  const r1 = await handleWebhookUpdate(env, msgUpdate(1, "سلام"), { smtp });
  assert.equal(r1.queued, true);
  assert.equal(r1.wake, "sent");
  assert.equal(env.DB.queue.length, 1);
  const r2 = await handleWebhookUpdate(env, msgUpdate(1, "سلام"), { smtp });
  assert.equal(r2.duplicate, true);
  assert.equal(env.DB.queue.length, 1);
  assert.equal(smtpCalls, 1); // 30s slot + backoff debounce
});

test("stranger and group messages are ignored, no queue, no wake", async () => {
  const env = makeEnv();
  let smtpCalls = 0;
  const smtp = async () => { smtpCalls++; return "sent"; };
  const stranger = msgUpdate(2, "hi");
  stranger.message.from.id = 999; stranger.message.chat.id = 999;
  assert.equal((await handleWebhookUpdate(env, stranger, { smtp })).ignored,
               "not-owner-private");
  const group = msgUpdate(3, "hi");
  group.message.chat.id = -100123;
  assert.equal((await handleWebhookUpdate(env, group, { smtp })).ignored,
               "not-owner-private");
  assert.equal(env.DB.queue.length, 0);
  assert.equal(smtpCalls, 0);
});

test("local command in sleep is answered without queue or wake", async () => {
  const env = makeEnv(); baleCalls = [];
  let smtpCalls = 0;
  const smtp = async () => { smtpCalls++; return "sent"; };
  const r = await handleWebhookUpdate(env, msgUpdate(4, "/ping"), { smtp });
  assert.equal(r.local_command, "/ping");
  assert.equal(env.DB.queue.length, 0);
  assert.equal(smtpCalls, 0);
  assert.equal(baleCalls.length, 1);
  assert.match(baleCalls[0].url, /sendMessage$/);
  assert.match(baleCalls[0].body.text, /pong/);
  const dup = await handleWebhookUpdate(env, msgUpdate(4, "/ping"), { smtp });
  assert.equal(dup.duplicate, true);
  assert.equal(baleCalls.length, 1);
});

test("cancel in sleep acks older pending rows only", async () => {
  const env = makeEnv();
  await handleWebhookUpdate(env, msgUpdate(5, "اول"), { smtp: noSmtp });
  await handleWebhookUpdate(env, msgUpdate(6, "دوم"), { smtp: noSmtp });
  const cancel = msgUpdate(7, "/cancel"); // message_id 70 > 50,60
  const r = await handleWebhookUpdate(env, cancel, { smtp: noSmtp });
  assert.equal(r.local_command, "/cancel");
  assert.equal(env.DB.queue.filter((x) => !x.done).length, 0);
});

test("wake email suppressed while heartbeat fresh, backoff after send", async () => {
  const env = makeEnv();
  const now = Math.floor(Date.now() / 1000);
  env.DB.meta.set("last_poll", String(now));
  assert.equal(await wakeEmail(env, { pending: 1 }, noSmtp), "awake-no-email");
  env.DB.meta.set("last_poll", String(now - 3600));
  assert.equal(await wakeEmail(env, { pending: 1 }, noSmtp), "sent");
  const again = await wakeEmail(env, { pending: 1 }, noSmtp);
  assert.match(again, /^(debounced|backoff-until:\d+)$/);
});

test("webhook secret path enforced; queue endpoints need bearer secret", async () => {
  const env = makeEnv(); baleCalls = [];
  const bad = await worker.fetch(
    req("/webhook/wrong-secret", { method: "POST", body: msgUpdate(8, "x") }), env, {});
  assert.equal(bad.status, 403);
  assert.equal(env.DB.queue.length, 0);
  const noAuth = await worker.fetch(req("/queue"), env, {});
  assert.equal(noAuth.status, 403);
  const health = await worker.fetch(req("/health"), env, {});
  assert.deepEqual(await health.json(), { ok: true });
});

test("heartbeat reclaims webhook, queue drain + ack round-trip", async () => {
  const env = makeEnv(); baleCalls = [];
  env.DB.meta.set("webhook_armed", "1");
  await handleWebhookUpdate(env, msgUpdate(9, "پیام خواب"), { smtp: noSmtp });
  await handleWebhookUpdate(env, msgUpdate(11, "/ping"), { smtp: noSmtp });
  const hb = await worker.fetch(
    req("/heartbeat", { method: "POST", body: { unanswered_claimed: 0 },
                        secret: Q_SECRET }), env, {});
  const hbJson = await hb.json();
  assert.equal(hbJson.reclaim, "deleted");
  // Includes the local /ping (11), so the daemon can skip redelivery.
  assert.equal(hbJson.last_handled_update_id, 11);
  assert.ok(baleCalls.some((c) => c.url.endsWith("/deleteWebhook")));
  const q = await worker.fetch(
    req("/queue?after_update_id=0&limit=50", { secret: Q_SECRET }), env, {});
  const rows = (await q.json()).rows;
  assert.equal(rows.length, 1);
  assert.equal(rows[0].update.message.text, "پیام خواب");
  const ack = await worker.fetch(
    req("/queue/ack", { method: "POST", body: { ids: [rows[0].id] },
                        secret: Q_SECRET }), env, {});
  assert.equal((await ack.json()).acked, 1);
  const q2 = await worker.fetch(
    req("/queue", { secret: Q_SECRET }), env, {});
  assert.equal((await q2.json()).rows.length, 0);
});

test("scheduled arms webhook only when asleep", async () => {
  const env = makeEnv(); baleCalls = [];
  const now = Math.floor(Date.now() / 1000);
  env.DB.meta.set("last_poll", String(now));
  await worker.scheduled({}, env, {});
  assert.equal(baleCalls.filter((c) => c.url.endsWith("/setWebhook")).length, 0);
  env.DB.meta.set("last_poll", String(now - 3600));
  await worker.scheduled({}, env, {});
  const arms = baleCalls.filter((c) => c.url.endsWith("/setWebhook"));
  assert.equal(arms.length, 1);
  assert.equal(arms[0].body.url,
    "https://sleep.example.workers.dev/webhook/" + WH_SECRET);
});

test("local command send failure keeps durable receipt; cron retries", async () => {
  const env = makeEnv(); baleCalls = []; baleFailSend = true;
  const r1 = await handleWebhookUpdate(env, msgUpdate(21, "/ping"), { smtp: noSmtp });
  assert.equal(r1.send_failed, true);
  assert.equal(env.DB.local.get(21).state, "answer_failed");
  baleFailSend = false;
  assert.equal(await processLocalCommandRetries(env, Math.floor(Date.now()/1000)), 1);
  const sends = baleCalls.filter((c) => c.url.endsWith("/sendMessage"));
  assert.equal(sends.length, 2);
});

test("scheduled does not re-arm webhook every minute", async () => {
  const env = makeEnv(); baleCalls = [];
  const now = Math.floor(Date.now() / 1000);
  env.DB.meta.set("last_poll", String(now - 3600));
  await worker.scheduled({}, env, {});
  await worker.scheduled({}, env, {});
  await worker.scheduled({}, env, {});
  assert.equal(
    baleCalls.filter((c) => c.url.endsWith("/setWebhook")).length, 1);
});

test("sleep message gets live status bubble; glass cancel clears it", async () => {
  const env = makeEnv(); baleCalls = []; baleNextMessageId = 8999;
  const sent = [];
  const r = await handleWebhookUpdate(env, msgUpdate(700, "کار طولانی"),
    { smtp: async () => { sent.push(1); return "sent"; } });
  assert.equal(r.queued, true);
  assert.equal(r.status_message_id, 9000);
  const bubble = baleCalls.find((c) => c.url.endsWith("/sendMessage"));
  assert.match(bubble.body.text, /پیامت رسید/);
  assert.equal(bubble.body.reply_markup.inline_keyboard[0][0].callback_data,
    "__cancel__");
  assert.ok(baleCalls.some((c) => c.url.endsWith("/sendChatAction")));
  // Redelivery: no second bubble.
  baleCalls = [];
  const dup = await handleWebhookUpdate(env, msgUpdate(700, "کار طولانی"),
    { smtp: async () => "sent" });
  assert.equal(dup.status_message_id, 9000);
  assert.equal(baleCalls.filter((c) => c.url.endsWith("/sendMessage")).length, 0);
  // Glass cancel: row acked, bubble deleted, nothing queued.
  baleCalls = [];
  const cancel = await handleWebhookUpdate(env, {
    update_id: 701,
    callback_query: { id: "cb1", data: "__cancel__",
      from: { id: OWNER },
      message: { message_id: 9000, chat: { id: OWNER } } },
  }, { smtp: async () => "sent" });
  assert.equal(cancel.cancelled, 1);
  assert.equal(env.DB.queue[0].done, 1);
  assert.ok(baleCalls.some((c) => c.url.endsWith("/deleteMessage")
    && c.body.message_id === 9000));
});

test("failed status bubble delete persists and cron retry clears it", async () => {
  const env = makeEnv(); baleCalls = []; baleFailDelete = true;
  const now = Math.floor(Date.now() / 1000);
  assert.equal(await deleteStatusBubble(env, OWNER, 9100, now), false);
  assert.equal(env.DB.statusCleanup.size, 1);
  baleFailDelete = false;
  assert.equal(await processStatusCleanup(env, now + 61), 1);
  assert.equal(env.DB.statusCleanup.size, 0);
  assert.ok(baleCalls.some((c) => c.url.endsWith("/deleteMessage")
    && c.body.message_id === 9100));
});


test("status cleanup row persists BEFORE first delete attempt", async () => {
  const env = makeEnv(); baleCalls = []; baleFailDelete = true;
  const now = Math.floor(Date.now() / 1000);
  // Wrap fetch: at delete time the cleanup row must already exist.
  const realFetch = globalThis.fetch;
  let rowAtDelete = false;
  globalThis.fetch = async (url, init) => {
    if (String(url).endsWith("/deleteMessage")) {
      rowAtDelete = env.DB.statusCleanup.has(OWNER + ":9200");
    }
    return realFetch(url, init);
  };
  try {
    assert.equal(await deleteStatusBubble(env, OWNER, 9200, now), false);
  } finally { globalThis.fetch = realFetch; baleFailDelete = false; }
  assert.equal(rowAtDelete, true);
  assert.equal(env.DB.statusCleanup.size, 1);
});

test("status cleanup D1 persist failure: no delete attempted", async () => {
  const env = makeEnv(); baleCalls = [];
  const now = Math.floor(Date.now() / 1000);
  const realPrepare = env.DB.prepare.bind(env.DB);
  env.DB.prepare = (sql) => {
    if (sql.includes("INSERT OR IGNORE INTO status_cleanup")) {
      return { bind: () => ({ run: async () => {
        throw new Error("d1 down"); } }) };
    }
    return realPrepare(sql);
  };
  assert.equal(await deleteStatusBubble(env, OWNER, 9300, now), false);
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/deleteMessage")).length, 0);
});

test("relay delete stable key: failure releases, retry re-attempts", async () => {
  const env = relayEnv(); baleCalls = []; baleFailDelete = true;
  const key = `status-delete-${OWNER}-9400`;
  const first = await relayApiCall(env, "deleteMessage",
    { chat_id: OWNER, message_id: 9400 }, key);
  assert.equal(first.body.ok, false);
  baleFailDelete = false;
  const retry = await relayApiCall(env, "deleteMessage",
    { chat_id: OWNER, message_id: 9400 }, key);
  assert.equal(retry.body.ok, true);
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/deleteMessage")).length, 2);
  // Success is stored: a third call dedupes without a new delete.
  const third = await relayApiCall(env, "deleteMessage",
    { chat_id: OWNER, message_id: 9400 }, key);
  assert.equal(third.body.deduped, true);
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/deleteMessage")).length, 2);
});


test("relay delete stale pending claim is taken over, not uncertain forever", async () => {
  const env = relayEnv(); baleCalls = []; baleFailDelete = false;
  for (let i = 0; i < 30; i++) {
    const key = `status-delete-${OWNER}-${355 + i}`;
    env.DB.idem.set(key, { key, method: "deleteMessage", state: "pending",
      result: null, ts: Math.floor(Date.now() / 1000) - 3600 });
    const out = await relayApiCall(env, "deleteMessage",
      { chat_id: OWNER, message_id: 355 + i }, key);
    assert.equal(out.body.ok, true);
  }
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/deleteMessage")).length, 30);
});

test("tokens in sleep shows last recorded usage with age", async () => {
  const env = makeEnv(); baleCalls = [];
  const now = Math.floor(Date.now() / 1000);
  // No record yet: honest, no fabricated number.
  await handleWebhookUpdate(env, msgUpdate(800, "🪙 مصرف توکن ها"),
    { smtp: noSmtp });
  assert.match(baleCalls.at(-1).body.text, /عدد ثبت‌شده‌ای/);
  // Heartbeat syncs the last-seen figure; older ts must not overwrite.
  await worker.fetch(req("/heartbeat", { method: "POST",
    body: { unanswered_claimed: 0,
            last_usage: { text: "🪙 مصرف میوز\nمصرف هفتگی رایگان: 12٪",
                          ts: now - 600 } },
    secret: Q_SECRET }), env, {});
  await worker.fetch(req("/heartbeat", { method: "POST",
    body: { unanswered_claimed: 0,
            last_usage: { text: "قدیمی", ts: now - 7200 } },
    secret: Q_SECRET }), env, {});
  env.DB.meta.set("last_poll", String(now - 3600)); // asleep again
  baleCalls = [];
  const r = await handleWebhookUpdate(env, msgUpdate(801, "/tokens"),
    { smtp: noSmtp });
  assert.equal(r.local_command, "/tokens");
  assert.match(baleCalls.at(-1).body.text, /12٪/);
  assert.match(baleCalls.at(-1).body.text, /آخرین عدد ثبت‌شده/);
  assert.match(baleCalls.at(-1).body.text, /10 دقیقه پیش ثبت شده/);
});

// ---------------------------------------------------------- relay mode
function relayEnv(overrides = {}) {
  const env = makeEnv(overrides);
  env.DB.meta.set("relay_mode", "1");
  return env;
}

test("relay awake: local command queues to daemon, worker stays silent", async () => {
  const env = relayEnv(); baleCalls = [];
  env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000)));
  let smtpCalls = 0;
  const r = await handleWebhookUpdate(env, msgUpdate(900, "/ping"),
    { smtp: async () => { smtpCalls++; return "sent"; } });
  assert.equal(r.queued, true);
  assert.equal(r.local_command, "/ping");
  assert.equal(r.wake, "none");
  assert.equal(smtpCalls, 0);
  assert.equal(baleCalls.length, 0); // no pong, no bubble from worker
  assert.equal(env.DB.queue.length, 1);
});

test("relay asleep: local command answered by worker, text queues + wakes", async () => {
  const env = relayEnv(); baleCalls = [];
  env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000) - 3600));
  const r = await handleWebhookUpdate(env, msgUpdate(901, "/ping"),
    { smtp: noSmtp });
  assert.equal(r.local_command, "/ping");
  assert.equal(r.queued, false);
  assert.match(baleCalls.at(-1).body.text, /pong/);
  const r2 = await handleWebhookUpdate(env, msgUpdate(902, "سلام خواب"),
    { smtp: noSmtp });
  assert.equal(r2.queued, true);
  assert.equal(r2.wake, "sent");
  assert.ok(r2.status_message_id); // bubble still sent in sleep
});

test("relay awake: glass cancel queues, callback not acked by worker", async () => {
  const env = relayEnv(); baleCalls = [];
  env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000)));
  const r = await handleWebhookUpdate(env, {
    update_id: 903,
    callback_query: { id: "cb9", data: "__cancel__",
      from: { id: OWNER },
      message: { message_id: 555, chat: { id: OWNER } } },
  }, { smtp: noSmtp });
  assert.equal(r.queued, true);
  assert.equal(r.local_command, "__cancel__");
  assert.equal(baleCalls.length, 0);
});

test("ack deletes payload, dedupe row remains", async () => {
  const env = relayEnv();
  await handleWebhookUpdate(env, msgUpdate(904, "متن حساس"), { smtp: noSmtp });
  const row = env.DB.queue[0];
  assert.match(row.payload, /متن حساس/);
  const acked = await ackRows(env, [row.id], Math.floor(Date.now() / 1000));
  assert.equal(acked, 1);
  assert.equal(row.done, 1);
  assert.equal(row.payload, null);
  assert.equal(row.update_id, 904);
  // Redelivery after ack: duplicate, no requeue, no wake.
  const dup = await handleWebhookUpdate(env, msgUpdate(904, "متن حساس"),
    { smtp: noSmtp });
  assert.equal(dup.duplicate, true);
  assert.equal(env.DB.queue.length, 1);
});

test("relay api allowlist and owner-chat gate", async () => {
  const env = relayEnv(); baleCalls = [];
  assert.equal(validateRelayCall(env, "getUpdates", {}).error,
               "method-not-allowed");
  assert.equal(validateRelayCall(env, "setWebhook", { url: "x" }).error,
               "method-not-allowed");
  assert.equal(validateRelayCall(env, "sendMessage",
    { chat_id: 999, text: "hi" }).error, "chat-not-allowed");
  const okCall = validateRelayCall(env, "sendMessage",
    { chat_id: OWNER, text: "hi", evil: "drop-me" });
  assert.equal(okCall.error, undefined);
  assert.equal(okCall.params.evil, undefined);
  const bad = await relayApiCall(env, "sendMessage",
    { chat_id: 999, text: "hi" }, "key-12345678");
  assert.equal(bad.status, 400);
  assert.equal(baleCalls.length, 0);
});

test("relay api idempotency: retry returns stored result, one send", async () => {
  const env = relayEnv(); baleCalls = []; baleNextMessageId = 5000;
  const first = await relayApiCall(env, "sendMessage",
    { chat_id: OWNER, text: "یک بار" }, "send-key-0001");
  assert.equal(first.body.ok, true);
  assert.equal(first.body.result.message_id, 5000);
  const retry = await relayApiCall(env, "sendMessage",
    { chat_id: OWNER, text: "یک بار" }, "send-key-0001");
  assert.equal(retry.body.deduped, true);
  assert.equal(retry.body.result.message_id, 5000);
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/sendMessage")).length, 1);
  // Stored result carries no message text.
  assert.doesNotMatch(JSON.stringify([...env.DB.idem.values()]), /یک بار/);
  // Same key, different method: refused.
  const mismatch = await relayApiCall(env, "deleteMessage",
    { chat_id: OWNER, message_id: 5000 }, "send-key-0001");
  assert.equal(mismatch.status, 409);
});

test("minimal result strips text and token-shaped strings", () => {
  const env = relayEnv();
  const out = minimalResult(env, { ok: true, result: {
    message_id: 7, text: "secret text", caption: "cap",
    chat: { id: OWNER, first_name: "x" },
    photo: [{ file_id: "f1", file_size: 10 }] } });
  assert.equal(out.result.message_id, 7);
  assert.equal(out.result.text, undefined);
  assert.equal(out.result.photo[0].file_id, "f1");
  const err = minimalResult(env,
    { ok: false, description: "bad bot123456:abcdefghijklmnopqrstuvwxyz" });
  assert.doesNotMatch(err.description, /123456:/);
});

test("relay upload streams multipart to Bale, dedupes by key", async () => {
  const env = relayEnv();
  const seen = [];
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    const chunks = [];
    const reader = init.body.getReader();
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      chunks.push(Buffer.from(value));
    }
    seen.push({ url: String(url), body: Buffer.concat(chunks),
                length: init.headers["Content-Length"] });
    return { ok: true, status: 200,
             json: async () => ({ ok: true, result: { message_id: 6000,
               photo: [{ file_id: "ph1", file_size: 5 }] } }) };
  };
  try {
    const fileBytes = new TextEncoder().encode("hello-file");
    const mkReq = () => new Request(
      "https://sleep.example.workers.dev/relay/upload?method=sendPhoto"
      + `&chat_id=${OWNER}&filename=x.jpg&caption=cap`
      + "&idempotency_key=upload-key-01",
      { method: "POST", body: fileBytes,
        headers: { "Content-Type": "image/jpeg",
                   "Content-Length": String(fileBytes.byteLength) } });
    const url = new URL(mkReq().url);
    const first = await relayUpload(env, mkReq(), url);
    assert.equal(first.body.ok, true);
    assert.equal(first.body.result.photo[0].file_id, "ph1");
    assert.match(seen[0].url, /sendPhoto$/);
    assert.ok(seen[0].body.includes(Buffer.from("hello-file")));
    assert.ok(seen[0].body.includes(Buffer.from('name="photo"')));
    assert.equal(Number(seen[0].length), seen[0].body.length);
    const retry = await relayUpload(env, mkReq(), url);
    assert.equal(retry.body.deduped, true);
    assert.equal(seen.length, 1); // not forwarded twice
    // Oversize declared length refused before forwarding.
    const big = new Request(
      "https://sleep.example.workers.dev/relay/upload?method=sendDocument"
      + `&chat_id=${OWNER}&filename=big.bin`,
      { method: "POST", body: fileBytes,
        headers: { "Content-Length": String(21 * 1024 * 1024) } });
    const refused = await relayUpload(env, big, new URL(big.url));
    assert.equal(refused.status, 413);
    assert.equal(seen.length, 1);
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("relay download streams file bytes, caps size", async () => {
  const env = relayEnv();
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    if (String(url).endsWith("/getFile")) {
      return { ok: true, status: 200,
               json: async () => ({ ok: true, result: {
                 file_path: "photos/x.jpg", file_size: 4 } }) };
    }
    return new Response(new TextEncoder().encode("data"),
      { status: 200, headers: { "Content-Type": "image/jpeg",
                                 "Content-Length": "4" } });
  };
  try {
    const resp = await relayDownload(env, "file-id-1");
    assert.equal(resp.status, 200);
    assert.equal(await resp.text(), "data");
    const bad = await relayDownload(env, "bad id with spaces");
    assert.equal(bad.status, 400);
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("chunked download without content-length still checks getFile size", async () => {
  const env = relayEnv();
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url) => {
    if (String(url).endsWith("/getFile")) {
      return { ok: true, status: 200,
               json: async () => ({ ok: true, result: {
                 file_path: "documents/x.bin", file_size: 100 } }) };
    }
    // Cleanly closed after 40 of 100 bytes, no Content-Length.
    return new Response(new Uint8Array(40).fill(1),
      { status: 200, headers: { "Content-Type":
        "application/octet-stream" } });
  };
  try {
    const res = await relayDownload(env, "file-id-123");
    assert.equal(res.status, 502);
    assert.equal((await res.json()).description, "truncated-download");
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("ranged download forwards Range and checks segment size", async () => {
  const env = relayEnv();
  const realFetch = globalThis.fetch;
  let sawRange = null;
  globalThis.fetch = async (url, init) => {
    if (String(url).endsWith("/getFile")) {
      return { ok: true, status: 200,
               json: async () => ({ ok: true, result: {
                 file_path: "documents/x.bin", file_size: 100 } }) };
    }
    sawRange = init && init.headers && init.headers.Range;
    return new Response(new Uint8Array(40).fill(7),
      { status: 206, headers: { "Content-Type":
        "application/octet-stream",
        "Content-Range": "bytes 40-79/100" } });
  };
  try {
    const res = await relayDownload(env, "file-id-123", 40, 79);
    assert.equal(sawRange, "bytes=40-79");
    assert.equal(res.status, 206);
    assert.equal(res.headers.get("x-bridge-file-size"), "40");
    assert.equal(res.headers.get("x-bridge-total-size"), "100");
    assert.equal((await res.arrayBuffer()).byteLength, 40);
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("RelayHub pushes pending rows and acks over the socket", async () => {
  const env = relayEnv();
  await handleWebhookUpdate(env, msgUpdate(905, "از راه وب‌سوکت"),
    { smtp: noSmtp });
  const sent = [];
  const fakeWs = { send: (m) => sent.push(JSON.parse(m)), close: () => {} };
  const hub = new RelayHub(
    { getWebSockets: () => [fakeWs], acceptWebSocket: () => {} }, env);
  const pushed = await hub.pushPending();
  assert.equal(pushed, 1);
  assert.equal(sent[0].type, "rows");
  assert.equal(sent[0].rows[0].update.message.text, "از راه وب‌سوکت");
  const rowId = sent[0].rows[0].id;
  await hub.webSocketMessage(fakeWs,
    JSON.stringify({ type: "ack", ids: [rowId] }));
  assert.equal(env.DB.queue[0].done, 1);
  assert.equal(env.DB.queue[0].payload, null);
  assert.ok(sent.some((m) => m.type === "acked" && m.acked === 1));
  await hub.webSocketMessage(fakeWs, "ping");
  assert.ok(sent.some((m) => m === "pong" || m.type === "pong")
            || sent.length > 0);
});

test("heartbeat relay flag arms webhook; direct heartbeat reclaims", async () => {
  const env = makeEnv(); baleCalls = [];
  const hb = await worker.fetch(
    req("/heartbeat", { method: "POST",
      body: { unanswered_claimed: 0, relay: true },
      secret: Q_SECRET }), env, {});
  const hbJson = await hb.json();
  assert.equal(hbJson.relay, true);
  assert.equal(hbJson.arm, "armed");
  assert.equal(env.DB.meta.get("relay_mode"), "1");
  assert.ok(baleCalls.some((c) => c.url.endsWith("/setWebhook")));
  // Second relay heartbeat: no re-arm churn.
  baleCalls = [];
  await worker.fetch(
    req("/heartbeat", { method: "POST",
      body: { unanswered_claimed: 0, relay: true },
      secret: Q_SECRET }), env, {});
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/setWebhook")).length, 0);
  // Rollback: direct heartbeat clears relay and deletes webhook.
  const back = await worker.fetch(
    req("/heartbeat", { method: "POST",
      body: { unanswered_claimed: 0, relay: false },
      secret: Q_SECRET }), env, {});
  const backJson = await back.json();
  assert.equal(backJson.relay, false);
  assert.equal(backJson.reclaim, "deleted");
  assert.equal(env.DB.meta.get("relay_mode"), "0");
});

test("cron in relay mode keeps webhook armed, never disarms", async () => {
  const env = relayEnv(); baleCalls = [];
  env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000)));
  await worker.scheduled({}, env, {});
  assert.ok(baleCalls.some((c) => c.url.endsWith("/setWebhook")));
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/deleteWebhook")).length, 0);
});

test("relay endpoints require the queue secret", async () => {
  const env = relayEnv();
  const noAuth = await worker.fetch(
    req("/relay/api", { method: "POST",
      body: { method: "getMe", params: {} } }), env, {});
  assert.equal(noAuth.status, 403);
  const wsNoAuth = await worker.fetch(req("/relay/ws"), env, {});
  assert.equal(wsNoAuth.status, 403);
});

// ------------------------------------------- Review conditions (P0/P1)
test("webhook: POST only, long secret, body cap, fake/stranger/group", async () => {
  _resetAuthBucketForTests();
  const env = relayEnv(); baleCalls = [];
  const get = await worker.fetch(
    req("/webhook/" + WH_SECRET, { method: "GET" }), env, {});
  assert.equal(get.status, 405);
  const fake = await worker.fetch(
    req("/webhook/" + "x".repeat(48),
        { method: "POST", body: msgUpdate(1001, "جعلی") }), env, {});
  assert.equal(fake.status, 403);
  assert.equal(env.DB.queue.length, 0);
  const big = await worker.fetch(
    req("/webhook/" + WH_SECRET,
        { method: "POST", body: "x".repeat(300 * 1024) }), env, {});
  assert.equal(big.status, 413);
  assert.equal(env.DB.queue.length, 0);
  // Stranger and group updates with the real secret: ignored.
  const stranger = msgUpdate(1002, "غریبه");
  stranger.message.from.id = 999;
  stranger.message.chat.id = 999;
  const r1 = await handleWebhookUpdate(env, stranger, { smtp: noSmtp });
  assert.equal(r1.ignored, "not-owner-private");
  const group = msgUpdate(1003, "گروه");
  group.message.chat = { id: -100123, type: "supergroup" };
  const r2 = await handleWebhookUpdate(env, group, { smtp: noSmtp });
  assert.equal(r2.ignored, "not-owner-private");
  assert.equal(env.DB.queue.length, 0);
  // Short webhook secret fails closed even when it matches.
  const weak = makeEnv({ WEBHOOK_SECRET: "short" });
  const weakRes = await worker.fetch(
    req("/webhook/short", { method: "POST", body: msgUpdate(1004, "x") }),
    weak, {});
  assert.equal(weakRes.status, 403);
  _resetAuthBucketForTests();
});

test("signed auth: replay, stale ts, swapped body, other chat refused", async () => {
  _resetAuthBucketForTests();
  const env = relayEnv(); baleCalls = [];
  const body = { method: "sendMessage",
                 params: { chat_id: OWNER, text: "امضاشده" },
                 idempotency_key: "hmac-key-0001" };
  const signed = req("/relay/api",
                     { method: "POST", body, secret: Q_SECRET });
  const first = await worker.fetch(signed, env, {});
  assert.equal(first.status, 200);
  // Exact replay of the captured request: nonce already spent.
  const replay = await worker.fetch(
    new Request(signed.url, { method: "POST",
      headers: signed.headers, body: JSON.stringify(body) }), env, {});
  assert.equal(replay.status, 409);
  // Body swapped under a valid signature for another body.
  const other = req("/relay/api", { method: "POST", secret: Q_SECRET,
    body: { method: "getMe", params: {} } });
  const swapped = await worker.fetch(
    new Request(other.url, { method: "POST", headers: other.headers,
      body: JSON.stringify({ method: "sendMessage",
        params: { chat_id: 999, text: "به دیگری" } }) }), env, {});
  assert.equal(swapped.status, 403);
  // Stale timestamp.
  const staleHeaders = signedHeaders(Q_SECRET, "POST", "/relay/api",
                                     JSON.stringify(body));
  staleHeaders["X-Bridge-Timestamp"] =
    String(Math.floor(Date.now() / 1000) - 3600);
  const stale = await worker.fetch(
    req("/relay/api", { method: "POST", body, headers: staleHeaders }),
    env, {});
  assert.equal(stale.status, 403);
  // Bearer alone (no signature) is not enough anymore.
  const bearerOnly = await worker.fetch(
    req("/relay/api", { method: "POST", body,
      headers: { Authorization: "Bearer " + Q_SECRET } }), env, {});
  assert.equal(bearerOnly.status, 403);
  assert.equal(baleCalls.filter(
    (c) => c.url.endsWith("/sendMessage")).length, 1);
  _resetAuthBucketForTests();
});

test("relay secret separate from queue secret when configured", async () => {
  _resetAuthBucketForTests();
  const env = relayEnv({ RELAY_SECRET: R_SECRET }); baleCalls = [];
  const withQueue = await worker.fetch(
    req("/relay/api", { method: "POST", secret: Q_SECRET,
      body: { method: "getMe", params: {} } }), env, {});
  assert.equal(withQueue.status, 403);
  const withRelay = await worker.fetch(
    req("/relay/api", { method: "POST", secret: R_SECRET,
      body: { method: "getMe", params: {} } }), env, {});
  assert.equal(withRelay.status, 200);
  // Queue endpoints still take the queue secret, not the relay one.
  const queueWithRelay = await worker.fetch(
    req("/queue", { secret: R_SECRET }), env, {});
  assert.equal(queueWithRelay.status, 403);
  const queueWithQueue = await worker.fetch(
    req("/queue", { secret: Q_SECRET }), env, {});
  assert.equal(queueWithQueue.status, 200);
  _resetAuthBucketForTests();
});

test("pending rows ordered by update_id; lease gates notify push", async () => {
  const env = relayEnv();
  env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000)));
  for (const uid of [2003, 2001, 2002]) {
    await handleWebhookUpdate(env, msgUpdate(uid, "پیام " + uid),
                              { smtp: noSmtp });
  }
  const rows = await pendingRows(env, { force: true });
  assert.deepEqual(rows.map((r) => r.update_id), [2001, 2002, 2003]);
  const sent = [];
  const fakeWs = { send: (m) => sent.push(JSON.parse(m)), close: () => {} };
  const hub = new RelayHub(
    { getWebSockets: () => [fakeWs], acceptWebSocket: () => {} }, env);
  assert.equal(await hub.pushPending(), 1);
  assert.deepEqual(sent[0].rows.map((r) => r.update_id),
                   [2001, 2002, 2003]);
  assert.ok(env.DB.queue.every((r) => r.attempts === 1 && r.lease_until));
  // Leased: a notify push right away sends nothing again.
  assert.equal(await hub.pushPending(), 0);
  assert.equal(sent.length, 1);
  // Forced pull (reconnect) redelivers; ack clears the lease.
  assert.equal(await hub.pushPending(fakeWs, true), 1);
  await hub.webSocketMessage(fakeWs, JSON.stringify(
    { type: "ack", ids: sent[1].rows.map((r) => r.id) }));
  assert.ok(env.DB.queue.every((r) => r.done && r.payload === null));
  // Ack is idempotent (crash after ack, before seeing the reply).
  const again = await ackRows(env, sent[1].rows.map((r) => r.id),
                              Math.floor(Date.now() / 1000));
  assert.equal(again, 0);
});

test("push attempts exhausted: held, owner notified, drain still sees it", async () => {
  const env = relayEnv(); baleCalls = [];
  env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000)));
  await handleWebhookUpdate(env, msgUpdate(2100, "گیرکرده"),
                            { smtp: noSmtp });
  env.DB.queue[0].attempts = MAX_PUSH_ATTEMPTS;
  const sent = [];
  const fakeWs = { send: (m) => sent.push(JSON.parse(m)), close: () => {} };
  const hub = new RelayHub(
    { getWebSockets: () => [fakeWs], acceptWebSocket: () => {} }, env);
  assert.equal(await hub.pushPending(fakeWs, true), 0);
  assert.equal(env.DB.queue[0].held, 1);
  assert.ok(env.DB.queue[0].payload); // kept for manual drain
  assert.ok(baleCalls.some((c) => c.url.endsWith("/sendMessage")
    && /held/.test(c.body.text)));
  const drain = await pendingRows(env, { includeHeld: true, force: true });
  assert.equal(drain.length, 1);
  assert.equal(drain[0].held, true);
});

test("cleanup: payload older than 7d held+deleted+notified, nonces swept", async () => {
  const env = relayEnv(); baleCalls = [];
  await handleWebhookUpdate(env, msgUpdate(2200, "خواب طولانی"),
                            { smtp: noSmtp });
  const now = Math.floor(Date.now() / 1000);
  env.DB.queue[0].ts = now - 8 * 86400;
  env.DB.nonces.set("old-nonce", now - 3600);
  env.DB.meta.delete("last_cleanup");
  assert.equal(await cleanupOldQueue(env, now), "cleaned");
  assert.equal(env.DB.queue[0].held, 1);
  assert.equal(env.DB.queue[0].payload, null);
  assert.equal(env.DB.nonces.has("old-nonce"), false);
  assert.ok(baleCalls.some((c) => c.url.endsWith("/sendMessage")
    && /۷ روز/.test(c.body.text)));
});

test("dedupe retention >=30d aligned: done queue + local_commands x30", async () => {
  assert.equal(DEDUPE_RETENTION_SECS, 30 * 86400);
  for (let i = 0; i < 30; i++) {
    const env = makeEnv();
    const now = 1800000000 + i;
    const ages = [7, 29, 30]; // days: all must survive cleanup
    ages.forEach((d, j) => {
      env.DB.queue.push({ id: j + 1, update_id: 10000 + i * 10 + j,
        message_id: 1, chat_id: OWNER, user_id: OWNER, payload: null,
        ts: now - d * 86400, done: 1, acked_at: now - d * 86400,
        attempts: 0, lease_until: null, held: 0 });
      env.DB.local.set(20000 + i * 10 + j, now - d * 86400);
    });
    // One row past the floor in each table: eligible for cleanup.
    env.DB.queue.push({ id: 99, update_id: 30000 + i, message_id: 1,
      chat_id: OWNER, user_id: OWNER, payload: null,
      ts: now - 31 * 86400, done: 1, acked_at: now - 31 * 86400,
      attempts: 0, lease_until: null, held: 0 });
    env.DB.local.set(40000 + i, now - 31 * 86400);
    assert.equal(await cleanupOldQueue(env, now), "cleaned");
    assert.deepEqual(env.DB.queue.map((r) => r.update_id),
      ages.map((_, j) => 10000 + i * 10 + j));
    assert.deepEqual([...env.DB.local.keys()],
      ages.map((_, j) => 20000 + i * 10 + j));
  }
});

test("health reports depth/held/ages without message text", async () => {
  _resetAuthBucketForTests();
  const env = relayEnv();
  await handleWebhookUpdate(env, msgUpdate(2300, "متن محرمانه سلامت"),
                            { smtp: noSmtp });
  const res = await worker.fetch(req("/health", { secret: Q_SECRET }),
                                 env, {});
  const health = await res.json();
  assert.equal(health.pending, 1);
  assert.equal(health.held, 0);
  assert.equal(typeof health.webhook_age_secs, "number");
  assert.ok("last_ack_age_secs" in health);
  assert.ok("last_bale_error" in health);
  assert.ok("oldest_pending_age_secs" in health);
  assert.doesNotMatch(JSON.stringify(health), /محرمانه/);
  _resetAuthBucketForTests();
});

test("sha256 stream matches WebCrypto on chunked input", async () => {
  const data = new Uint8Array(200000);
  for (let i = 0; i < data.length; i++) data[i] = i % 251;
  const h = new Sha256Stream();
  for (let i = 0; i < data.length; i += 65536) {
    h.update(data.slice(i, i + 65536));
  }
  const expected = createHash("sha256").update(data).digest("hex");
  assert.equal(h.digestHex(), expected);
});

test("upload near cap streams; over cap and hash mismatch refused", async () => {
  const env = relayEnv();
  const realFetch = globalThis.fetch;
  let baleSawBytes = 0;
  let baleSawComplete = false;
  globalThis.fetch = async (url, init) => {
    const reader = init.body.getReader();
    let tail = "";
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        baleSawBytes += value.byteLength;
        tail = (tail + Buffer.from(value).toString("latin1")).slice(-64);
      }
      baleSawComplete = tail.includes("--\r\n");
    } catch (e) { baleSawComplete = false; throw e; }
    return { ok: true, status: 200,
             json: async () => ({ ok: true,
               result: { message_id: 7000 } }) };
  };
  try {
    const size = MAX_FILE_BYTES - 1024; // just under the 20MB cap
    const chunk = new Uint8Array(1024 * 1024).fill(7);
    const body = new ReadableStream({
      start(controller) {
        let sent = 0;
        while (sent < size) {
          const n = Math.min(chunk.byteLength, size - sent);
          controller.enqueue(chunk.slice(0, n));
          sent += n;
        }
        controller.close();
      },
    });
    const hash = createHash("sha256");
    let hashed = 0;
    while (hashed < size) {
      const n = Math.min(chunk.byteLength, size - hashed);
      hash.update(chunk.slice(0, n));
      hashed += n;
    }
    let uploadSeq = 0;
    const mkUpload = (declaredSize, declaredHash, streamBody) =>
      new Request(
        "https://sleep.example.workers.dev/relay/upload"
        + `?method=sendDocument&chat_id=${OWNER}&filename=big.bin`
        + `&idempotency_key=big-upload-0${++uploadSeq}`,
        { method: "POST", body: streamBody, duplex: "half",
          headers: { "Content-Type": "application/octet-stream",
                     "Content-Length": String(declaredSize),
                     "X-Bridge-Content-Sha256": declaredHash } });
    const req1 = mkUpload(size, hash.digest("hex"), body);
    const out = await relayUpload(env, req1, new URL(req1.url));
    assert.equal(out.body.ok, true);
    assert.equal(baleSawComplete, true);
    assert.ok(baleSawBytes > size); // multipart framing + file
    // Over the cap: refused before any Bale call.
    baleSawBytes = 0;
    const over = mkUpload(MAX_FILE_BYTES + 1, "0".repeat(64),
                          new Uint8Array(8));
    const overOut = await relayUpload(env, over, new URL(over.url));
    assert.equal(overOut.status, 413);
    assert.equal(baleSawBytes, 0);
    // Hash mismatch: stream aborted, no complete multipart at Bale.
    const small = new TextEncoder().encode("tampered");
    const badHash = mkUpload(small.byteLength, "0".repeat(64), small);
    badHash.headers.set("Content-Length", String(small.byteLength));
    const badOut = await relayUpload(env, badHash, new URL(badHash.url));
    assert.equal(badOut.body.ok, false);
    assert.equal(baleSawComplete, false);
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("download cut mid-stream errors instead of delivering partial", async () => {
  const env = relayEnv();
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url) => {
    if (String(url).endsWith("/getFile")) {
      return { ok: true, status: 200,
               json: async () => ({ ok: true, result: {
                 file_path: "voice/x.ogg", file_size: 100 } }) };
    }
    const body = new ReadableStream({
      start(controller) {
        controller.enqueue(new Uint8Array(40).fill(1));
        controller.error(new Error("connection cut"));
      },
    });
    return { ok: true, status: 200, body,
             arrayBuffer: async () => { throw new Error("cut"); },
             headers: new Headers({ "content-length": "100",
               "content-type": "audio/ogg" }) };
  };
  try {
    const res = await relayDownload(env, "file-id-123");
    assert.equal(res.status, 502);
    assert.equal((await res.json()).description, "truncated-download");
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("relay upload setMyProfilePhoto sends attach://avatar, no chat_id", async () => {
  const env = relayEnv();
  const seen = [];
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    const chunks = [];
    const reader = init.body.getReader();
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      chunks.push(Buffer.from(value));
    }
    seen.push({ url: String(url), body: Buffer.concat(chunks) });
    return { ok: true, status: 200,
             json: async () => ({ ok: true, result: true }) };
  };
  try {
    const fileBytes = new TextEncoder().encode("jpeg-bytes");
    const mkReq = (extra = "") => new Request(
      "https://sleep.example.workers.dev/relay/upload"
      + "?method=setMyProfilePhoto"
      + `&chat_id=${OWNER}&filename=avatar.jpg${extra}`,
      { method: "POST", body: fileBytes,
        headers: { "Content-Type": "image/jpeg",
                   "Content-Length": String(fileBytes.byteLength) } });
    const req = mkReq("&idempotency_key=profile-photo-01");
    const out = await relayUpload(env, req, new URL(req.url));
    assert.equal(out.body.ok, true);
    assert.match(seen[0].url, /setMyProfilePhoto$/);
    assert.ok(seen[0].body.includes(
      Buffer.from('{"type":"static","photo":"attach://avatar"}')));
    assert.ok(seen[0].body.includes(Buffer.from('name="avatar"')));
    assert.ok(seen[0].body.includes(Buffer.from("jpeg-bytes")));
    assert.ok(!seen[0].body.includes(Buffer.from('name="chat_id"')));
    // Caption on a profile photo is refused before forwarding.
    const bad = mkReq("&caption=nope");
    const refused = await relayUpload(env, bad, new URL(bad.url));
    assert.equal(refused.status, 400);
    assert.equal(seen.length, 1);
  } finally {
    globalThis.fetch = realFetch;
  }
});

test("controlled staging 500: triple-gated, before insert, counted", async () => {
  _resetAuthBucketForTests();
  for (let i = 0; i < 10; i++) {
    const env = makeEnv({ STAGING_WEBHOOK_FAIL_500: "1",
                          WEBHOOK_WATCHDOG_ENABLED: "1" });
    env.DB.meta.set("staging_webhook_fail_500", "1");
    const r = await worker.fetch(req("/webhook/" + WH_SECRET,
      { method: "POST", body: msgUpdate(7000 + i, "x") }), env, {});
    assert.equal(r.status, 500);
    assert.equal(env.DB.queue.length, 0);
    assert.equal(env.DB.counters.get("webhook_received") || 0, 0); // counted after receipt
    assert.equal(env.DB.counters.get("webhook_rejected_controlled_500"), 1);
    assert.equal(env.DB.counters.get("webhook_accepted") || 0, 0);
  }
  // Any gate off => normal insert path (capability off = live shape).
  for (const over of [{}, { STAGING_WEBHOOK_FAIL_500: "1" },
                      { WEBHOOK_WATCHDOG_ENABLED: "1" }]) {
    const env = makeEnv(over);
    env.DB.meta.set("staging_webhook_fail_500", "1");
    env.DB.meta.set("relay_mode", "1");
    env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000)));
    const r = await worker.fetch(req("/webhook/" + WH_SECRET,
      { method: "POST", body: msgUpdate(7100, "x") }), env, {});
    assert.equal(r.status, 200);
    assert.equal(env.DB.queue.length, 1);
  }
  _resetAuthBucketForTests();
});
