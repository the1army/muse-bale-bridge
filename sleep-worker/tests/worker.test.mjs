// Offline tests for the Bale sleep wake-up worker.
// Fake D1 (pattern-matched SQL), mocked fetch (Bale API) and SMTP.
// Run: node --test sleep-worker/tests/worker.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import worker, {
  _resetSchemaForTests, handleWebhookUpdate, wakeEmail,
  wakeEmailContent, localCommandOf, isPrivateOwner,
} from "../worker.js";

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
    this.queue = []; this.meta = new Map(); this.local = new Set(); this.nextId = 1;
  }
  prepare(sql) { return new FakeStmt(this, sql); }
  exec(sql, a) {
    const done = (changes = 0, rows = []) => ({ meta: { changes }, rows });
    if (sql.startsWith("CREATE TABLE")) return done();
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
      if (this.meta.has("last_wake")) return done(0);
      this.meta.set("last_wake", String(a[0])); return done(1);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO queue")) {
      if (this.queue.some((r) => r.update_id === a[0])) return done(0);
      this.queue.push({ id: this.nextId++, update_id: a[0], message_id: a[1],
        chat_id: a[2], user_id: a[3], payload: a[4], ts: a[5], done: 0, acked_at: null });
      return done(1);
    }
    if (sql.startsWith("INSERT OR IGNORE INTO local_commands")) {
      if (this.local.has(a[0])) return done(0);
      this.local.add(a[0]); return done(1);
    }
    if (sql === "SELECT COUNT(*) AS c FROM queue WHERE done=0") {
      return done(0, [{ c: this.queue.filter((r) => !r.done).length }]);
    }
    if (sql.startsWith("SELECT id,update_id,payload,ts FROM queue")) {
      return done(0, this.queue.filter((r) => !r.done && r.id > a[0])
        .slice(0, a[1]).map(({ id, update_id, payload, ts }) =>
          ({ id, update_id, payload, ts })));
    }
    if (sql.startsWith("UPDATE queue SET done=1, acked_at=? WHERE id=?")) {
      const r = this.queue.find((x) => x.id === a[1] && !x.done);
      if (!r) return done(0);
      r.done = 1; r.acked_at = a[0]; return done(1);
    }
    if (sql.startsWith("UPDATE queue SET done=1, acked_at=? WHERE done=0 AND chat_id=?")) {
      let n = 0;
      for (const r of this.queue) {
        if (!r.done && r.chat_id === a[1] && r.message_id < a[2]) {
          r.done = 1; r.acked_at = a[0]; n++;
        }
      }
      return done(n);
    }
    if (sql.startsWith("DELETE FROM queue")) {
      const before = this.queue.length;
      this.queue = this.queue.filter(
        (r) => !(r.done && r.acked_at !== null && r.acked_at < a[0]));
      return done(before - this.queue.length);
    }
    if (sql.startsWith("DELETE FROM local_commands WHERE update_id=?")) {
      return done(this.local.delete(a[0]) ? 1 : 0);
    }
    if (sql.startsWith("DELETE FROM local_commands")) return done(0);
    if (sql.startsWith("SELECT MAX(u) AS m FROM")) {
      const ids = [...this.queue.map((r) => r.update_id), ...this.local];
      return done(0, [{ m: ids.length ? Math.max(...ids) : null }]);
    }
    throw new Error("unhandled SQL in fake: " + sql);
  }
}

function makeEnv(overrides = {}) {
  _resetSchemaForTests();
  return {
    DB: new FakeDB(),
    BOT_TOKEN: "123456:TESTTOKEN-abcdefghijklmnopqrstuvwxyz",
    MAIL_APP_PASSWORD: "app-password-test",
    WEBHOOK_SECRET: "wh-secret-test",
    QUEUE_SECRET: "q-secret-test",
    ALLOWED_USER_ID: String(OWNER),
    WAKE_EMAIL: "agent@muse.ai",
    FROM_EMAIL: "owner@example.com",
    WORKER_URL: "https://sleep.example.workers.dev",
    ...overrides,
  };
}

let baleCalls = [];
let baleFailSend = false;
globalThis.fetch = async (url, init) => {
  baleCalls.push({ url: String(url), body: JSON.parse(init.body || "{}") });
  if (baleFailSend && String(url).endsWith("/sendMessage")) {
    return { ok: false, status: 500,
             json: async () => ({ ok: false, description: "boom" }) };
  }
  return { ok: true, status: 200,
           json: async () => ({ ok: true, result: { url: "https://sleep.example.workers.dev/webhook/wh-secret-test" } }) };
};

function msgUpdate(updateId, text, extra = {}) {
  return { update_id: updateId, message: {
    message_id: updateId * 10, date: 1798620000, text,
    from: { id: OWNER, username: "owner" },
    chat: { id: OWNER, type: "private" }, ...extra } };
}
const noSmtp = async () => "sent";
function req(path, { method = "GET", body, secret } = {}) {
  return new Request("https://sleep.example.workers.dev" + path, {
    method,
    headers: secret ? { Authorization: "Bearer " + secret } : {},
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

test("wake email content is a fixed template with counts only", () => {
  const { subject, body } = wakeEmailContent(2, 0);
  assert.match(subject, /بله/);
  assert.match(body, /pending ابری: 2/);
  assert.doesNotMatch(body, /424242/);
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
                        secret: "q-secret-test" }), env, {});
  const hbJson = await hb.json();
  assert.equal(hbJson.reclaim, "deleted");
  // Includes the local /ping (11), so the daemon can skip redelivery.
  assert.equal(hbJson.last_handled_update_id, 11);
  assert.ok(baleCalls.some((c) => c.url.endsWith("/deleteWebhook")));
  const q = await worker.fetch(
    req("/queue?after_id=0&limit=50", { secret: "q-secret-test" }), env, {});
  const rows = (await q.json()).rows;
  assert.equal(rows.length, 1);
  assert.equal(rows[0].update.message.text, "پیام خواب");
  const ack = await worker.fetch(
    req("/queue/ack", { method: "POST", body: { ids: [rows[0].id] },
                        secret: "q-secret-test" }), env, {});
  assert.equal((await ack.json()).acked, 1);
  const q2 = await worker.fetch(
    req("/queue", { secret: "q-secret-test" }), env, {});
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
    "https://sleep.example.workers.dev/webhook/wh-secret-test");
});

test("local command send failure un-marks handled; redelivery retries", async () => {
  const env = makeEnv(); baleCalls = []; baleFailSend = true;
  const r1 = await handleWebhookUpdate(env, msgUpdate(21, "/ping"), { smtp: noSmtp });
  assert.equal(r1.send_failed, true);
  assert.equal(env.DB.local.has(21), false);
  baleFailSend = false;
  const r2 = await handleWebhookUpdate(env, msgUpdate(21, "/ping"), { smtp: noSmtp });
  assert.equal(r2.local_command, "/ping");
  assert.equal(r2.duplicate, undefined);
  assert.equal(env.DB.local.has(21), true);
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
