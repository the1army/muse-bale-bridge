// Gap-triggered getUpdates recovery + owner code registry +
// tracked visible receipts. Every scenario x30, numeric checks.
import test from "node:test";
import assert from "node:assert/strict";
import { _resetSchemaForTests, durableWebhook, handleWebhookUpdate,
         recoverGap, gapRecoveryHealth, gapRecoveryEnabled,
         ownerCodeOf, InboxHub, processOwnerCodePending,
         processBubbleRetries, ackRows } from "../worker.js";
import { readCounters } from "../watchdog.js";

const OWNER = 424242;
const N = 30;
let checks = 0;
const eq = (a, b, m) => { checks++; assert.equal(a, b, m); };
const ok = (v, m) => { checks++; assert.ok(v, m); };

class FakeDB {
  constructor() {
    this.queue = []; this.meta = new Map(); this.local = new Map();
    this.counters = new Map(); this.codes = new Map();
    this.receipts = new Map(); this.nextId = 1;
    this.failQueueFor = new Set(); this.statusCleanup = new Map();
    this.failGapState = false; this.delayQueueInsert = null;
  }
  prepare(sql) {
    const db = this;
    return { args: [], bind(...a) { this.args = a; return this; },
      async run() { const q = sql.replace(/\s+/g, " ").trim();
        if (db.delayQueueInsert
            && q.startsWith("INSERT OR IGNORE INTO queue")) {
          const d = db.delayQueueInsert; db.delayQueueInsert = null;
          await d;
        }
        return db.exec(q, this.args); },
      async first() { const r = db.exec(sql.replace(/\s+/g, " ").trim(), this.args);
                      return r.rows[0] || null; },
      async all() { const r = db.exec(sql.replace(/\s+/g, " ").trim(), this.args);
                    return { results: r.rows }; } };
  }
  exec(sql, a) {
    const done = (changes = 0, rows = []) => ({ meta: { changes }, rows });
    if (sql.startsWith("CREATE TABLE") || sql.startsWith("ALTER TABLE")) return done();
    if (sql.startsWith("INSERT OR IGNORE INTO watchdog_state")) return done(1);
    if (sql.startsWith("INSERT INTO obs_counters")) {
      this.counters.set(a[0], (this.counters.get(a[0]) || 0) + a[1]);
      return done(1); }
    if (sql.startsWith("SELECT name,value FROM obs_counters"))
      return done(0, [...this.counters].map(([name, value]) => ({ name, value })));
    if (sql === "SELECT v FROM meta WHERE k='gap_state'") {
      if (this.failGapState) throw new Error("d1-gap-down");
      return done(0, this.meta.has("gap_state")
        ? [{ v: this.meta.get("gap_state") }] : []); }
    if (sql.startsWith("INSERT OR IGNORE INTO meta(k,v) VALUES('gap_state'")) {
      if (this.failGapState) throw new Error("d1-gap-down");
      if (this.meta.has("gap_state")) return done(0);
      this.meta.set("gap_state", String(a[0])); return done(1); }
    if (sql.startsWith("UPDATE meta SET v=? WHERE k='gap_state' AND v=?")) {
      if (this.failGapState) throw new Error("d1-gap-down");
      if (this.meta.get("gap_state") !== a[1]) return done(0);
      this.meta.set("gap_state", String(a[0])); return done(1); }
    if (sql === "SELECT v FROM meta WHERE k=?")
      return done(0, this.meta.has(a[0]) ? [{ v: this.meta.get(a[0]) }] : []);
    if (sql.startsWith("INSERT OR IGNORE INTO meta(k,v) VALUES(?,?)")) {
      if (this.meta.has(a[0])) return done(0);
      this.meta.set(a[0], String(a[1])); return done(1); }
    if (sql.startsWith("UPDATE meta SET v=? WHERE k=? AND v=?")) {
      if (this.meta.get(a[1]) !== String(a[2])) return done(0);
      this.meta.set(a[1], String(a[0])); return done(1); }
    if (sql.startsWith("INSERT INTO meta")) { this.meta.set(a[0], String(a[1])); return done(1); }
    if (sql === "DELETE FROM meta WHERE k=?") return done(this.meta.delete(a[0]) ? 1 : 0);
    if (sql.startsWith("SELECT MAX(u) AS m FROM")) {
      const ids = [...this.queue.map((r) => r.update_id), ...this.local.keys()];
      return done(0, [{ m: ids.length ? Math.max(...ids) : null }]); }
    if (sql.startsWith("INSERT OR IGNORE INTO queue")) {
      if (this.failQueueFor.has(a[0])) throw new Error("d1-down");
      if (this.queue.some((r) => r.update_id === a[0])) return done(0);
      this.queue.push({ id: this.nextId++, update_id: a[0], message_id: a[1],
        chat_id: a[2], user_id: a[3], payload: a[4], ts: a[5], done: 0,
        status_message_id: null });
      return done(1); }
    if (sql.startsWith("SELECT done,status_message_id")) {
      const r = this.queue.find((x) => x.update_id === a[0]);
      return done(0, r ? [{ done: r.done,
        status_message_id: r.status_message_id,
        bubble_claim: r.bubble_claim ?? null,
        bubble_claim_until: r.bubble_claim_until ?? null }] : []); }
    if (sql.startsWith("UPDATE queue SET bubble_claim=?, bubble_claim_until=?")) {
      const r = this.queue.find((x) => x.update_id === a[2] && !x.done
        && (x.status_message_id ?? null) === null
        && (!x.bubble_claim || (x.bubble_claim_until || 0) <= a[3]));
      if (!r) return done(0);
      r.bubble_claim = a[0]; r.bubble_claim_until = a[1]; return done(1); }
    if (sql.startsWith("UPDATE queue SET status_message_id=?, bubble_claim=NULL")) {
      const r = this.queue.find((x) => x.update_id === a[1]
        && x.bubble_claim === a[2]);
      if (!r) return done(0);
      r.status_message_id = a[0]; r.bubble_claim = null;
      r.bubble_claim_until = null; return done(1); }
    if (sql.startsWith("UPDATE queue SET bubble_claim=NULL")) {
      const r = this.queue.find((x) => x.update_id === a[0]
        && x.bubble_claim === a[1]);
      if (!r) return done(0);
      r.bubble_claim = null; r.bubble_claim_until = null; return done(1); }
    if (sql.startsWith("SELECT q.update_id,q.chat_id,q.payload FROM queue q")) {
      const rows = this.queue.filter((x) => !x.done
        && (x.status_message_id ?? null) === null && x.payload
        && (!x.bubble_claim || (x.bubble_claim_until || 0) <= a[0])
        && this.receipts.has(x.update_id)
        && ["failed", "bubble_claim_pending", "fallback_inbox"]
             .includes(this.receipts.get(x.update_id).state))
        .map((x) => ({ update_id: x.update_id, chat_id: x.chat_id,
                       payload: x.payload }));
      return done(0, rows); }
    if (sql.startsWith("SELECT update_id FROM queue WHERE done=0")) {
      return done(0, this.queue.filter((x) => !x.done
        && x.chat_id === a[0] && x.message_id < a[1])
        .map((x) => ({ update_id: x.update_id }))); }
    if (sql.startsWith("SELECT payload FROM queue")) {
      const r = this.queue.find((x) => x.update_id === a[0]);
      return done(0, r ? [{ payload: r.payload }] : []); }
    if (sql.startsWith("UPDATE queue SET status_message_id=?")) {
      const r = this.queue.find((x) => x.update_id === a[1]
        && (x.status_message_id ?? null) === null);
      if (!r) return done(0);
      r.status_message_id = a[0]; return done(1); }
    if (sql.includes("update_id<>?")) {
      const r = this.queue.filter((x) => !x.done && x.chat_id === a[0]
        && x.update_id !== a[1] && (x.status_message_id ?? null) !== null)
        .sort((x,y)=>x.update_id-y.update_id)[0];
      return done(0, r ? [{ status_message_id: r.status_message_id }] : []); }
    if (sql.startsWith("SELECT status_message_id FROM queue"))
      return done(0, this.queue.filter((r) => !r.done && r.chat_id === a[0]
        && r.message_id < a[1] && r.status_message_id !== null)
        .map((r) => ({ status_message_id: r.status_message_id })));
    if (sql.startsWith("UPDATE queue SET done=1, acked_at=?, payload=NULL WHERE done=0")) {
      let n = 0;
      for (const r of this.queue)
        if (!r.done && r.chat_id === a[1] && r.message_id < a[2]) {
          r.done = 1; r.payload = null; n++; }
      return done(n); }
    if (sql.startsWith("UPDATE queue SET done=1, acked_at=?, payload=NULL, lease_until=NULL WHERE id=?")) {
      const r = this.queue.find((x) => x.id === a[1] && !x.done);
      if (!r) return done(0);
      r.done = 1; r.payload = null; return done(1); }
    if (sql === "SELECT COUNT(*) AS c FROM queue WHERE done=0")
      return done(0, [{ c: this.queue.filter((r) => !r.done).length }]);
    if (sql.startsWith("INSERT OR IGNORE INTO local_commands")) {
      if (this.local.has(a[0])) return done(0);
      this.local.set(a[0], { ts: a[1], state: a[2] ?? null,
        payload: a[3] ?? null, attempts: 0 });
      return done(1); }
    if (sql.startsWith("SELECT update_id,payload,attempts,ts FROM local_commands")) {
      return done(0, [...this.local]
        .filter(([, v]) => v.state === "code_pending" && v.payload)
        .map(([update_id, v]) => ({ update_id, payload: v.payload,
          attempts: v.attempts, ts: v.ts }))); }
    if (sql.startsWith("UPDATE local_commands SET state='answer_failed'")) {
      const r = this.local.get(a[1]);
      if (r) { r.state = "answer_failed"; r.payload = a[0]; r.attempts++; }
      return done(r ? 1 : 0); }
    if (sql.startsWith("SELECT update_id,payload,attempts FROM local_commands"))
      return done(0, [...this.local].filter(([, v]) => v.state === "answer_failed")
        .map(([update_id, v]) => ({ update_id, payload: v.payload, attempts: v.attempts })));
    if (sql.startsWith("SELECT update_id FROM queue WHERE update_id>=?")) {
      const ids = new Set([
        ...this.queue.filter((x) => x.update_id >= a[0]
          && x.update_id <= a[1]).map((x) => x.update_id),
        ...[...this.local.keys()].filter((id) => id >= a[2]
          && id <= a[3])]);
      return done(0, [...ids].map((update_id) => ({ update_id }))); }
    if (sql.startsWith("UPDATE local_commands SET state='answered'")) {
      const r = this.local.get(a[0]);
      if (r) { r.state = "answered"; r.payload = null; }
      return done(r ? 1 : 0); }
    if (sql.startsWith("UPDATE local_commands SET state='dead_letter'")) {
      const r = this.local.get(a[0]);
      if (r) r.state = "dead_letter";
      return done(r ? 1 : 0); }
    if (sql.startsWith("UPDATE local_commands SET attempts=")) {
      const r = this.local.get(a[0]);
      if (r) r.attempts++;
      return done(r ? 1 : 0); }
    if (sql.startsWith("UPDATE local_commands")) return done(1);
    if (sql.startsWith("INSERT OR IGNORE INTO owner_codes")) {
      if (this.codes.has(a[0])) return done(0);
      this.codes.set(a[0], { code: a[0], content_hash: a[1],
        first_update_id: a[2], state: a[3], ts: a[4],
        receipt_message_id: null, receipt_at: null });
      return done(1); }
    if (sql.startsWith("SELECT content_hash,first_update_id,state,ts FROM owner_codes")) {
      const r = this.codes.get(a[0]); return done(0, r ? [r] : []); }
    if (sql.startsWith("SELECT COUNT(*) AS c FROM owner_codes"))
      return done(0, [{ c: this.codes.size }]);
    if (sql.startsWith("UPDATE owner_codes SET state=? WHERE code=?")) {
      const r = this.codes.get(a[1]);
      if (r && r.first_update_id === a[2] && r.state === "claimed") {
        r.state = a[0]; return done(1); }
      return done(0); }
    if (sql.startsWith("UPDATE owner_codes SET state='done'")) {
      let n = 0;
      const uids = this.queue.filter((x) => a.includes(x.id))
        .map((x) => x.update_id);
      for (const r of this.codes.values())
        if (["claimed", "queued"].includes(r.state)
            && uids.includes(r.first_update_id)) {
          r.state = "done"; n++; }
      return done(n); }
    if (sql.startsWith("DELETE FROM owner_codes WHERE state IN")) {
      let n = 0;
      for (const [k, r] of [...this.codes])
        if (["claimed", "queued"].includes(r.state)
            && a.includes(r.first_update_id)) {
          this.codes.delete(k); n++; }
      return done(n); }
    if (sql.startsWith("UPDATE owner_codes SET state='queued'")) {
      const r = this.codes.get(a[2]);
      if (r && r.first_update_id === a[3] && r.state === "claimed") {
        r.state = "queued"; r.receipt_message_id = a[0]; r.receipt_at = a[1];
        return done(1); }
      return done(0); }
    if (sql.startsWith("DELETE FROM owner_codes WHERE code=?")) {
      const r = this.codes.get(a[0]);
      if (r && r.first_update_id === a[1] && r.state === "claimed"
          && (a.length < 3 || r.ts === a[2])) {
        this.codes.delete(a[0]); return done(1); }
      return done(0); }
    if (sql.startsWith("INSERT INTO visible_receipts")) {
      const prev = this.receipts.get(a[0]);
      this.receipts.set(a[0], { update_id: a[0], chat_id: a[1],
        kind: prev && prev.receipt_message_id && !a[4] ? prev.kind : a[2],
        state: prev && prev.receipt_message_id && !a[4] ? prev.state : a[3],
        receipt_message_id: a[4] ?? (prev ? prev.receipt_message_id : null),
        receipt_at: a[5] ?? (prev ? prev.receipt_at : null), ts: a[6] });
      return done(1); }
    if (sql.startsWith("SELECT state,COUNT(*) AS c FROM visible_receipts")) {
      const by = {};
      for (const r of this.receipts.values()) by[r.state] = (by[r.state] || 0) + 1;
      return done(0, Object.entries(by).map(([state, c]) => ({ state, c }))); }
    if (sql.startsWith("INSERT OR IGNORE INTO status_cleanup")) {
      const k = a[0] + ":" + a[1];
      if (this.statusCleanup.has(k)) return done(0);
      this.statusCleanup.set(k, { chat_id: a[0], message_id: a[1] });
      return done(1); }
    if (sql.startsWith("DELETE FROM status_cleanup"))
      return done(this.statusCleanup.delete(a[0] + ":" + a[1]) ? 1 : 0);
    throw new Error("unhandled fake SQL: " + sql);
  }
}

let baleCalls = [];
let getUpdatesImpl = async () => ({ ok: true, result: [] });
let failSend = false;
let sendDelay = null;
let nextMid = 9000;
globalThis.fetch = async (url, init) => {
  const method = String(url).split("/").pop();
  const params = JSON.parse(init.body || "{}");
  baleCalls.push({ method, params });
  if (method === "getUpdates") {
    const out = await getUpdatesImpl(params);
    return { ok: true, status: 200, json: async () => out };
  }
  if (sendDelay && method === "sendMessage") await sendDelay;
  if (failSend && method === "sendMessage")
    return { ok: false, status: 500,
             json: async () => ({ ok: false, description: "boom" }) };
  return { ok: true, status: 200,
           json: async () => ({ ok: true, result: { message_id: nextMid++ } }) };
};
const noSmtp = async () => "sent";
function makeEnv(over = {}) {
  _resetSchemaForTests();
  baleCalls = []; failSend = false; sendDelay = null;
  getUpdatesImpl = async () => ({ ok: true, result: [] });
  const env = { DB: new FakeDB(), BOT_TOKEN: "t",
    ALLOWED_USER_ID: String(OWNER),
    WORKER_URL: "https://staging.example.workers.dev",
    WEBHOOK_SECRET: "w".repeat(40),
    STAGING_WEBHOOK_FAIL_500: "1", WEBHOOK_WATCHDOG_ENABLED: "1",
    GAP_RECOVERY_ENABLED: "1", OWNER_CODE_ENABLED: "1",
    VISIBLE_RECEIPTS_ENABLED: "1",
    ...over };
  env.DB.meta.set("relay_mode", "0");
  env.DB.meta.set("staging_gap_recovery", "1");
  return env;
}
const upd = (id, text) => ({ update_id: id, message: {
  message_id: id * 10, date: 1798850000, text,
  from: { id: OWNER }, chat: { id: OWNER, type: "private" } } });
const sends = () => baleCalls.filter((c) => c.method === "sendMessage");
const seedLastSeen = (env, n) => env.DB.meta.set("gap_state",
  JSON.stringify({ v: 1, last_seen: n, pending: null, cursor: null,
    lease_owner: null, lease_until: 0, lease_gen: 0,
    last_result: null }));
const gapState = (env) => JSON.parse(env.DB.meta.get("gap_state"));
const guCalls = () => baleCalls.filter((c) => c.method === "getUpdates");

test("gap recovery success: bounded from gap start, dedupe, receipts x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    getUpdatesImpl = async (p) => {
      eq(p.offset, 101); eq(p.limit, 2);
      return { ok: true, result: [upd(101, "گمشده یک"), upd(102, "گمشده دو")] };
    };
    const r = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r.queued, true); eq(r.gap.start, 101); eq(r.gap.end, 102);
    eq(r.gap_recovery, "complete"); eq(r.gap_recovered, 2);
    eq(env.DB.queue.map((x) => x.update_id).sort((a, b) => a - b).join(","),
       "101,102,103");
    eq(gapState(env).pending, null);
    eq(gapState(env).cursor, 103);
    eq(gapState(env).last_seen, 103);
    eq(env.DB.receipts.get(101).kind, "recovered_bubble");
    eq(env.DB.receipts.get(101).state, "sent");
    ok(env.DB.receipts.get(101).receipt_message_id > 0);
    ok(env.DB.receipts.get(101).receipt_at > 0);
    eq(env.DB.receipts.get(103).kind, "bubble");
    const c = await readCounters(env);
    eq(c.gap_detected, 1); eq(c.gap_missing_ids, 2);
    eq(c.gap_recovered_updates, 2); eq(c.gap_getupdates_calls, 1);
    eq(guCalls().length, 1);
  }
});

test("gates separate: GAP gate own, staging capability irrelevant x30", async () => {
  // GAP on + meta on, staging capability AND watchdog OFF: works.
  for (let i = 0; i < N; i++) {
    const env = makeEnv({ STAGING_WEBHOOK_FAIL_500: "0",
                          WEBHOOK_WATCHDOG_ENABLED: "0" });
    seedLastSeen(env, 100);
    eq(await gapRecoveryEnabled(env), true);
    getUpdatesImpl = async () => ({ ok: true,
      result: [upd(101, "الف"), upd(102, "ب")] });
    const r = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r.gap_recovery, "complete"); eq(r.gap_recovered, 2);
  }
  // GAP off (live default) + meta on + staging on: never enables.
  // GAP on + meta off: never enables.
  for (const over of [{ GAP_RECOVERY_ENABLED: "0" }, {}]) {
    for (let i = 0; i < N; i++) {
      const env = makeEnv(over);
      if (!Object.keys(over).length) env.DB.meta.set("staging_gap_recovery", "0");
      seedLastSeen(env, 100);
      eq(await gapRecoveryEnabled(env), false);
      const r = await durableWebhook(env, upd(110, "سلام"), { smtp: noSmtp });
      eq(r.queued, true); eq(r.gap, undefined);
      eq(guCalls().length, 0);
      eq(gapState(env).pending, null);
      eq(gapState(env).last_seen, 100); // untouched while gated off
    }
  }
});

test("owner-code/receipt gates off (live default): no suppression/rows x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv({ OWNER_CODE_ENABLED: "0",
                          VISIBLE_RECEIPTS_ENABLED: "0",
                          GAP_RECOVERY_ENABLED: "0" });
    const a = await durableWebhook(env, upd(200, "کد F-135 انجام"),
                                   { smtp: noSmtp });
    const b = await durableWebhook(env, upd(201, "کد F-135 انجام"),
                                   { smtp: noSmtp });
    eq(a.queued, true); eq(b.queued, true); // duplicate NOT suppressed
    eq(a.owner_code, undefined); eq(b.owner_code, undefined);
    eq(env.DB.codes.size, 0);
    eq(env.DB.receipts.size, 0); // no receipt rows while gated off
    eq(a.receipt.recorded, false); eq(a.receipt.gated, true);
    eq(sends().length, 1); // shared bubble even with gates off
    eq(env.DB.queue[0].status_message_id,
       env.DB.queue[1].status_message_id);
    eq(env.DB.queue.length, 2);
  }
});

test("gap recovery bounded: 250-gap stops at 100 updates/3 batches x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    getUpdatesImpl = async (p) => ({ ok: true, result:
      Array.from({ length: p.limit }, (_, k) => upd(p.offset + k, "x")) });
    const r = await durableWebhook(env, upd(351, "تازه"), { smtp: noSmtp });
    eq(r.gap_recovery, "retry");
    eq(guCalls().length, 2); // 50+50 = cap, third batch not needed
    ok(guCalls().every((c) => c.params.limit <= 50));
    eq(env.DB.queue.length, 101); // 100 recovered + current
    eq(gapState(env).cursor, 201);
    const gap = gapState(env).pending;
    eq(gap.start, 101); eq(gap.end, 350); eq(gap.attempts, 0);
    ok(gap.next_try > 0);
  }
});

test("cursor never advances past a failed durable receipt x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv(); env.INBOX_HUB = null;
    seedLastSeen(env, 100);
    env.DB.failQueueFor.add(101);
    getUpdatesImpl = async () => ({ ok: true,
      result: [upd(101, "الف"), upd(102, "ب")] });
    const r = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r.queued, true); eq(r.gap_recovery, "retry");
    eq(gapState(env).cursor, 101); // not past 101
    eq(env.DB.queue.some((x) => x.update_id === 102), false);
    const c = await readCounters(env);
    eq(c.gap_receipt_failed, 1);
    // heal + force: recovery completes from the same cursor
    env.DB.failQueueFor.clear();
    const r2 = await recoverGap(env, { force: true, smtp: noSmtp });
    eq(r2.result, "complete"); eq(r2.recovered, 2);
    eq(env.DB.queue.map((x) => x.update_id).sort((a, b) => a - b).join(","),
       "101,102,103");
  }
});

test("empty getUpdates: bounded retries then unrecovered + alert x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    const r = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r.gap_recovery, "retry");
    eq((await recoverGap(env, { force: true, smtp: noSmtp })).result, "retry");
    const last = await recoverGap(env, { force: true, smtp: noSmtp });
    eq(last.result, "unrecovered"); eq(last.unrecovered, 2);
    eq(last.attempts, 3);
    eq(gapState(env).pending, null);
    eq(guCalls().length, 3);
    const c = await readCounters(env);
    eq(c.gap_recovery_unrecovered, 1); eq(c.gap_unrecovered_ids, 2);
    ok(sends().some((c2) => String(c2.params.text).includes("بازیابی نشد")));
  }
});

test("recovered duplicates dedupe, no second bubble x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    for (const id of [101, 102])
      env.DB.queue.push({ id, update_id: id, message_id: id * 10,
        chat_id: OWNER, user_id: OWNER, payload: "{}", ts: 1, done: 0,
        status_message_id: 555 });
    getUpdatesImpl = async () => ({ ok: true,
      result: [upd(101, "الف"), upd(102, "ب")] });
    const before = sends().length;
    const r = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r.gap_recovery, "complete"); eq(r.gap_recovered, 0);
    eq(env.DB.queue.length, 3);
    eq(sends().length - before, 0); // current joins shared bubble 555
    eq(env.DB.queue[2].status_message_id, 555);
    const c = await readCounters(env);
    eq(c.gap_recovery_complete, 1);
  }
});

test("owner code: first wins, duplicate/conflict explicit, normal preserved x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const a = await durableWebhook(env, upd(200, "کد F-135 انجام بده"),
                                   { smtp: noSmtp });
    eq(a.queued, true); eq(a.owner_code.state, "first");
    eq(a.receipt.state, "sent");
    eq(env.DB.codes.get("F-135").state, "queued");
    ok(env.DB.codes.get("F-135").receipt_message_id > 0);
    const b = await durableWebhook(env, upd(201, "کد F-135 انجام بده"),
                                   { smtp: noSmtp });
    eq(b.queued, false); eq(b.owner_code.state, "duplicate");
    eq(b.receipt.kind, "owner_code_duplicate");
    eq(b.receipt.state, "notice_sent");
    const b2 = await durableWebhook(env, upd(202, "تکرار: کد F-135 انجام بده"),
                                    { smtp: noSmtp });
    eq(b2.owner_code.state, "duplicate"); eq(b2.queued, false);
    const d = await durableWebhook(env, upd(203, "کد F-135 کار دیگر"),
                                   { smtp: noSmtp });
    eq(d.queued, false); eq(d.owner_code.state, "conflict");
    eq(d.receipt.kind, "owner_code_conflict");
    ok(sends().some((c) => String(c.params.text).includes("متن دیگری")));
    eq(env.DB.queue.length, 1); // exactly one effect queued
    // normal + digitless "code" prose: never registered, always queue
    for (const [id, text] of [[204, "سلام"], [205, "سلام"],
                              [206, "code review please"],
                              [207, "code review please"]]) {
      const r = await durableWebhook(env, upd(id, text), { smtp: noSmtp });
      eq(r.queued, true); eq(r.owner_code, undefined);
    }
    eq(env.DB.queue.length, 5);
    eq(env.DB.codes.size, 1);
    const c = await readCounters(env);
    eq(c.owner_code_first, 1); eq(c.owner_code_duplicate, 2);
    eq(c.owner_code_conflict, 1);
  }
});

test("owner code parse: variants, Persian digits, forwarded/digitless null", () => {
  for (let i = 0; i < N; i++) {
    eq(ownerCodeOf(upd(1, "کد F-135 بکن").message).code, "F-135");
    eq(ownerCodeOf(upd(1, "code f-135 do it").message).code, "F-135");
    eq(ownerCodeOf(upd(1, "#a17 do it").message).code, "A17");
    eq(ownerCodeOf(upd(1, "کد F-۱۳۵ بکن").message).code, "F-135");
    eq(ownerCodeOf(upd(1, "code review").message), null);
    eq(ownerCodeOf(upd(1, "سلام دنیا").message), null);
    const fwd = upd(1, "کد F-135 بکن"); fwd.message.forward_from = { id: 1 };
    eq(ownerCodeOf(fwd.message), null);
    eq(ownerCodeOf(upd(1, "کد F-135 انجام بده").message).content, "انجام بده");
  }
});

test("visible receipt paths: bubble/local/cancel/edit/daemon-queued x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const a = await durableWebhook(env, upd(300, "سلام"), { smtp: noSmtp });
    eq(a.receipt.kind, "bubble"); eq(a.receipt.state, "sent");
    ok(a.receipt.receipt_message_id > 0); ok(a.receipt.receipt_at > 0);
    eq(env.DB.receipts.get(300).receipt_message_id,
       a.receipt.receipt_message_id);
    const p = await durableWebhook(env, upd(301, "/ping"), { smtp: noSmtp });
    eq(p.local_command, "/ping"); eq(p.receipt.kind, "local_command");
    eq(p.receipt.state, "answered");
    ok(p.receipt.receipt_message_id > 0);
    const cancel = { update_id: 302, callback_query: { id: "cb1",
      from: { id: OWNER }, data: "__cancel__",
      message: { message_id: 9999, chat: { id: OWNER, type: "private" } } } };
    const cx = await durableWebhook(env, cancel, { smtp: noSmtp });
    eq(cx.local_command, "__cancel__");
    eq(cx.receipt.kind, "cancel");
    ok(["notice_sent", "callback_answered"].includes(cx.receipt.state));
    const edit = { update_id: 303, edited_message: {
      message_id: 3000, text: "ویرایش", from: { id: OWNER },
      chat: { id: OWNER, type: "private" } } };
    const e = await durableWebhook(env, edit, { smtp: noSmtp });
    eq(e.receipt.state, "edit_original_bubble");
    // relay awake queued local command: explicit daemon_queued fallback
    env.DB.meta.set("relay_mode", "1");
    env.DB.meta.set("last_poll", String(Math.floor(Date.now() / 1000)));
    const q = await durableWebhook(env, upd(304, "/ping"), { smtp: noSmtp });
    eq(q.local_command, "/ping"); eq(q.queued, true);
    eq(q.receipt.state, "daemon_queued");
    eq(env.DB.receipts.get(304).state, "daemon_queued");
  }
});

test("bubble failure recorded failed; redelivery retries to sent x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    failSend = true;
    const a = await durableWebhook(env, upd(400, "سلام"), { smtp: noSmtp });
    eq(a.queued, true); eq(a.receipt.state, "failed");
    eq(env.DB.receipts.get(400).state, "failed");
    const c1 = await readCounters(env);
    eq(c1.visible_receipt_failed, 1);
    failSend = false;
    const b = await durableWebhook(env, upd(400, "سلام"), { smtp: noSmtp });
    eq(b.duplicate, true); eq(b.receipt.state, "sent");
    ok(b.receipt.receipt_message_id > 0);
    eq(env.DB.receipts.get(400).state, "sent");
    eq(env.DB.queue.length, 1);
  }
});

test("recovered local command answered with recovered receipt x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    getUpdatesImpl = async () => ({ ok: true, result: [upd(101, "/ping")] });
    const r = await durableWebhook(env, upd(102, "تازه"), { smtp: noSmtp });
    eq(r.gap_recovery, "complete");
    eq(env.DB.local.has(101), true);
    eq(env.DB.queue.some((x) => x.update_id === 101), false);
    eq(env.DB.receipts.get(101).kind, "recovered_local_command");
    eq(env.DB.receipts.get(101).state, "answered");
  }
});

test("synthetic suppressed: zero Bale sends, receipt + code recorded x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const opts = { source: "synthetic", suppressVisible: true,
                   smtp: async () => "synthetic-no-wake" };
    const a = await durableWebhook(env, upd(500, "کد F-135 تست"), opts);
    eq(a.queued, true); eq(a.receipt.state, "synthetic_suppressed");
    eq(sends().length, 0);
    const b = await durableWebhook(env, upd(501, "کد F-135 تست"), opts);
    eq(b.queued, false); eq(b.owner_code.state, "duplicate");
    eq(b.receipt.state, "synthetic_suppressed");
    eq(sends().length, 0);
    eq(env.DB.queue.length, 1);
  }
});

class FakeSql {
  constructor() { this.rows = []; }
  exec(sql, ...a) {
    sql = sql.replace(/\s+/g, " ").trim();
    const out = (rows, rowsWritten = 0) => Object.assign(rows, { rowsWritten });
    if (sql.startsWith("CREATE TABLE")) return out([]);
    if (sql.startsWith("SELECT hash,state FROM receipts"))
      return out(this.rows.filter((r) => r.key === a[0]));
    if (sql.startsWith("SELECT COUNT(*) AS c FROM receipts WHERE state IN"))
      return out([{ c: this.rows.filter(
        (r) => ["inbox", "quarantine"].includes(r.state)).length }]);
    if (sql.startsWith("INSERT INTO receipts")) {
      this.rows.push({ key: a[0], update_id: a[1], hash: a[2],
        payload: a[3], state: a[4], attempts: 0, next_try: a[5],
        created: a[6], updated: a[7] });
      return out([], 1); }
    if (sql.startsWith("SELECT COUNT(*) AS c, MIN(created) AS m FROM receipts")) {
      const r = this.rows.filter((x) => x.state === a[0]);
      return out([{ c: r.length, m: r.length ? Math.min(...r.map((x) => x.created)) : null }]); }
    if (sql.startsWith("SELECT MIN(next_try) AS m FROM receipts")) {
      const r = this.rows.filter((x) => x.state === "inbox");
      return out([{ m: r.length ? Math.min(...r.map((x) => x.next_try)) : null }]); }
    if (sql.startsWith("SELECT key,update_id,hash,payload,attempts,created FROM receipts"))
      return out(this.rows.filter((r) => r.state === "inbox" && r.next_try <= a[0]));
    if (sql.startsWith("UPDATE receipts SET state='moved'")) {
      const r = this.rows.find((x) => x.key === a[1]);
      if (r) { r.state = "moved"; r.payload = null; r.updated = a[0]; }
      return out([], r ? 1 : 0); }
    if (sql.startsWith("DELETE FROM receipts")) return out([], 0);
    if (sql.startsWith("UPDATE receipts SET payload=NULL")) return out([], 0);
    throw new Error("unhandled fake receipts SQL: " + sql);
  }
}

test("inbox fallback explicit receipt; mover sends+records bubble x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const sql = new FakeSql();
    const hub = new InboxHub({ storage: { sql, setAlarm: async () => {} } }, env);
    env.INBOX_HUB = { idFromName: () => "main",
      get: () => ({ fetch: (u, init) => hub.fetch(new Request(u, init)) }) };
    env.DB.failQueueFor.add(600);
    const a = await durableWebhook(env, upd(600, "سلام"), { smtp: noSmtp });
    eq(a.fallback_inbox, true);
    eq(a.receipt.state, "fallback_inbox");
    eq(env.DB.queue.length, 0);
    env.DB.failQueueFor.clear();
    await hub.alarm();
    eq(env.DB.queue.length, 1);
    ok(env.DB.queue[0].status_message_id > 0);
    eq(env.DB.receipts.get(600).kind, "inbox_moved_bubble");
    eq(env.DB.receipts.get(600).state, "sent");
    ok(env.DB.receipts.get(600).receipt_message_id > 0);
  }
});

test("owner code rolled back when both receipts fail; resend queues x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv(); env.INBOX_HUB = null;
    env.DB.failQueueFor.add(700);
    await assert.rejects(
      () => durableWebhook(env, upd(700, "کد F-135 بکن"), { smtp: noSmtp }));
    checks++;
    eq(env.DB.codes.size, 0);
    const c = await readCounters(env);
    eq(c.owner_code_rolled_back, 1);
    env.DB.failQueueFor.clear();
    const r = await durableWebhook(env, upd(701, "کد F-135 بکن"),
                                   { smtp: noSmtp });
    eq(r.queued, true); eq(r.owner_code.state, "first");
  }
});

test("waitUntil scheduling + last_seen seeding + health shape x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    env.DB.queue.push({ id: 1, update_id: 100, message_id: 1000,
      chat_id: OWNER, user_id: OWNER, payload: "{}", ts: 1, done: 0,
      status_message_id: 555 });
    getUpdatesImpl = async () => ({ ok: true,
      result: [upd(101, "الف"), upd(102, "ب")] });
    let scheduled = null;
    const ctx = { waitUntil: (p) => { scheduled = p; } };
    const r = await durableWebhook(env, upd(103, "تازه"),
                                   { smtp: noSmtp, ctx });
    eq(r.gap.start, 101); eq(r.gap_recovery, "scheduled");
    ok(scheduled);
    await scheduled;
    eq(env.DB.queue.length, 4);
    const h = await gapRecoveryHealth(env);
    eq(h.enabled, true); eq(h.last_seen_update_id, 103);
    eq(h.pending_gap, null); eq(h.owner_codes, 0);
    ok(h.visible_receipts.sent >= 3);
    // consecutive + older duplicate: no new gap, no getUpdates
    const before = guCalls().length;
    await durableWebhook(env, upd(104, "بعدی"), { smtp: noSmtp });
    await durableWebhook(env, upd(104, "بعدی"), { smtp: noSmtp });
    eq(guCalls().length, before);
  }
});

test("noncontiguous batch: cursor never jumps missing, exact accounting x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    // 101 missing at Bale, 102+103 present: receipt present, cursor
    // stays on 101, gap does not close complete.
    getUpdatesImpl = async () => ({ ok: true,
      result: [upd(102, "ب"), upd(103, "ج")] });
    const r = await durableWebhook(env, upd(104, "تازه"), { smtp: noSmtp });
    eq(r.gap.start, 101); eq(r.gap.end, 103);
    eq(r.gap_recovery, "retry"); eq(r.gap_recovered, 2);
    eq(gapState(env).cursor, 101);
    eq(JSON.stringify(gapState(env).pending.accounted), "[[102,103]]");
    eq(env.DB.queue.map((x) => x.update_id).sort((a, b) => a - b).join(","),
       "102,103,104");
    // The progress run burned no attempt. Retries keep returning
    // accounted duplicates; attempts burn, then exactly 1
    // unrecovered. 2 recovered + 1 = gap size 3.
    eq(gapState(env).pending.attempts, 0);
    eq((await recoverGap(env, { force: true, smtp: noSmtp })).result,
       "retry");
    eq(gapState(env).cursor, 101);
    eq((await recoverGap(env, { force: true, smtp: noSmtp })).result,
       "retry");
    const last = await recoverGap(env, { force: true, smtp: noSmtp });
    eq(last.result, "unrecovered"); eq(last.unrecovered, 1);
    eq(last.attempts, 3);
    eq(gapState(env).pending, null);
    const c = await readCounters(env);
    eq(c.gap_recovered_updates, 2);
    eq(c.gap_unrecovered_ids, 1);
    eq(c.gap_missing_ids, 3);
    eq(c.gap_recovered_updates + c.gap_unrecovered_ids,
       c.gap_missing_ids);
  }
});

test("beyond-gap-only batch never receipts beyond or closes gap x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    getUpdatesImpl = async () => ({ ok: true, result: [upd(104, "تازه")] });
    const r = await durableWebhook(env, upd(104, "تازه"), { smtp: noSmtp });
    eq(r.gap_recovery, "retry");
    eq(gapState(env).cursor, 101);
    eq(env.DB.queue.length, 1); // only the webhook 104, no re-receipt
    eq((await recoverGap(env, { force: true, smtp: noSmtp })).failure,
       "beyond-gap-only");
    const last = await recoverGap(env, { force: true, smtp: noSmtp });
    eq(last.result, "unrecovered"); eq(last.unrecovered, 3);
    const c = await readCounters(env);
    eq(c.gap_unrecovered_ids, 3);
    eq(c.gap_recovered_updates || 0, 0);
  }
});

test("out-of-order + in-batch duplicates sorted/deduped x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    getUpdatesImpl = async () => ({ ok: true,
      result: [upd(103, "ج"), upd(101, "الف"), upd(102, "ب"),
               upd(102, "ب")] });
    const r = await durableWebhook(env, upd(104, "تازه"), { smtp: noSmtp });
    eq(r.gap_recovery, "complete"); eq(r.gap_recovered, 3);
    eq(env.DB.queue.length, 4);
    eq(gapState(env).pending, null);
  }
});

test("detect failure does not advance last_seen; next update re-detects x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    env.DB.failGapState = true;
    const r = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r.queued, true); eq(r.gap_detect_failed, true);
    eq(gapState(env).last_seen, 100); // not advanced past the gap
    env.DB.failGapState = false;
    getUpdatesImpl = async () => ({ ok: true,
      result: [upd(101, "الف"), upd(102, "ب"), upd(103, "تازه")] });
    const r2 = await durableWebhook(env, upd(104, "بعدی"), { smtp: noSmtp });
    eq(r2.gap.start, 101); eq(r2.gap.end, 103);
    eq(r2.gap_recovery, "complete");
    eq(env.DB.queue.map((x) => x.update_id).sort((a, b) => a - b).join(","),
       "101,102,103,104"); // 103 deduped, not double-queued
    const c = await readCounters(env);
    eq(c.gap_detect_failed, 1);
    eq(c.gap_missing_ids, 2); // 103 was receipted, never missing
    eq(c.gap_recovered_updates, 2);
    eq(c.gap_duplicate_updates, 1);
  }
});

test("concurrent recoverGap: one lease holder, one busy, one getUpdates x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    // Detect + schedule via a failing first recovery is complex;
    // seed pending directly through detection with empty recovery.
    const r0 = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r0.gap_recovery, "retry");
    let release;
    const barrier = new Promise((res) => { release = res; });
    let guStarted = 0;
    getUpdatesImpl = async () => {
      guStarted++;
      await barrier;
      return { ok: true, result: [upd(101, "الف"), upd(102, "ب")] };
    };
    const p1 = recoverGap(env, { force: true, smtp: noSmtp });
    const p2 = recoverGap(env, { force: true, smtp: noSmtp });
    // let both reach their decision points
    await new Promise((res) => setTimeout(res, 20));
    release();
    const [a, b] = await Promise.all([p1, p2]);
    const results = [a.result, b.result].sort().join(",");
    eq(results, "busy,complete");
    eq(guStarted, 1); // exactly one holder called getUpdates
    eq(env.DB.queue.map((x) => x.update_id).sort((x, y) => x - y).join(","),
       "101,102,103");
    eq(gapState(env).pending, null);
    ok(gapState(env).lease_gen >= 2);
  }
});

test("concurrent detect merges one gap, exact missing count x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    getUpdatesImpl = async (p) => ({ ok: true, result:
      [101, 102, 103].filter((id) => id >= p.offset)
        .slice(0, p.limit).map((id) => upd(id, "x" + id)) });
    const [a, b] = await Promise.all([
      durableWebhook(env, upd(104, "الف"), { smtp: noSmtp }),
      durableWebhook(env, upd(105, "ب"), { smtp: noSmtp }),
    ]);
    ok(a.queued && b.queued);
    eq(env.DB.queue.map((x) => x.update_id).sort((x, y) => x - y).join(","),
       "101,102,103,104,105");
    eq(gapState(env).pending, null);
    eq(gapState(env).last_seen, 105);
    const c = await readCounters(env);
    eq(c.gap_missing_ids, 3); // 101-103 exactly once, no double count
    eq(c.gap_recovered_updates, 3);
  }
});

test("concurrent same update: exactly one bubble sent x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    let release;
    sendDelay = new Promise((res) => { release = res; });
    const p1 = durableWebhook(env, upd(400, "سلام"), { smtp: noSmtp });
    const p2 = durableWebhook(env, upd(400, "سلام"), { smtp: noSmtp });
    await new Promise((res) => setTimeout(res, 20));
    release();
    const [a, b] = await Promise.all([p1, p2]);
    eq(sends().length, 1); // one bubble despite the race
    eq(env.DB.queue.length, 1);
    ok(env.DB.queue[0].status_message_id > 0);
    const states = [a.receipt.state, b.receipt.state].sort().join(",");
    eq(states, "bubble_claim_pending,sent");
    eq(env.DB.receipts.get(400).state, "sent"); // winner row wins
    ok(env.DB.receipts.get(400).receipt_message_id > 0);
  }
});

test("bubble failed then cron retry claims and sends x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    failSend = true;
    const a = await durableWebhook(env, upd(401, "سلام"), { smtp: noSmtp });
    eq(a.receipt.state, "failed");
    eq(env.DB.queue[0].bubble_claim ?? null, null); // claim released
    failSend = false;
    const now = Math.floor(Date.now() / 1000);
    eq(await processBubbleRetries(env, now), 1);
    eq(env.DB.receipts.get(401).state, "sent");
    ok(env.DB.queue[0].status_message_id > 0);
    eq(await processBubbleRetries(env, now), 0); // no second bubble
  }
});

test("regex anchored: prose mentions never register, caption/edit rules x30", async () => {
  for (let i = 0; i < N; i++) {
    for (const text of ["decode F-135 please", "barcode F-135",
                        "کدخدا F-135 آمد", "لطفاً کد F-135 را بفرست",
                        "see https://x.test/#F-135", "code review F-135",
                        "کد F-135انجام", "my code is F-135"]) {
      eq(ownerCodeOf(upd(1, text).message), null, text);
    }
    eq(ownerCodeOf(upd(1, "کد: F-135 انجام").message).code, "F-135");
    eq(ownerCodeOf(upd(1, "  code F-135 do").message).code, "F-135");
    eq(ownerCodeOf(upd(1, "تکرار: #F-135 انجام").message).code, "F-135");
    eq(ownerCodeOf(upd(1, "کد F-135، انجام").message).content, "، انجام");
    // caption-coded media registers; media identity in hash input
    const photo = (uid, uniq) => ({ update_id: uid, message: {
      message_id: uid * 10, caption: "کد F-200 عکس را بفرست",
      photo: [{ file_id: "f" + uid, file_unique_id: uniq }],
      from: { id: OWNER }, chat: { id: OWNER, type: "private" } } });
    eq(ownerCodeOf(photo(1, "u1").message).code, "F-200");
    ok(ownerCodeOf(photo(1, "u1").message).hashInput.includes("media:u1"));
    const env = makeEnv();
    const a = await durableWebhook(env, photo(500, "u1"), { smtp: noSmtp });
    eq(a.queued, true); eq(a.owner_code.state, "first");
    const b = await durableWebhook(env, photo(501, "u1"), { smtp: noSmtp });
    eq(b.queued, false); eq(b.owner_code.state, "duplicate");
    const c = await durableWebhook(env, photo(502, "u2"), { smtp: noSmtp });
    eq(c.queued, false); eq(c.owner_code.state, "conflict"); // diff file
    // edited coded message: never claims, queues as edit, explicit row
    const edit = { update_id: 503, edited_message: {
      message_id: 5000, text: "کد F-300 ویرایش شد",
      from: { id: OWNER }, chat: { id: OWNER, type: "private" } } };
    const e = await durableWebhook(env, edit, { smtp: noSmtp });
    eq(e.queued, true); eq(e.owner_code, undefined);
    eq(e.receipt.state, "edit_original_bubble");
    eq(env.DB.codes.has("F-300"), false);
  }
});

test("concurrent code claim: repeat held pending, cron resolves duplicate x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    let release;
    env.DB.delayQueueInsert = new Promise((res) => { release = res; });
    const p1 = durableWebhook(env, upd(600, "کد F-135 انجام"),
                              { smtp: noSmtp });
    // first claim lands, queue insert held; repeat arrives in flight
    await new Promise((res) => setTimeout(res, 20));
    const b = await durableWebhook(env, upd(601, "کد F-135 انجام"),
                                   { smtp: noSmtp });
    eq(b.queued, false); eq(b.held, true);
    eq(b.owner_code.state, "pending");
    eq(b.receipt.kind, "owner_code_pending");
    eq(env.DB.local.get(601).state, "code_pending");
    release();
    const a = await p1;
    eq(a.queued, true); eq(a.owner_code.state, "first");
    eq(env.DB.codes.get("F-135").state, "queued");
    const now = Math.floor(Date.now() / 1000);
    eq(await processOwnerCodePending(env, now), 1);
    eq(env.DB.local.get(601).state, "answered");
    eq(env.DB.receipts.get(601).kind, "owner_code_duplicate");
    eq(env.DB.receipts.get(601).state, "notice_sent");
    eq(env.DB.queue.length, 1); // exactly one effect
    const c = await readCounters(env);
    eq(c.owner_code_duplicate, 1); // counted once, at resolution
    eq(c.owner_code_pending_resolved, 1);
  }
});

test("pending repeat queues when first claim rolled back/expired x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    // Simulate a first claim that never queued (crash window),
    // aged past the claim TTL.
    const now = Math.floor(Date.now() / 1000);
    const { createHash } = await import("node:crypto");
    const hash = createHash("sha256").update("انجام").digest("hex");
    env.DB.codes.set("F-135", { code: "F-135", content_hash: hash,
      first_update_id: 700, state: "claimed", ts: now - 3600,
      receipt_message_id: null, receipt_at: null });
    const r = await durableWebhook(env, upd(701, "کد F-135 انجام"),
                                   { smtp: noSmtp });
    eq(r.queued, true); eq(r.owner_code.state, "first");
    eq(env.DB.codes.get("F-135").first_update_id, 701);
    const c = await readCounters(env);
    eq(c.owner_code_claim_expired, 1);
  }
});

test("cancel releases code, ack keeps it done, resend semantics x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const a = await durableWebhook(env, upd(800, "کد F-135 انجام"),
                                   { smtp: noSmtp });
    eq(a.queued, true);
    const cx = await durableWebhook(env, upd(801, "/cancel"),
                                    { smtp: noSmtp });
    eq(cx.local_command, "/cancel");
    eq(env.DB.codes.has("F-135"), false); // released by cancel
    const b = await durableWebhook(env, upd(802, "کد F-135 انجام"),
                                   { smtp: noSmtp });
    eq(b.queued, true); eq(b.owner_code.state, "first");
    // ack the queued row -> code done; duplicate stays suppressed
    const row = env.DB.queue.find((x) => x.update_id === 802);
    eq(await ackRows(env, [row.id], Math.floor(Date.now() / 1000)), 1);
    eq(env.DB.codes.get("F-135").state, "done");
    const d = await durableWebhook(env, upd(803, "کد F-135 انجام"),
                                   { smtp: noSmtp });
    eq(d.queued, false); eq(d.owner_code.state, "duplicate");
    const c = await readCounters(env);
    eq(c.owner_code_released_cancel, 1);
  }
});

test("receipt rows on every path incl duplicates and not-owner x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    await durableWebhook(env, upd(900, "سلام"), { smtp: noSmtp });
    eq(env.DB.receipts.get(900).state, "sent");
    const dupBubble = await durableWebhook(env, upd(900, "سلام"),
                                           { smtp: noSmtp });
    eq(dupBubble.duplicate, true);
    eq(env.DB.receipts.get(900).state, "sent"); // not overwritten
    await durableWebhook(env, upd(901, "/ping"), { smtp: noSmtp });
    eq(env.DB.receipts.get(901).state, "answered");
    const dupPing = await durableWebhook(env, upd(901, "/ping"),
                                         { smtp: noSmtp });
    eq(dupPing.receipt.state, "duplicate_no_second");
    eq(env.DB.receipts.get(901).state, "answered"); // preserved
    eq(env.DB.receipts.get(901).kind, "local_command");
    const cancel = { update_id: 902, callback_query: { id: "cb9",
      from: { id: OWNER }, data: "__cancel__",
      message: { message_id: 99999,
                 chat: { id: OWNER, type: "private" } } } };
    await durableWebhook(env, cancel, { smtp: noSmtp });
    ok(env.DB.receipts.has(902));
    const dupCancel = await durableWebhook(env, cancel, { smtp: noSmtp });
    eq(dupCancel.receipt.state, "duplicate_no_second");
    ok(env.DB.receipts.has(902));
    await durableWebhook(env, upd(903, "کد F-135 انجام"), { smtp: noSmtp });
    await durableWebhook(env, upd(904, "کد F-135 انجام"), { smtp: noSmtp });
    eq(env.DB.receipts.get(904).kind, "owner_code_duplicate");
    const dupCode = await durableWebhook(env, upd(904, "کد F-135 انجام"),
                                         { smtp: noSmtp });
    eq(dupCode.receipt.state, "duplicate_no_second");
    eq(env.DB.receipts.get(904).state, "notice_sent"); // preserved
    const stranger = { update_id: 905, message: { message_id: 1,
      text: "سلام", from: { id: 111 },
      chat: { id: 111, type: "private" } } };
    const s = await durableWebhook(env, stranger, { smtp: noSmtp });
    eq(s.ignored, "not-owner-private");
    eq(env.DB.receipts.get(905).state, "ignored_not_owner");
    eq(env.DB.queue.some((x) => x.update_id === 905), false);
  }
});

test("fallback receipt row recorded before mover lands it x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const sql = new FakeSql();
    const hub = new InboxHub(
      { storage: { sql, setAlarm: async () => {} } }, env);
    env.INBOX_HUB = { idFromName: () => "main",
      get: () => ({ fetch: (u, init) => hub.fetch(new Request(u, init)) }) };
    env.DB.failQueueFor.add(950);
    const a = await durableWebhook(env, upd(950, "سلام"), { smtp: noSmtp });
    eq(a.fallback_inbox, true);
    eq(env.DB.receipts.get(950).state, "fallback_inbox"); // row exists
    eq(env.DB.receipts.get(950).kind, "inbox_fallback");
    env.DB.failQueueFor.clear();
    await hub.alarm();
    eq(env.DB.receipts.get(950).kind, "inbox_moved_bubble");
    eq(env.DB.receipts.get(950).state, "sent");
  }
});

test("large accounted span: fetch skips duplicates, missing exact x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    seedLastSeen(env, 100);
    const available = [];
    for (let id = 102; id <= 160; id++) available.push(id);
    getUpdatesImpl = async (p) => ({ ok: true, result:
      available.filter((id) => id >= p.offset).slice(0, p.limit)
        .map((id) => upd(id, "x" + id)) });
    const r = await durableWebhook(env, upd(161, "تازه"), { smtp: noSmtp });
    eq(r.gap.start, 101); eq(r.gap.end, 160);
    eq(r.gap_recovery, "retry");
    eq(gapState(env).cursor, 101); // missing id never jumped
    // Run 2: first batch is all accounted duplicates, fetch offset
    // skips the span and accounts the rest beyond it.
    const r2 = await recoverGap(env, { force: true, smtp: noSmtp });
    eq(r2.result, "retry");
    eq(gapState(env).cursor, 101);
    eq(JSON.stringify(gapState(env).pending.accounted), "[[102,160]]");
    eq(gapState(env).pending.attempts, 0); // progress burns none
    // Now only the missing id remains: attempts burn to unrecovered.
    await recoverGap(env, { force: true, smtp: noSmtp });
    await recoverGap(env, { force: true, smtp: noSmtp });
    const last = await recoverGap(env, { force: true, smtp: noSmtp });
    eq(last.result, "unrecovered"); eq(last.unrecovered, 1);
    const c = await readCounters(env);
    eq(c.gap_missing_ids, 60);
    eq(c.gap_recovered_updates, 59);
    eq(c.gap_unrecovered_ids, 1);
    eq(c.gap_recovered_updates + c.gap_unrecovered_ids,
       c.gap_missing_ids);
  }
});

// Mover gap detection before advance (remaining P1): an update that
// reached the inbox while D1 was down never got its webhook-time
// detectGap, so the mover must detect before advancing last_seen on
// BOTH advance paths, must not advance when detection fails, and
// must not double-count when the webhook already detected/advanced.
const makeHub = (env) => {
  const sql = new FakeSql();
  const hub = new InboxHub(
    { storage: { sql, setAlarm: async () => {} } }, env);
  env.INBOX_HUB = { idFromName: () => "main",
    get: () => ({ fetch: (u, init) => hub.fetch(new Request(u, init)) }) };
  return hub;
};
const inboxDirect = async (hub, u) => {
  const r = await hub.fetch(new Request("https://inbox/receipt", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ key: "u:" + u.update_id,
      update_id: u.update_id, hash: "h" + u.update_id,
      payload: JSON.stringify(u), state: "inbox" }) }));
  eq(r.status, 200);
};

test("mover detects gap before advance + recovers (queue path) x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const hub = makeHub(env);
    seedLastSeen(env, 100); // 101 lost pre-Worker, 102 fell to inbox
    await inboxDirect(hub, upd(102, "رسیده به صندوق"));
    getUpdatesImpl = async (p) => {
      eq(p.offset, 101); eq(p.limit, 1);
      return { ok: true, result: [upd(101, "گمشده")] };
    };
    await hub.alarm();
    eq(env.DB.queue.map((x) => x.update_id).sort((a, b) => a - b).join(","),
       "101,102");
    eq(gapState(env).last_seen, 102);
    eq(gapState(env).pending, null);
    eq(env.DB.receipts.get(102).kind, "inbox_moved_bubble");
    eq(env.DB.receipts.get(102).state, "sent");
    eq(env.DB.receipts.get(101).kind, "recovered_bubble");
    eq(env.DB.receipts.get(101).state, "sent");
    const c = await readCounters(env);
    eq(c.gap_detected, 1); eq(c.gap_missing_ids, 1);
    eq(c.gap_recovered_updates, 1); eq(c.gap_getupdates_calls, 1);
    eq(c.gap_recovery_complete, 1);
  }
});

test("mover detects gap before advance (owner-code duplicate) x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const hub = makeHub(env);
    const first = await durableWebhook(env, upd(100, "کد F-135 انجام"),
                                       { smtp: noSmtp });
    eq(first.queued, true);
    seedLastSeen(env, 100); // 101-102 lost, 103 repeat fell to inbox
    await inboxDirect(hub, upd(103, "کد F-135 انجام"));
    getUpdatesImpl = async (p) => {
      eq(p.offset, 101); eq(p.limit, 2);
      return { ok: true, result: [upd(101, "الف"), upd(102, "ب")] };
    };
    await hub.alarm();
    eq(env.DB.queue.map((x) => x.update_id).sort((a, b) => a - b).join(","),
       "100,101,102"); // duplicate 103 never queues
    eq(gapState(env).last_seen, 103);
    eq(gapState(env).pending, null);
    eq(env.DB.receipts.get(103).kind, "owner_code_duplicate");
    eq(env.DB.receipts.get(103).state, "notice_sent");
    const c = await readCounters(env);
    eq(c.gap_detected, 1); eq(c.gap_missing_ids, 2);
    eq(c.gap_recovered_updates, 2); eq(c.owner_code_duplicate, 1);
  }
});

test("mover detect failure: no advance, next update re-detects x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const hub = makeHub(env);
    seedLastSeen(env, 100);
    await inboxDirect(hub, upd(102, "صندوق"));
    env.DB.failGapState = true; // gap_state still down at mover time
    await hub.alarm();
    eq(env.DB.queue.map((x) => x.update_id).join(","), "102");
    eq(gapState(env).last_seen, 100); // NOT advanced past undetected gap
    eq(gapState(env).pending, null);
    eq(guCalls().length, 0);
    let c = await readCounters(env);
    eq(c.gap_detect_failed, 1); eq(c.gap_detected, undefined);
    env.DB.failGapState = false;
    getUpdatesImpl = async (p) => {
      eq(p.offset, 101);
      return { ok: true, result: [upd(101, "گمشده")] };
    };
    const r = await durableWebhook(env, upd(103, "تازه"), { smtp: noSmtp });
    eq(r.gap.start, 101); eq(r.gap.end, 102); // wider re-detection
    eq(r.gap_recovery, "complete");
    eq(env.DB.queue.map((x) => x.update_id).sort((a, b) => a - b).join(","),
       "101,102,103");
    eq(gapState(env).last_seen, 103);
    c = await readCounters(env);
    eq(c.gap_detected, 1); eq(c.gap_missing_ids, 1); // 102 pre-accounted
    eq(c.gap_recovered_updates, 1); eq(c.gap_duplicate_updates, 1);
  }
});

test("mover after webhook detect+advance: no double count x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv();
    const hub = makeHub(env);
    seedLastSeen(env, 100);
    env.DB.failQueueFor.add(102); // webhook detects gap 101, falls back
    const a = await durableWebhook(env, upd(102, "سلام"), { smtp: noSmtp });
    eq(a.fallback_inbox, true);
    eq(a.gap.start, 101); eq(a.gap.end, 101);
    eq(gapState(env).last_seen, 102);
    eq(guCalls().length, 1); // inline recovery, empty -> retry pending
    env.DB.failQueueFor.clear();
    await hub.alarm();
    eq(env.DB.queue.map((x) => x.update_id).join(","), "102");
    eq(gapState(env).last_seen, 102);
    eq(gapState(env).pending.start, 101);
    eq(gapState(env).pending.attempts, 1);
    eq(guCalls().length, 1); // mover triggered no second recovery
    const c = await readCounters(env);
    eq(c.gap_detected, 1); eq(c.gap_missing_ids, 1);
  }
});

test("mover gap gate off (live default): lands, last_seen untouched x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv({ GAP_RECOVERY_ENABLED: "0" });
    const hub = makeHub(env);
    seedLastSeen(env, 100);
    await inboxDirect(hub, upd(102, "سلام"));
    await hub.alarm();
    eq(env.DB.queue.map((x) => x.update_id).join(","), "102");
    eq(gapState(env).last_seen, 100);
    eq(gapState(env).pending, null);
    eq(guCalls().length, 0);
    const c = await readCounters(env);
    eq(c.gap_detected, undefined);
  }
});

test("implausible last_seen/seed self-heals, gap detection lives x30", async () => {
  for (let i = 0; i < N; i++) {
    // Seeded last_seen from synthetic epoch-like rows: next real
    // update must repair it instead of disabling detection forever.
    const env = makeEnv();
    seedLastSeen(env, 1798921762);
    const r = await durableWebhook(env, upd(160, "تازه"), { smtp: noSmtp });
    eq(r.queued, true); eq(r.gap, undefined);
    eq(gapState(env).last_seen, 160);
    eq(gapState(env).pending, null);
    // And detection works again right after: 161 lost, 162 arrives.
    getUpdatesImpl = async () => ({ ok: true, result: [upd(161, "گمشده")] });
    const r2 = await durableWebhook(env, upd(162, "بعدی"), { smtp: noSmtp });
    eq(r2.gap.start, 161); eq(r2.gap.end, 161);
    eq(r2.gap_recovery, "complete"); eq(r2.gap_recovered, 1);
    eq(gapState(env).last_seen, 162);
    // No gap_state yet, but queue max is a synthetic huge id: the
    // baseline seed is capped and does not poison last_seen.
    const env2 = makeEnv();
    env2.DB.queue.push({ id: 1, update_id: 1798921762,
      message_id: 990000102, chat_id: OWNER, user_id: OWNER,
      payload: "{}", ts: 1, done: 1, status_message_id: null });
    const r3 = await durableWebhook(env2, upd(160, "تازه"),
                                    { smtp: noSmtp });
    eq(r3.queued, true); eq(r3.gap, undefined);
    eq(gapState(env2).last_seen, 160);
  }
});


test("shared bubble concurrent 2/5/20 x30: one create, zero dup", async () => {
  for (const n of [2, 5, 20]) {
    for (let i = 0; i < N; i++) {
      const env = makeEnv(); seedLastSeen(env, 599);
      let release;
      sendDelay = new Promise((res) => { release = res; });
      const ps = Array.from({ length: n }, (_, k) =>
        durableWebhook(env, upd(600 + k, "همزمان" + k), { smtp: noSmtp }));
      await new Promise((res) => setTimeout(res, 20));
      release();
      await Promise.all(ps);
      eq(sends().length, 1);
      eq(new Set(env.DB.queue.map((x) => x.status_message_id)).size, 1);
      ok(env.DB.queue.every((x) => x.status_message_id > 0));
      const shared = JSON.parse(
        env.DB.meta.get("shared_bubble:" + OWNER));
      eq(shared.state, "active");
      eq(new Set(shared.active).size, n);
    }
  }
});

test("shared bubble duplicate receipt no refcount x30", async () => {
  for (let i = 0; i < N; i++) {
    const env = makeEnv(); seedLastSeen(env, 699);
    await durableWebhook(env, upd(700, "الف"), { smtp: noSmtp });
    await durableWebhook(env, upd(701, "ب"), { smtp: noSmtp });
    await durableWebhook(env, upd(701, "ب"), { smtp: noSmtp });
    eq(sends().length, 1);
    const shared = JSON.parse(env.DB.meta.get("shared_bubble:" + OWNER));
    eq(shared.active.length, 2);
    eq(new Set(shared.active).size, 2);
  }
});

test("numeric check total", () => {
  console.log(`gap-code-receipt numeric checks: ${checks}`);
  assert.ok(checks >= 6000, `checks=${checks}`);
});
