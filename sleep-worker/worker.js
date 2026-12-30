// Muse Bale Bridge — sleep wake-up worker (Cloudflare Worker + D1).
//
// Awake:  the local daemon long-polls Bale getUpdates and heartbeats
//         POST /heartbeat every ~10s. The Bale webhook is OFF.
// Asleep: heartbeat stops -> cron arms the Bale webhook
//         (setWebhook to <WORKER_URL>/webhook/<WEBHOOK_SECRET>).
//         Bale has no webhook secret header, so the secret is the
//         last URL path segment; it is never logged or returned.
//         Updates queue in D1 and a wake email (NO message text,
//         fixed template only) goes via Yahoo SMTP to Muse Mail, waking the agent.
//         The daemon's first heartbeat deletes the webhook
//         (reclaiming polling) and drains GET /queue.
//
// Bale cannot run getUpdates and a webhook at the same time, so the
// heartbeat lease (35s) is the awake/asleep switch, mirroring the
// muse-telegram-bridge design.
//
// Secrets (Cloudflare Secrets, never in code/chat/logs):
//   BOT_TOKEN, MAIL_APP_PASSWORD (Yahoo app password for FROM_EMAIL),
//   WEBHOOK_SECRET, QUEUE_SECRET
// Plain vars: ALLOWED_USER_ID, WAKE_EMAIL, FROM_EMAIL, WORKER_URL
// Binding: DB (D1). Cron: every minute (see wrangler.toml.example).
// cloudflare:sockets is imported lazily in smtpSend so the module can
// be unit-tested offline under plain Node with a mocked SMTP.

export const LEASE_TTL = 35; // heartbeat lease seconds (10s beats)
export const WAKE_BACKOFF = [60, 120, 240, 480, 900];
export const WAKE_MAX_PER_HOUR = 6;
export const CLAIMED_TTL = 6 * 3600;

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
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)`).run();
      await env.DB.prepare(
        `CREATE TABLE IF NOT EXISTS local_commands(
           update_id INTEGER PRIMARY KEY, ts INTEGER)`).run();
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

async function hasQueueSecret(req, env) {
  if (typeof env.QUEUE_SECRET !== "string" || !env.QUEUE_SECRET) return false;
  return timingSafeEqualStr(
    req.headers.get("Authorization"), "Bearer " + env.QUEUE_SECRET);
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
    if (!r.ok && out.ok !== false) return { ok: false, description: `http ${r.status}` };
    return out;
  } catch (e) {
    return { ok: false, description: safeErr(e, "bale") };
  }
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

// ------------------------------------------------------------- wake email
export function wakeEmailContent(pending, claimed) {
  // No message text, no chat/user ids: counts and instructions only.
  const reason = pending > 0 && claimed > 0 ? "pending+claimed"
    : claimed > 0 ? "claimed" : "pending";
  const subject = reason === "pending"
    ? "پیام تازه در بله — بیدار شو"
    : "کار بی‌جواب در پل بله — بیدار شو";
  const lines = [
    "صاحب پل در بازوی بله پیام داد.",
    `pending ابری: ${pending} | unanswered_claimed: ${claimed}`,
    "صف ابری پل بله را drain کن (daemon با heartbeat وب‌هوک را پس می‌گیرد و صف را برمی‌دارد) و جواب را فقط در بله بده، نه در چت اصلی.",
  ];
  if (claimed > 0) {
    lines.push("اگر pending ابری صفر است، «کاری نیست» نتیجه درست نیست: درخواستی claim شده و جوابش ثبت نشده؛ صف محلی و leaseها را بررسی و بازیابی کن، جواب دقیقاً یک بار.");
  }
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
      await bale(env, "deleteMessage",
        { chat_id: chatId, message_id: r.status_message_id })
        .catch(() => {});
    }
    const res = await env.DB.prepare(
      "UPDATE queue SET done=1, acked_at=? WHERE done=0 AND chat_id=? "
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

// --------------------------------------------------------------- webhook in
export async function handleWebhookUpdate(env, upd, opts = {}) {
  const now = nowSec();
  if (!upd || !Number.isInteger(upd.update_id)) {
    return { ok: true, ignored: "bad-update" };
  }
  const msg = upd.message || upd.edited_message || null;
  const cq = upd.callback_query || null;
  const actorMsg = msg || (cq && cq.message) || null;
  const actor = msg ? msg.from : cq ? cq.from : null;
  const gateMsg = actorMsg && actor
    ? { from: actor, chat: actorMsg.chat } : null;
  if (!gateMsg || !isPrivateOwner(gateMsg, env)) {
    return { ok: true, ignored: "not-owner-private" };
  }
  // Local commands: answered by the worker, never queued, no wake.
  if (upd.message) {
    const cmd = localCommandOf(upd.message);
    if (cmd) {
      const ins = await env.DB.prepare(
        "INSERT OR IGNORE INTO local_commands(update_id,ts) VALUES(?,?)"
      ).bind(upd.update_id, now).run();
      if (!(ins.meta && ins.meta.changes)) {
        return { ok: true, local_command: cmd, duplicate: true };
      }
      const answered = await handleLocalCommand(env, upd.message, cmd, now);
      if (!answered) {
        // Send failed: un-mark handled so a Bale redelivery retries
        // instead of the command being lost forever. (For /cancel
        // the cloud rows are already acked; the retry just re-sends
        // the confirmation text.)
        await env.DB.prepare(
          "DELETE FROM local_commands WHERE update_id=?"
        ).bind(upd.update_id).run().catch(() => {});
        return { ok: true, local_command: cmd, queued: false,
                 wake: "none", send_failed: true };
      }
      return { ok: true, local_command: cmd, queued: false, wake: "none" };
    }
  }
  if (cq && cq.data === "__cancel__") {
    // Glass cancel under the status bubble: local, never queued.
    const chatId = actorMsg.chat.id;
    const before = Number(actorMsg.message_id) || 0;
    const bubbles = await env.DB.prepare(
      "SELECT status_message_id FROM queue WHERE done=0 AND chat_id=? "
      + "AND message_id<? AND status_message_id IS NOT NULL"
    ).bind(chatId, before).all().catch(() => null);
    const res = await env.DB.prepare(
      "UPDATE queue SET done=1, acked_at=? WHERE done=0 AND chat_id=? "
      + "AND message_id<?"
    ).bind(now, chatId, before).run();
    const n = (res.meta && res.meta.changes) || 0;
    for (const r of (bubbles && bubbles.results) || []) {
      await bale(env, "deleteMessage",
        { chat_id: chatId, message_id: r.status_message_id })
        .catch(() => {});
    }
    await bale(env, "deleteMessage",
      { chat_id: chatId, message_id: before }).catch(() => {});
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
  if (cq) {
    // Ack the tap immediately; the work itself queues + wakes.
    await bale(env, "answerCallbackQuery",
               { callback_query_id: cq.id }).catch(() => {});
  }
  const messageId = actorMsg && Number.isInteger(actorMsg.message_id)
    ? actorMsg.message_id : null;
  const ins = await env.DB.prepare(
    "INSERT OR IGNORE INTO queue(update_id,message_id,chat_id,user_id,payload,ts) "
    + "VALUES(?,?,?,?,?,?)"
  ).bind(upd.update_id, messageId, actorMsg.chat.id, actor.id,
         JSON.stringify(upd), now).run();
  const inserted = !!(ins.meta && ins.meta.changes);
  // Live status bubble immediately, even in sleep. Edits get none
  // (the original bubble is still up). A redelivery whose bubble
  // send failed before retries here; a done row never re-bubbles.
  let statusMessageId = null;
  if (upd.message || cq) {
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
  // Redelivery of an already-done row must not wake again.
  let wake = "none";
  if (inserted || pending > 0) {
    const claimedRaw = await getMeta(env, "unanswered_claimed");
    const claimedAt = Number(await getMeta(env, "unanswered_claimed_at")) || 0;
    const claimed = claimedAt && now - claimedAt <= CLAIMED_TTL
      ? Number(claimedRaw) || 0 : 0;
    wake = await wakeEmail(env, { pending, unansweredClaimed: claimed },
                           opts.smtp);
  }
  return { ok: true, queued: inserted, duplicate: !inserted, pending,
           wake, status_message_id: statusMessageId };
}

// ---------------------------------------------------------------- cleanup
export async function cleanupOldQueue(env, now) {
  const last = Number(await getMeta(env, "last_cleanup")) || 0;
  if (now - last < 3600) return "skipped";
  await setMeta(env, "last_cleanup", now);
  const cutoff = now - 30 * 86400;
  await env.DB.prepare(
    "DELETE FROM queue WHERE done=1 AND acked_at IS NOT NULL AND acked_at<?"
  ).bind(cutoff).run();
  await env.DB.prepare("DELETE FROM local_commands WHERE ts<?")
    .bind(now - 7 * 86400).run();
  return "cleaned";
}

// ------------------------------------------------------------------- main
export default {
  async fetch(req, env, ctx) {
    await ensureSchema(env);
    const url = new URL(req.url);
    const path = url.pathname;
    const now = nowSec();

    // Bale webhook: secret is the last path segment (no secret header).
    if (req.method === "POST" && path.startsWith("/webhook/")) {
      const given = decodeURIComponent(path.slice("/webhook/".length));
      if (!(await timingSafeEqualStr(given, env.WEBHOOK_SECRET || ""))) {
        return Response.json({ ok: false }, { status: 403 });
      }
      let upd = null;
      try { upd = await req.json(); } catch (e) { /* malformed */ }
      const result = await handleWebhookUpdate(env, upd);
      return Response.json(result);
    }

    if (path === "/health" && req.method === "GET") {
      if (!(await hasQueueSecret(req, env))) {
        return Response.json({ ok: true });
      }
      const age = await heartbeatAge(env, now);
      return Response.json({
        ok: true,
        awake: age !== null && age < LEASE_TTL,
        heartbeat_age_secs: age,
        pending: await pendingCount(env),
        webhook_armed: (await getMeta(env, "webhook_armed")) === "1",
        config: {
          bot_token: !!env.BOT_TOKEN,
          mail_app_password: !!env.MAIL_APP_PASSWORD,
          webhook_secret: !!env.WEBHOOK_SECRET,
          queue_secret: !!env.QUEUE_SECRET,
          allowed_user_id: !!Number(env.ALLOWED_USER_ID),
          wake_email: !!env.WAKE_EMAIL,
          from_email: !!env.FROM_EMAIL,
          worker_url: !!env.WORKER_URL,
        },
      });
    }

    // Everything below is Muse-side and needs the queue secret.
    if (!(await hasQueueSecret(req, env))) {
      return Response.json({ ok: false }, { status: 403 });
    }

    if (path === "/heartbeat" && req.method === "POST") {
      let body = {};
      try { body = await req.json(); } catch (e) { /* empty ok */ }
      const prevAge = await heartbeatAge(env, now);
      const wasAsleep = prevAge === null || prevAge >= LEASE_TTL;
      await setMeta(env, "last_poll", now);
      const lu = body.last_usage;
      if (lu && typeof lu.text === "string" && lu.text.trim()
          && Number.isInteger(lu.ts) && lu.ts > 0) {
        const prevTs = Number(await getMeta(env, "last_usage_ts")) || 0;
        if (lu.ts >= prevTs) {
          await setMeta(env, "last_usage_text", lu.text.slice(0, 1000));
          await setMeta(env, "last_usage_ts", lu.ts);
        }
      }
      const claimed = Number.isInteger(body.unanswered_claimed)
        ? Math.max(0, Math.min(1000, body.unanswered_claimed)) : 0;
      await setMeta(env, "unanswered_claimed", claimed);
      if (claimed > 0) {
        await setMeta(env, "unanswered_claimed_at", now);
      } else {
        await deleteMeta(env, "unanswered_claimed_at").catch(() => {});
        await deleteMeta(env, "wake_backoff_state").catch(() => {});
      }
      let reclaim = null;
      if (wasAsleep || (await getMeta(env, "webhook_armed")) === "1") {
        reclaim = await disarmWebhook(env);
      }
      return Response.json({
        ok: true, awake: true, reclaim,
        pending: await pendingCount(env),
        last_handled_update_id: await lastHandledUpdateId(env),
      });
    }

    if (path === "/queue" && req.method === "GET") {
      const after = Math.max(0, Number(url.searchParams.get("after_id")) || 0);
      const limit = Math.max(1, Math.min(
        200, Number(url.searchParams.get("limit")) || 50));
      const res = await env.DB.prepare(
        "SELECT id,update_id,payload,ts,status_message_id FROM queue "
        + "WHERE done=0 AND id>? "
        + "ORDER BY id LIMIT ?"
      ).bind(after, limit).all();
      const rows = (res.results || []).map((r) => {
        let update = null;
        try { update = JSON.parse(r.payload); } catch (e) { /* malformed */ }
        return { id: r.id, update_id: r.update_id, ts: r.ts, update,
                 status_message_id: r.status_message_id ?? null };
      });
      return Response.json({ ok: true, rows });
    }

    if (path === "/queue/ack" && req.method === "POST") {
      let body = {};
      try { body = await req.json(); } catch (e) { /* empty */ }
      const ids = (Array.isArray(body.ids) ? body.ids : [])
        .filter((i) => Number.isInteger(i)).slice(0, 200);
      let acked = 0;
      for (const id of ids) {
        const res = await env.DB.prepare(
          "UPDATE queue SET done=1, acked_at=? WHERE id=? AND done=0"
        ).bind(now, id).run();
        acked += (res.meta && res.meta.changes) || 0;
      }
      if ((await pendingCount(env)) === 0) {
        await deleteMeta(env, "wake_backoff_state").catch(() => {});
      }
      return Response.json({ ok: true, acked, requested: ids.length });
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
      return Response.json({
        ok: !!(info && info.ok),
        webhook_set: !!result.url,
        url_matches_worker: !!result.url
          && result.url.startsWith(String(env.WORKER_URL || "") + "/webhook/"),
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
    const now = nowSec();
    const age = await heartbeatAge(env, now);
    const asleep = age === null || age >= LEASE_TTL;
    let arm = "awake-no-arm";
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
    await cleanupOldQueue(env, now).catch(() => {});
  },
};
