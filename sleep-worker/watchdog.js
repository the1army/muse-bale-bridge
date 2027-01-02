// Webhook watchdog (staging-gated): observability + conditional rearm.
// Disabled unless WEBHOOK_WATCHDOG_ENABLED === "1". Never logs the
// webhook URL/secret; comparisons are by exact value in memory only
// and state stores only categories/counts/timestamps.
// pending_update_count is RECORD-ONLY: staging evidence showed it
// rising on successful delivery and not falling after ack, so it is
// never a rearm or drain trigger here. Only a proven missing or
// mismatched webhook URL triggers a rearm. Gap-triggered getUpdates
// recovery lives in worker.js behind its own staging gate.
export const WATCHDOG_COOLDOWN_SECS = 300;
export const WATCHDOG_MAX_ATTEMPTS_PER_HOUR = 3;
export const WATCHDOG_LEASE_SECS = 120;
export const WATCHDOG_ERROR_FRESH_SECS = 600;
export const WATCHDOG_STALE_SECS = 180;

// Errors our own endpoint deliberately returns must never trigger a
// rearm: rearming cannot fix a rejected secret/oversize/rate limit.
const OUR_ERROR_PATTERNS = [
  /403/, /413/, /429/, /forbidden/i, /too large/i, /rate/i,
];

export function classifyDeliveryError(info, now, lastWebhookAt) {
  const msg = String((info && info.last_error_message) || "");
  const date = Number(info && info.last_error_date) || 0;
  if (!msg || !date) return { fresh: false, ours: false, category: "none" };
  const ours = OUR_ERROR_PATTERNS.some((re) => re.test(msg));
  const fresh = now - date <= WATCHDOG_ERROR_FRESH_SECS
    && date >= (Number(lastWebhookAt) || 0);
  return { fresh, ours, category: ours ? "our-endpoint" : "delivery" };
}

export function watchdogTrigger({ urlState }) {
  // urlState: "match" | "missing" | "mismatch" | "unknown"
  // Age, pending_update_count, backlog streak and last_error are
  // recorded for observability only and are never trigger inputs:
  // pending proved unreliable in staging (rose on successful
  // delivery, stayed after ack, stayed 0 for rejected updates).
  if (urlState === "missing" || urlState === "mismatch") {
    return "url-" + urlState; // even with pending === 0, one attempt
  }
  return null;
}

export async function ensureWatchdogSchema(env) {
  await env.DB.prepare(
    `CREATE TABLE IF NOT EXISTS watchdog_state(
       id INTEGER PRIMARY KEY, generation INTEGER DEFAULT 0,
       lease_until INTEGER DEFAULT 0, lease_owner TEXT,
       attempts TEXT DEFAULT '[]', cooldown_until INTEGER DEFAULT 0,
       circuit_open_until INTEGER DEFAULT 0,
       backlog_streak INTEGER DEFAULT 0,
       last_trigger TEXT, last_result TEXT,
       last_check_at INTEGER DEFAULT 0,
       pending_before INTEGER, pending_after INTEGER)`).run();
  for (const col of ["last_pending INTEGER", "bypass_attempt_at INTEGER DEFAULT 0",
                     "stale_alert_at INTEGER DEFAULT 0",
                     "last_error_date INTEGER",
                     "last_error_category TEXT"]) {
    try { await env.DB.prepare(
      `ALTER TABLE watchdog_state ADD COLUMN ${col}`).run(); }
    catch (e) { /* column already exists */ }
  }
  await env.DB.prepare(
    "INSERT OR IGNORE INTO watchdog_state(id) VALUES(1)").run();
  await env.DB.prepare(
    `CREATE TABLE IF NOT EXISTS obs_counters(
       name TEXT PRIMARY KEY, value INTEGER DEFAULT 0)`).run();
}

export async function bumpCounter(env, name, by = 1) {
  try {
    await env.DB.prepare(
      "INSERT INTO obs_counters(name,value) VALUES(?,?) "
      + "ON CONFLICT(name) DO UPDATE SET value=value+excluded.value"
    ).bind(name, by).run();
  } catch (e) { /* observability must not break delivery */ }
}

export async function readCounters(env) {
  try {
    const r = await env.DB.prepare(
      "SELECT name,value FROM obs_counters").all();
    const out = {};
    for (const row of (r && r.results) || []) out[row.name] = Number(row.value) || 0;
    return out;
  } catch (e) { return {}; }
}

async function readState(env) {
  const r = await env.DB.prepare(
    "SELECT generation,lease_until,lease_owner,attempts,cooldown_until,"
    + "circuit_open_until,backlog_streak,last_trigger,last_result,"
    + "last_check_at,pending_before,pending_after,last_pending,"
    + "bypass_attempt_at,stale_alert_at "
    + "FROM watchdog_state WHERE id=1").first();
  if (!r) return null;
  let attempts = [];
  try { attempts = JSON.parse(r.attempts || "[]").map(Number).filter(Boolean); }
  catch (e) { attempts = []; }
  return { ...r, attempts };
}

export async function watchdogHealth(env) {
  try {
    await ensureWatchdogSchema(env);
    const s = await readState(env);
    return {
      enabled: env.WEBHOOK_WATCHDOG_ENABLED === "1",
      generation: s ? Number(s.generation) || 0 : 0,
      backlog_streak: s ? Number(s.backlog_streak) || 0 : 0,
      last_trigger: s ? s.last_trigger : null,
      last_result: s ? s.last_result : null,
      last_check_at: s ? Number(s.last_check_at) || 0 : 0,
      last_check_age_secs: s && Number(s.last_check_at)
        ? Math.max(0, Math.floor(Date.now() / 1000) - Number(s.last_check_at))
        : null,
      stale: !!(s && Number(s.last_check_at)
        && Math.floor(Date.now() / 1000) - Number(s.last_check_at)
           > WATCHDOG_STALE_SECS),
      last_pending: s ? s.last_pending : null,
      last_error_date: s ? s.last_error_date : null,
      last_error_category: s ? s.last_error_category : null,
      pending_before: s ? s.pending_before : null,
      pending_after: s ? s.pending_after : null,
      circuit_open: !!(s && Number(s.circuit_open_until) > Math.floor(Date.now() / 1000)),
      counters: await readCounters(env),
      pending_trigger_enabled: false, // record-only, see header
      drain_enabled: false,
    };
  } catch (e) {
    return { enabled: env.WEBHOOK_WATCHDOG_ENABLED === "1",
             pending_trigger_enabled: false,
             drain_enabled: false, counters: {} };
  }
}

// deps: { now, expectedUrl, getInfo(env)->result, arm(env)->"armed"|"fail:..",
//         lastWebhookAt, alert(env,text) optional }
export async function watchdogTick(env, deps) {
  if (env.WEBHOOK_WATCHDOG_ENABLED !== "1") return { result: "disabled" };
  await ensureWatchdogSchema(env);
  const now = deps.now;
  await bumpCounter(env, "watchdog_checks");
  const prev = await readState(env);
  // Every tick persists its result (incl. getWebhookInfo failure), so
  // last_check_at/last_result never silently freeze.
  const persist = async (result, trigger = null, pending = null) => {
    await env.DB.prepare(
      "UPDATE watchdog_state SET last_check_at=?, last_result=?, "
      + "last_trigger=?, last_pending=? WHERE id=1"
    ).bind(now, result, trigger, pending).run();
  };
  // Stale: previous tick >180s ago => cron itself was not running.
  // Alert once for the gap; this tick refreshes last_check_at.
  const prevCheck = prev ? Number(prev.last_check_at) || 0 : 0;
  if (prevCheck && now - prevCheck > WATCHDOG_STALE_SECS) {
    await bumpCounter(env, "watchdog_stale_alerts");
    await env.DB.prepare(
      "UPDATE watchdog_state SET stale_alert_at=? WHERE id=1"
    ).bind(now).run();
    if (deps.alert) {
      await deps.alert(env,
        "⚠️ نگهبان وب‌هوک پل بله کهنه شد: آخرین بررسی "
        + `${now - prevCheck} ثانیه پیش بود (سقف ${WATCHDOG_STALE_SECS})`)
        .catch(() => {});
    }
  }
  const info = await deps.getInfo(env).catch(() => null);
  if (!info) {
    await bumpCounter(env, "watchdog_info_failed");
    await persist("info-failed");
    return { result: "info-failed" };
  }
  const url = String(info.url || "");
  const urlState = !url ? "missing"
    : url === deps.expectedUrl ? "match" : "mismatch";
  const pending = Math.max(0, Number(info.pending_update_count) || 0);
  const deliveryError = classifyDeliveryError(info, now, deps.lastWebhookAt);
  const state = await readState(env);
  const backlogStreak = pending > 0
    ? (Number(state.backlog_streak) || 0) + 1 : 0;
  await env.DB.prepare(
    "UPDATE watchdog_state SET backlog_streak=?, last_check_at=?, "
    + "last_error_date=?, last_error_category=? WHERE id=1"
  ).bind(backlogStreak, now,
         Number(info.last_error_date) || null,
         deliveryError.category).run();

  const trigger = watchdogTrigger(
    { urlState, pending, backlogStreak, deliveryError });
  if (!trigger) {
    await persist("no-trigger", null, pending);
    return { result: "no-trigger", urlState, pending, backlogStreak };
  }
  await bumpCounter(env, "trigger_" + trigger.replace(/-/g, "_"));

  const provenUrlGone = trigger === "url-missing"
    || trigger === "url-mismatch";
  const cooldownUntil = Number(state.cooldown_until) || 0;
  // Cooldown must not block a proven missing/mismatch URL: exactly
  // one immediate attempt per cooldown window (still under the
  // 3/hour cap + circuit + lease below).
  const bypassUsed = (Number(state.bypass_attempt_at) || 0)
    >= cooldownUntil - WATCHDOG_COOLDOWN_SECS && cooldownUntil > 0
    && (Number(state.bypass_attempt_at) || 0) > 0;
  const cooldownBypass = provenUrlGone && now < cooldownUntil
    && !bypassUsed;
  if (now < cooldownUntil && !cooldownBypass) {
    await bumpCounter(env, "rearm_cooldown_skip");
    await persist("cooldown", trigger, pending);
    return { result: "cooldown", trigger, pending };
  }
  if (cooldownBypass) await bumpCounter(env, "rearm_cooldown_bypass");
  const attempts = state.attempts.filter((t) => t > now - 3600);
  if (attempts.length >= WATCHDOG_MAX_ATTEMPTS_PER_HOUR
      || now < (Number(state.circuit_open_until) || 0)) {
    const until = attempts.length
      ? attempts[0] + 3600 : Number(state.circuit_open_until) || now + 3600;
    const alreadyOpen = now < (Number(state.circuit_open_until) || 0);
    await env.DB.prepare(
      "UPDATE watchdog_state SET circuit_open_until=?, last_trigger=?, "
      + "last_result='circuit-open', last_check_at=?, last_pending=? "
      + "WHERE id=1"
    ).bind(until, trigger, now, pending).run();
    if (!alreadyOpen) {
      await bumpCounter(env, "circuit_opened");
      if (deps.alert) {
        await deps.alert(env,
          "⚠️ نگهبان وب‌هوک پل بله بعد از ۳ تلاش در یک ساعت متوقف شد؛ "
          + `trigger=${trigger} pending=${pending}`).catch(() => {});
      }
    }
    return { result: "circuit-open", trigger, pending, until };
  }

  // Single-flight D1 lease + monotonic generation (atomic claim).
  const owner = deps.owner || ("wd-" + now + "-" + Math.random().toString(36).slice(2, 10));
  const claim = await env.DB.prepare(
    "UPDATE watchdog_state SET lease_until=?, lease_owner=?, "
    + "generation=generation+1 WHERE id=1 AND lease_until<=?"
  ).bind(now + WATCHDOG_LEASE_SECS, owner, now).run();
  if (!(claim.meta && claim.meta.changes)) {
    await bumpCounter(env, "rearm_busy_skip");
    await persist("busy", trigger, pending);
    return { result: "busy", trigger, pending };
  }
  const claimed = await readState(env);
  const generation = Number(claimed.generation) || 0;
  attempts.push(now);
  // Durable attempt count BEFORE setWebhook: a crash during arm must
  // still count against cooldown/hourly cap on the next tick.
  const persisted = await env.DB.prepare(
    "UPDATE watchdog_state SET attempts=?, cooldown_until=?, "
    + "last_trigger=?, pending_before=?, bypass_attempt_at=? "
    + "WHERE id=1 AND lease_owner=? AND generation=?"
  ).bind(JSON.stringify(attempts), now + WATCHDOG_COOLDOWN_SECS,
         trigger, pending,
         cooldownBypass ? now : (Number(state.bypass_attempt_at) || 0),
         owner, generation).run();
  if (!(persisted.meta && persisted.meta.changes)) {
    await bumpCounter(env, "rearm_stale_skip");
    await persist("stale-lease", trigger, pending);
    return { result: "stale-lease", trigger, pending, generation };
  }
  if (deps.beforeArm) await deps.beforeArm(env);
  // Stale holder check immediately before arm: lease must still be
  // ours, same generation, unexpired. Otherwise zero arm.
  const fresh = await readState(env);
  if (!fresh || fresh.lease_owner !== owner
      || Number(fresh.generation) !== generation
      || Number(fresh.lease_until) <= now) {
    await bumpCounter(env, "rearm_stale_skip");
    await persist("stale-lease", trigger, pending);
    return { result: "stale-lease", trigger, pending, generation };
  }
  await bumpCounter(env, "rearm_attempts");
  let armResult = "fail:exception";
  try {
    armResult = await deps.arm(env); // setWebhook, no drop_pending_updates
  } catch (e) { armResult = "fail:exception"; }
  let verified = false;
  let pendingAfter = null;
  if (armResult === "armed") {
    const after = await deps.getInfo(env).catch(() => null);
    if (after) {
      pendingAfter = Math.max(0, Number(after.pending_update_count) || 0);
      verified = String(after.url || "") === deps.expectedUrl;
    }
  }
  const ok = armResult === "armed" && verified;
  await bumpCounter(env, ok ? "rearm_success" : "rearm_fail");
  await env.DB.prepare(
    "UPDATE watchdog_state SET lease_until=0, lease_owner=NULL, "
    + "attempts=?, cooldown_until=?, last_trigger=?, last_result=?, "
    + "pending_before=?, pending_after=?, last_check_at=?, "
    + "last_pending=? WHERE id=1 AND lease_owner=?"
  ).bind(JSON.stringify(attempts), now + WATCHDOG_COOLDOWN_SECS,
         trigger, ok ? "rearmed" : "rearm-failed",
         pending, pendingAfter, now, pending, owner).run();
  return { result: ok ? "rearmed" : "rearm-failed", trigger,
           pending_before: pending, pending_after: pendingAfter,
           generation, verified };
}
