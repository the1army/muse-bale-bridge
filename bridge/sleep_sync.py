"""Sleep wake-up sync: local side of the email wake-up path.

While this environment is awake the daemon long-polls Bale directly
(getUpdates) and this module heartbeats the Cloudflare sleep worker
(sleep-worker/worker.js) every ``sleep_heartbeat_seconds`` so the
worker knows Muse is up. When the heartbeat stops (environment
asleep), the worker arms the Bale webhook; updates queue in D1 and a
wake email (no message text) goes to Muse Mail, which wakes the
Muse environment. On wake the daemon heartbeats again (the worker then deletes
the webhook, reclaiming polling) and drains the D1 queue into the
normal local file queue via ``Daemon.handle_update``.

Secrets: the shared QUEUE_SECRET never lives in config.json or chat.
It is read from ``BALE_QUEUE_SECRET`` or from ``secrets.local.json``
(mode 0600, gitignored) next to config.json, as
``{"queue_secret": "..."}``. The same value is entered by the owner
as a Cloudflare Secret on the worker. The Bale bot token and the
Yahoo app password never reach this module.

CLI (activation / diagnostics, run by hand):
  python3 -m bridge.sleep_sync --health
  python3 -m bridge.sleep_sync --heartbeat
  python3 -m bridge.sleep_sync --drain        # needs a daemon-less drain
  python3 -m bridge.sleep_sync --setup        # arm webhook now (sleep test)
  python3 -m bridge.sleep_sync --webhook-off  # back to polling
  python3 -m bridge.sleep_sync --test-wake    # force one wake email
  python3 -m bridge.sleep_sync --gen-secrets  # create secrets.local.json
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets as _secrets
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from .bale import scrub
from .config import Config, load_config
from .queue import atomic_write, load_json

DRAINED_FILE = "sleep-drained.json"
DRAINED_CAP = 2000


class SleepSyncError(RuntimeError):
    pass


def secrets_path(cfg: Config) -> Path:
    return cfg.base_dir / cfg.sleep_secrets_file


def load_queue_secret(cfg: Config) -> str:
    """QUEUE_SECRET from env or secrets.local.json; '' when unset."""
    env = os.environ.get("BALE_QUEUE_SECRET", "").strip()
    if env:
        return env
    data = load_json(secrets_path(cfg), {})
    if isinstance(data, dict):
        value = data.get("queue_secret")
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def generate_secrets(cfg: Config) -> Path:
    """Create secrets.local.json with fresh queue/webhook secrets.

    Refuses to overwrite an existing file. The values are written only
    to that file (0600); the owner copies them into Cloudflare Secrets
    from the file/dashboard, never through chat.
    """
    path = secrets_path(cfg)
    if path.exists():
        raise SleepSyncError(
            f"{path.name} already exists; refusing to overwrite secrets")
    payload = {
        "queue_secret": _secrets.token_urlsafe(32),
        "webhook_secret": _secrets.token_urlsafe(32),
        # Separate secret for the /relay/* endpoints, so the relay
        # path can be rotated without touching the sleep queue path.
        "relay_secret": _secrets.token_urlsafe(32),
    }
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
        f.write("\n")
    os.chmod(path, 0o600)
    return path


def load_webhook_secret(cfg: Config) -> str:
    data = load_json(secrets_path(cfg), {})
    if isinstance(data, dict):
        value = data.get("webhook_secret")
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def load_relay_secret(cfg: Config) -> str:
    """RELAY_SECRET from env or secrets.local.json; falls back to the
    queue secret when no separate relay secret was generated."""
    env = os.environ.get("BALE_RELAY_SECRET", "").strip()
    if env:
        return env
    data = load_json(secrets_path(cfg), {})
    if isinstance(data, dict):
        value = data.get("relay_secret")
        if isinstance(value, str) and len(value.strip()) >= 32:
            return value.strip()
    return load_queue_secret(cfg)


def sign_headers(secret: str, method: str, path: str,
                 body: bytes | None = None,
                 body_sha256: str | None = None) -> dict:
    """HMAC signature headers for one daemon -> worker request.

    Canonical form (worker.js verifyDaemonAuth):
      v1\nMETHOD\npath?query\ntimestamp\nnonce\nsha256(body)
    The nonce is single-use at the worker and the timestamp window
    is 300s, so a captured request cannot be replayed. For uploads
    body_sha256 is the file hash, verified by the worker while the
    bytes stream past."""
    digest = body_sha256 or hashlib.sha256(body or b"").hexdigest()
    ts = str(int(time.time()))
    nonce = _secrets.token_urlsafe(24)
    canonical = "\n".join(
        ["v1", method.upper(), path, ts, nonce, digest])
    sig = hmac.new(secret.encode(), canonical.encode(),
                   hashlib.sha256).hexdigest()
    return {"Authorization": f"Bearer {secret}",
            "X-Bridge-Timestamp": ts,
            "X-Bridge-Nonce": nonce,
            "X-Bridge-Signature": sig}


class SleepWorkerClient:
    """HTTPS client for the sleep worker; transport injectable for tests."""

    def __init__(self, cfg: Config, *, transport=None, timeout: float = 20):
        self.cfg = cfg
        self.base = cfg.sleep_worker_url.rstrip("/")
        self.secret = load_queue_secret(cfg)
        self.timeout = timeout
        self._transport = transport or self._urllib_transport

    def _urllib_transport(self, method: str, url: str, headers: dict,
                          body: bytes | None):
        req = urllib.request.Request(url, data=body, headers=headers,
                                     method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    def request(self, method: str, path: str, payload: dict | None = None):
        if not self.base:
            raise SleepSyncError("sleep_worker_url is not configured")
        if not self.secret:
            raise SleepSyncError(
                "queue secret missing: run --gen-secrets and enter the "
                "same value as the QUEUE_SECRET Cloudflare Secret")
        body = None
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
        headers = {**sign_headers(self.secret, method, path, body),
                   "Accept": "application/json",
                   # Cloudflare's browser-integrity check 403s the default
                   # Python-urllib user agent (error 1010) on workers.dev.
                   "User-Agent": "muse-bale-bridge/1.0"}
        if payload is not None:
            headers["Content-Type"] = "application/json"
        try:
            status, raw = self._transport(
                method, self.base + path, headers, body)
        except Exception as e:  # network down, DNS, TLS: report, no secret
            raise SleepSyncError(
                f"sleep worker unreachable: {scrub(type(e).__name__)}") from e
        try:
            data = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            data = {}
        if status >= 400 or not isinstance(data, dict):
            raise SleepSyncError(
                f"sleep worker {method} {path} -> HTTP {status}")
        return data

    # -- worker endpoints ---------------------------------------------
    def health(self):
        return self.request("GET", "/health")

    def heartbeat(self, unanswered_claimed: int = 0, last_usage=None,
                  relay: bool = False, arm_webhook: bool = False,
                  shared_bubbles=None):
        # relay:true keeps the webhook armed permanently (full relay
        # mode); relay:false is direct mode and reclaims polling.
        # Always sent, so flipping the config flag and restarting is
        # the whole switch/rollback.
        payload = {"unanswered_claimed": int(unanswered_claimed),
                   "relay": bool(relay)}
        if arm_webhook:
            # Startup only: re-register the webhook URL even if meta
            # says armed, so a rotated WEBHOOK_SECRET takes effect on
            # restart instead of at the hourly cron repair.
            payload["arm_webhook"] = True
        if isinstance(last_usage, dict) and last_usage.get("text"):
            payload["last_usage"] = {
                "text": str(last_usage["text"])[:1000],
                "ts": int(last_usage.get("ts") or 0)}
        if isinstance(shared_bubbles, list):
            payload["shared_bubbles"] = shared_bubbles[:20]
        return self.request("POST", "/heartbeat", payload)

    def fetch_queue(self, after_update_id: int = 0, limit: int = 50):
        limit = max(1, min(200, int(limit)))
        data = self.request(
            "GET",
            f"/queue?after_update_id={int(after_update_id)}&limit={limit}")
        rows = data.get("rows")
        return rows if isinstance(rows, list) else []

    def ack(self, row_ids: list[int]):
        acked = 0
        for i in range(0, len(row_ids), 200):
            chunk = row_ids[i:i + 200]
            data = self.request("POST", "/queue/ack", {"ids": chunk})
            acked += int(data.get("acked") or 0)
        return acked

    def setup(self):
        return self.request("POST", "/setup", {})

    def webhook_off(self):
        return self.request("POST", "/webhook-off", {})

    def test_wake(self):
        return self.request("POST", "/test-wake?force=1", {})


class DrainedIds:
    """Persisted set of update_ids already drained from the cloud queue,
    so a transition-race redelivery via getUpdates is never answered
    twice. Bounded like the daemon's seen set."""

    def __init__(self, queue_dir: Path):
        self.path = Path(queue_dir) / DRAINED_FILE
        data = load_json(self.path, {})
        ids = data.get("update_ids") if isinstance(data, dict) else []
        self._ids: list[int] = [i for i in (ids or [])
                                if isinstance(i, int)
                                and not isinstance(i, bool)][-DRAINED_CAP:]
        self._set = set(self._ids)
        self._lock = threading.Lock()

    def __contains__(self, update_id) -> bool:
        return update_id in self._set

    def add_many(self, update_ids) -> None:
        with self._lock:
            changed = False
            for uid in update_ids:
                if isinstance(uid, int) and not isinstance(uid, bool) \
                        and uid not in self._set:
                    self._ids.append(uid)
                    self._set.add(uid)
                    changed = True
            if len(self._ids) > DRAINED_CAP:
                self._ids = self._ids[-DRAINED_CAP:]
                self._set = set(self._ids)
            if changed:
                atomic_write(self.path, {"update_ids": self._ids})


def drain_cloud_queue(cfg: Config, handle_update, *, client=None,
                      drained: DrainedIds | None = None,
                      log=lambda msg: None) -> dict:
    """Move pending cloud rows into the local queue via handle_update.

    A row is acked only after handle_update returns (durable local
    queueing) or when it was already drained before. A handler failure
    leaves the row unacked for the next drain (at-least-once into the
    local queue; the deterministic request id + drained set make the
    visible answer exactly-once).
    """
    client = client or SleepWorkerClient(cfg)
    drained = drained or DrainedIds(cfg.queue_path)
    handled, acked, failed = 0, 0, 0
    after_update_id = 0
    for _page in range(20):  # at most 20*50 = 1000 rows per drain
        rows = client.fetch_queue(
            after_update_id=after_update_id, limit=50)
        if not rows:
            break
        ack_ids: list[int] = []
        handled_uids: list[int] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            row_id = row.get("id")
            update = row.get("update")
            uid = update.get("update_id") if isinstance(update, dict) else None
            if isinstance(uid, int) and not isinstance(uid, bool):
                after_update_id = max(after_update_id, uid)
            if not isinstance(row_id, int) or not isinstance(update, dict) \
                    or not isinstance(uid, int) or isinstance(uid, bool):
                # Malformed row can never be handled; ack it away so it
                # does not wedge the queue, and say so in the log.
                log(f"sleep drain: dropping malformed cloud row id={row_id}")
                if isinstance(row_id, int):
                    ack_ids.append(row_id)
                continue
            if uid in drained:
                ack_ids.append(row_id)
                continue
            try:
                # Pass the sleep worker's status bubble id when the
                # handler accepts it, so the daemon adopts that one
                # bubble instead of sending a second.
                import inspect
                if "status_message_id" in inspect.signature(
                        handle_update).parameters:
                    handle_update(
                        update,
                        status_message_id=row.get("status_message_id"))
                else:
                    handle_update(update)
            except Exception as e:
                failed += 1
                log(f"sleep drain: handle failed update={uid}: "
                    f"{scrub(str(e))[:160]}")
                continue
            handled += 1
            handled_uids.append(uid)
            ack_ids.append(row_id)
        if handled_uids:
            drained.add_many(handled_uids)
        if ack_ids:
            acked += client.ack(ack_ids)
        if len(rows) < 50:
            break
    return {"handled": handled, "acked": acked, "failed": failed}


class SleepSyncThread(threading.Thread):
    """Heartbeat + periodic drain while the daemon runs.

    The first heartbeat after sleep makes the worker delete the Bale
    webhook (reclaim polling); the first drain then empties the cloud
    queue. Failures are logged and retried next tick, never fatal:
    the awake polling path must keep working if Cloudflare is down.
    """

    def __init__(self, cfg: Config, handle_update, *, log,
                 unanswered_claimed=lambda: 0, last_usage=lambda: None,
                 shared_bubbles=lambda: [],
                 client=None,
                 drained: DrainedIds | None = None,
                 relay: bool = False, drain_enabled: bool = True):
        super().__init__(daemon=True, name="sleep-sync")
        self.cfg = cfg
        self.handle_update = handle_update
        self.log = log
        self.unanswered_claimed = unanswered_claimed
        self.last_usage = last_usage
        self.shared_bubbles = shared_bubbles
        self.client = client or SleepWorkerClient(cfg)
        self.drained = drained or DrainedIds(cfg.queue_path)
        # Relay mode: delivery is the WebSocket push, so this thread
        # only heartbeats (awake lease, usage sync, webhook repair)
        # and never polls the cloud queue.
        self.relay = relay
        self.drain_enabled = drain_enabled
        self._stop_event = threading.Event()

    def stop(self) -> None:
        self._stop_event.set()

    def tick(self, *, drain: bool = True) -> dict:
        result = {}
        try:
            try:
                usage = self.last_usage()
            except Exception:
                usage = None
            try:
                bubbles = self.shared_bubbles()
            except Exception:
                bubbles = []
            result["heartbeat"] = self.client.heartbeat(
                self.unanswered_claimed(), last_usage=usage,
                relay=self.relay, shared_bubbles=bubbles)
        except Exception as e:
            self.log(f"sleep heartbeat failed: {scrub(str(e))[:160]}")
            result["heartbeat_error"] = True
        if drain and self.drain_enabled:
            try:
                result["drain"] = drain_cloud_queue(
                    self.cfg, self.handle_update, client=self.client,
                    drained=self.drained, log=self.log)
            except Exception as e:
                self.log(f"sleep drain failed: {scrub(str(e))[:160]}")
                result["drain_error"] = True
        return result

    def run(self) -> None:
        # Immediate heartbeat+drain on daemon start: this is the wake
        # path (webhook reclaim + queued sleep messages).
        self.tick(drain=True)
        last_drain = time.time()
        while not self._stop_event.wait(self.cfg.sleep_heartbeat_seconds):
            due = time.time() - last_drain >= self.cfg.sleep_drain_seconds
            self.tick(drain=due)
            if due:
                last_drain = time.time()


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    cfg = load_config()
    try:
        if "--gen-secrets" in argv:
            path = generate_secrets(cfg)
            print(f"created {path} (mode 0600). Enter queue_secret and "
                  "webhook_secret from that file as Cloudflare Secrets "
                  "QUEUE_SECRET / WEBHOOK_SECRET in the dashboard; "
                  "never paste them in chat.")
            return 0
        client = SleepWorkerClient(cfg)
        if "--health" in argv:
            print(json.dumps(client.health(), ensure_ascii=False, indent=2))
        elif "--heartbeat" in argv:
            print(json.dumps(
                client.heartbeat(relay=cfg.relay_enabled),
                ensure_ascii=False))
        elif "--setup" in argv:
            print(json.dumps(client.setup(), ensure_ascii=False))
        elif "--webhook-off" in argv:
            print(json.dumps(client.webhook_off(), ensure_ascii=False))
        elif "--test-wake" in argv:
            print(json.dumps(client.test_wake(), ensure_ascii=False))
        elif "--drain" in argv:
            # Daemon-less drain still needs the real handler (media,
            # batching, local commands), so build a Daemon object
            # without running its poll loop.
            from .daemon import Daemon
            daemon = Daemon(cfg)
            result = drain_cloud_queue(
                cfg, daemon.handle_update, client=client,
                drained=DrainedIds(cfg.queue_path), log=daemon.log)
            print(json.dumps(result, ensure_ascii=False))
        else:
            print(__doc__.split("CLI", 1)[-1].strip(), file=sys.stderr)
            return 2
    except SleepSyncError as e:
        print(f"sleep-sync: {scrub(str(e))}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
