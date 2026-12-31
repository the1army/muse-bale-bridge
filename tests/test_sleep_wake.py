#!/usr/bin/env python3
"""Offline tests for the sleep wake-up local side (bridge/sleep_sync).

No network: the worker transport is injected. Temp dirs only.
Run: python3 tests/test_sleep_wake.py
"""
import json
import os
import stat
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.pop("BALE_BOT_TOKEN", None)
os.environ.pop("BALE_QUEUE_SECRET", None)

from bridge.config import Config, ConfigError, validate  # noqa: E402
from bridge.bale import scrub  # noqa: E402
from bridge.sleep_sync import (  # noqa: E402
    DrainedIds, SleepWorkerClient, drain_cloud_queue, generate_secrets,
    load_queue_secret, load_webhook_secret)

PASS = 0


def check(name, cond):
    global PASS
    print(("PASS" if cond else "FAIL"), name)
    if not cond:
        sys.exit(1)
    PASS += 1


TMP = Path(tempfile.mkdtemp(prefix="bale-sleep-test-"))


def make_cfg(**kw):
    kw.setdefault("allowed_user_ids", [424242])
    cfg = Config(bot_token="hsurr:custom.bale-bridge",
                 queue_dir="./queue", base_dir=TMP, **kw)
    return validate(cfg)


# -- config validation ---------------------------------------------------
cfg = make_cfg()
check("sleep wake off by default", cfg.sleep_wake_enabled is False)
try:
    make_cfg(sleep_wake_enabled=True, sleep_worker_url="")
    check("enabled without worker url is fatal", False)
except ConfigError:
    check("enabled without worker url is fatal", True)
try:
    make_cfg(sleep_wake_enabled=True,
             sleep_worker_url="https://x.<YOUR-SUBDOMAIN>.workers.dev")
    check("placeholder worker url is fatal", False)
except ConfigError:
    check("placeholder worker url is fatal", True)
cfg = make_cfg(sleep_wake_enabled=True,
               sleep_worker_url="https://sleep.example.workers.dev/")
check("worker url trailing slash stripped",
      cfg.sleep_worker_url == "https://sleep.example.workers.dev")

# -- secrets file ----------------------------------------------------------
check("no queue secret before generation", load_queue_secret(cfg) == "")
path = generate_secrets(cfg)
check("secrets file mode 0600",
      stat.S_IMODE(path.stat().st_mode) == 0o600)
check("queue secret generated", len(load_queue_secret(cfg)) >= 32)
check("webhook secret generated", len(load_webhook_secret(cfg)) >= 32)
check("queue and webhook secrets differ",
      load_queue_secret(cfg) != load_webhook_secret(cfg))
try:
    generate_secrets(cfg)
    check("secrets generation refuses overwrite", False)
except Exception:
    check("secrets generation refuses overwrite", True)
os.environ["BALE_QUEUE_SECRET"] = "env-secret-test"
check("env queue secret wins", load_queue_secret(cfg) == "env-secret-test")
del os.environ["BALE_QUEUE_SECRET"]

# -- scrubbing -------------------------------------------------------------
check("webhook secret path scrubbed",
      "wh-secret" not in scrub(
          "setWebhook https://x.workers.dev/webhook/wh-secret-123 failed"))
check("bearer scrubbed",
      "q-secret" not in scrub("Authorization: Bearer q-secret-123"))

# -- worker client with injected transport ---------------------------------
calls = []
ROWS = [
    {"id": 1, "update_id": 11, "ts": 1,
     "update": {"update_id": 11, "message": {"message_id": 110,
                "text": "سلام", "from": {"id": 424242},
                "chat": {"id": 424242}}}},
    {"id": 2, "update_id": 12, "ts": 2,
     "update": {"update_id": 12, "message": {"message_id": 120,
                "text": "دوم", "from": {"id": 424242},
                "chat": {"id": 424242}}}},
    {"id": 3, "update_id": None, "ts": 3, "update": None},  # malformed
]


def transport(method, url, headers, body):
    calls.append((method, url, headers,
                  json.loads(body) if body else None))
    if url.endswith("/heartbeat"):
        return 200, json.dumps(
            {"ok": True, "reclaim": "deleted", "pending": 3}).encode()
    if "/queue?after_update_id=0" in url:
        return 200, json.dumps({"ok": True, "rows": ROWS}).encode()
    if "/queue?after_update_id=12" in url:
        return 200, json.dumps({"ok": True, "rows": []}).encode()
    if url.endswith("/queue/ack"):
        ids = json.loads(body)["ids"]
        return 200, json.dumps(
            {"ok": True, "acked": len(ids), "requested": len(ids)}).encode()
    return 404, b'{"ok":false}'


client = SleepWorkerClient(cfg, transport=transport)
hb = client.heartbeat(unanswered_claimed=2)
check("heartbeat reclaim reported", hb["reclaim"] == "deleted")
check("bearer header sent",
      calls[-1][2]["Authorization"].startswith("Bearer "))
check("heartbeat body carries claimed count",
      calls[-1][3] == {"unanswered_claimed": 2, "relay": False})
client.heartbeat(0, last_usage={"text": "🪙 12٪", "ts": 1700000000})
check("heartbeat body carries last usage",
      calls[-1][3]["last_usage"] == {"text": "🪙 12٪", "ts": 1700000000})

handled = []
drained = DrainedIds(cfg.queue_path)
result = drain_cloud_queue(cfg, lambda u: handled.append(u["update_id"]),
                           client=client, drained=drained)
check("drain handled both good rows", handled == [11, 12])
check("drain acked good + malformed rows", result["acked"] == 3)
check("drained ids persisted", 11 in DrainedIds(cfg.queue_path))

# Second drain of the same rows: already-drained, acked, not re-handled.
handled.clear()
result = drain_cloud_queue(cfg, lambda u: handled.append(u["update_id"]),
                           client=client, drained=DrainedIds(cfg.queue_path))
check("redrain does not re-handle", handled == [])
check("redrain still acks", result["acked"] == 3)


# Handler failure leaves the row unacked for the next drain.
def failing_transport(method, url, headers, body):
    if "/queue?after_update_id=0" in url:
        return 200, json.dumps({"ok": True, "rows": [
            {"id": 9, "update_id": 99, "ts": 9,
             "update": {"update_id": 99, "message": {}}}]}).encode()
    if url.endswith("/queue/ack"):
        return 200, json.dumps({"ok": True, "acked": 0}).encode()
    return 200, json.dumps({"ok": True, "rows": []}).encode()


def boom(update):
    raise RuntimeError("handler down")


result = drain_cloud_queue(
    cfg, boom, client=SleepWorkerClient(cfg, transport=failing_transport),
    drained=DrainedIds(cfg.queue_path))
check("handler failure counted", result["failed"] == 1)
check("handler failure not acked", result["acked"] == 0)
check("failed update not marked drained",
      99 not in DrainedIds(cfg.queue_path))

# -- multi-user + sleep is a fatal mismatch, not silent ----------------------
try:
    make_cfg(sleep_wake_enabled=True,
             sleep_worker_url="https://sleep.example.workers.dev",
             multi_user=True, allowed_user_ids=[424242, 515151])
    check("multi_user + sleep rejected", False)
except ConfigError:
    check("multi_user + sleep rejected", True)

# -- cloud ack only after durable local handling (batch file on disk) --------
from bridge.daemon import Daemon  # noqa: E402

class _MockClient:
    def call(self, method, payload=None, timeout=35, retries=None):
        return {"ok": True, "result": {"message_id": 1}}
    def send_message(self, *a, **k):
        return {"ok": True, "result": {"message_id": 1}}
    def send_chat_action(self, *a, **k):
        return {"ok": True}

dcfg = Config(allowed_user_ids=[424242],
              bot_token="hsurr:custom.bale-bridge",
              base_dir=TMP / "drain-batch", queue_dir="./queue",
              attachment_root="outbox", batch_quiet_seconds=60,
              thinking_text="")
(TMP / "drain-batch" / "outbox").mkdir(parents=True, exist_ok=True)
daemon = Daemon(dcfg, client=_MockClient())
ack_seen = []

def drain_transport(method, url, headers, body):
    if "/queue?after_update_id=0" in url:
        return 200, json.dumps({"ok": True, "rows": [
            {"id": 21, "update_id": 777, "ts": 1,
             "update": {"update_id": 777, "message": {
                 "message_id": 70, "text": "پیام خواب",
                 "from": {"id": 424242}, "chat": {"id": 424242}}}}]}).encode()
    if url.endswith("/queue/ack"):
        # At ack time the batched message must already be durable.
        ack_seen.append(len(list(
            (daemon.queue.dir / "batches").glob("*.json"))))
        return 200, json.dumps({"ok": True, "acked": 1}).encode()
    return 200, json.dumps({"ok": True, "rows": []}).encode()

result = drain_cloud_queue(
    dcfg, daemon.handle_update,
    client=SleepWorkerClient(cfg, transport=drain_transport),
    drained=DrainedIds(daemon.queue.dir))
check("sleep drain acks only after batch is durable",
      result["acked"] == 1 and ack_seen == [1])
for b in daemon._batches.values():
    if b.get("timer"):
        b["timer"].cancel()

print(f"ALL PASS ({PASS} checks)")
