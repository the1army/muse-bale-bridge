#!/usr/bin/env python3
"""Offline tests for full-relay mode (bridge/relay + daemon rows).

No network: RelayClient transport is injected, WebSocket frames are
unit-tested, and the daemon row handler runs against a fake client
in a temp dir. Run: python3 tests/test_relay.py
"""
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.pop("BALE_BOT_TOKEN", None)
os.environ.pop("BALE_QUEUE_SECRET", None)

from bridge.config import Config, ConfigError, validate  # noqa: E402
from bridge.daemon import Daemon  # noqa: E402
from bridge.relay import (  # noqa: E402
    FrameDecoder, RelayClient, RelaySyncThread, encode_frame, make_client)
from bridge.sleep_sync import generate_secrets  # noqa: E402

PASS = 0


def check(name, cond):
    global PASS
    print(("PASS" if cond else "FAIL"), name)
    if not cond:
        sys.exit(1)
    PASS += 1


TMP = Path(tempfile.mkdtemp(prefix="bale-relay-test-"))
OWNER = 424242


def make_cfg(**kw):
    kw.setdefault("allowed_user_ids", [OWNER])
    kw.setdefault("queue_dir", "./queue")
    kw.setdefault("base_dir", TMP)
    return validate(Config(**kw))


# -- config ---------------------------------------------------------------
check("relay off by default", make_cfg(bot_token="hsurr:x").relay_enabled
      is False)
try:
    make_cfg(bot_token="", relay_enabled=True)
    check("relay without sleep worker is fatal", False)
except ConfigError:
    check("relay without sleep worker is fatal", True)
cfg = make_cfg(bot_token="", relay_enabled=True, sleep_wake_enabled=True,
               sleep_worker_url="https://relay.example.workers.dev",
               batch_quiet_seconds=0)
check("relay needs no bot token", cfg.relay_enabled is True)
try:
    make_cfg(bot_token="garbage", relay_enabled=True,
             sleep_wake_enabled=True,
             sleep_worker_url="https://relay.example.workers.dev")
    check("relay with malformed token is fatal", False)
except ConfigError:
    check("relay with malformed token is fatal", True)
generate_secrets(cfg)
check("make_client picks relay transport",
      isinstance(make_client(cfg), RelayClient))
direct_cfg = make_cfg(bot_token="hsurr:custom.bale-bridge")
check("make_client picks direct transport",
      not isinstance(make_client(direct_cfg), RelayClient))

# -- RelayClient over injected transport -----------------------------------
calls = []


def transport_ok(method, url, headers, body, timeout):
    calls.append((method, url, headers, json.loads(body)))
    return 200, json.dumps(
        {"ok": True, "result": {"message_id": 77}}).encode()


client = RelayClient(cfg, transport=transport_ok, sleep=lambda s: None)
r = client.send_message(OWNER, "سلام")
check("relay sendMessage ok", r["ok"] and r["result"]["message_id"] == 77)
check("relay hits worker only, never tapi.bale.ai",
      calls[-1][1].startswith("https://relay.example.workers.dev/relay/api"))
check("relay sends bearer secret + idempotency key",
      calls[-1][2]["Authorization"].startswith("Bearer ")
      and len(calls[-1][3]["idempotency_key"]) >= 8)
check("relay payload method/params",
      calls[-1][3]["method"] == "sendMessage"
      and calls[-1][3]["params"]["chat_id"] == OWNER)

# Retry reuses the same idempotency key (no duplicate send).
attempts = {"n": 0}
keys = []


def transport_flaky(method, url, headers, body, timeout):
    attempts["n"] += 1
    keys.append(json.loads(body)["idempotency_key"])
    if attempts["n"] == 1:
        raise ConnectionError("boom")
    return 200, json.dumps({"ok": True, "result": True}).encode()


client = RelayClient(cfg, transport=transport_flaky, sleep=lambda s: None)
r = client.call("deleteMessage", {"chat_id": OWNER, "message_id": 5})
check("relay retry after network error succeeds", r["ok"])
check("relay retry reuses idempotency key",
      len(keys) == 2 and keys[0] == keys[1])

# send_message (retry_only_429) also retries a lost relay response
# under the same idempotency key — a transient disconnect must not
# lose the reply (live /ping regression).
attempts = {"n": 0}
keys = []
client = RelayClient(cfg, transport=transport_flaky, sleep=lambda s: None)
r = client.send_message(OWNER, "🏓 pong")
check("relay send_message retries network error", r["ok"])
check("relay send_message retry reuses idempotency key",
      len(keys) == 2 and keys[0] == keys[1])

# In-progress 409 waits for the stored result under the same key.
seq = iter([
    (409, {"ok": False, "error_code": 409, "description": "in-progress"}),
    (200, {"ok": True, "result": {"message_id": 78}, "deduped": True}),
])
client = RelayClient(
    cfg, sleep=lambda s: None,
    transport=lambda *a: (lambda t: (t[0], json.dumps(t[1]).encode()))(
        next(seq)))
r = client.send_message(OWNER, "دوباره نه")
check("relay in-progress resolves to stored result",
      r["ok"] and r["result"]["message_id"] == 78)

# Uncertain 409 never resends.
client = RelayClient(
    cfg, sleep=lambda s: None,
    transport=lambda *a: (409, json.dumps(
        {"ok": False, "error_code": 409,
         "description": "idempotency-uncertain"}).encode()))
r = client.send_message(OWNER, "نامطمئن")
check("relay uncertain is returned, not retried",
      not r["ok"] and r["error_code"] == 409)

# send_file size cap before any network.
big = TMP / "big.bin"
big.write_bytes(b"x" * 64)
client = RelayClient(cfg, transport=transport_ok, sleep=lambda s: None)
client.max_upload_bytes = 10
r = client.send_file(OWNER, "document", big)
check("relay upload cap enforced locally", r["error_code"] == 413)

# -- WebSocket frames -------------------------------------------------------
frame = encode_frame(b"hello", mask_key=b"\x01\x02\x03\x04")
check("client frame is masked", frame[1] & 0x80)
dec = FrameDecoder()
check("masked frame round-trips",
      dec.feed(frame) == [(0x1, b"hello")])
# Server frame (unmasked), fragmented, split across feeds.
def server_frame(payload, opcode=0x1, fin=True):
    head = bytes([(0x80 if fin else 0) | opcode, len(payload)])
    return head + payload


dec = FrameDecoder()
out = dec.feed(server_frame(b"hel", fin=False))
out += dec.feed(server_frame(b"lo", opcode=0x0)[:2])
check("fragment waits for completion", out == [])
out = dec.feed(server_frame(b"lo", opcode=0x0)[2:])
check("fragmented message reassembled", out == [(0x1, b"hello")])
dec = FrameDecoder()
check("ping frame surfaced", dec.feed(server_frame(b"p", opcode=0x9))
      == [(0x9, b"p")])
long_payload = b"x" * 70000
dec = FrameDecoder()
big_frame = bytes([0x81, 127]) + len(long_payload).to_bytes(8, "big") \
    + long_payload
check("64-bit length frame decoded",
      dec.feed(big_frame) == [(0x1, long_payload)])

# -- daemon relay row handling ----------------------------------------------
sent = []


class FakeRelayClient:
    def call(self, method, payload=None, **kw):
        sent.append((method, payload))
        return {"ok": True, "result": {"message_id": 900}}

    def send_message(self, chat_id, text, **kw):
        sent.append(("sendMessage", {"chat_id": chat_id, "text": text}))
        return {"ok": True, "result": {"message_id": 901}}

    def send_chat_action(self, chat_id, action="typing", thread=None):
        return {"ok": True, "result": True}

    def answer_callback_query(self, cid, text=None, show_alert=False):
        sent.append(("answerCallbackQuery", {"id": cid, "text": text}))
        return {"ok": True, "result": True}

    def edit_message_text(self, chat_id, mid, text, **kw):
        return {"ok": True, "result": {"message_id": mid}}

    def download_file(self, file_id, dest, max_bytes):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"img")
        return {"ok": True, "path": str(dest), "bytes": 3}


daemon = Daemon(cfg, client=FakeRelayClient())


def row(uid, text, **extra):
    return {"id": uid, "update_id": uid, "status_message_id": None,
            "update": {"update_id": uid, "message": {
                "message_id": uid * 10, "date": 1798620000, "text": text,
                "from": {"id": OWNER}, "chat": {"id": OWNER,
                                                "type": "private"},
                **extra}}}


check("relay row text acked after queueing",
      daemon.handle_relay_row(row(1001, "پیام واسطه")) is True)
reqs = daemon.queue.pending_requests()
check("relay row queued locally", len(reqs) == 1)
check("relay redelivery acked without double-queue",
      daemon.handle_relay_row(row(1001, "پیام واسطه")) is True
      and len(daemon.queue.pending_requests()) == 1)
check("relay local command answered by daemon",
      daemon.handle_relay_row(row(1002, "/ping")) is True
      and any(m == "sendMessage" and "pong" in p["text"]
              for m, p in sent))
check("relay malformed row acked away",
      daemon.handle_relay_row({"id": 9, "update": None}) is True)
check("relay stranger row acked, nothing queued",
      daemon.handle_relay_row(
          {"id": 1003, "update": {"update_id": 1003, "message": {
              "message_id": 1, "text": "hi", "from": {"id": 999},
              "chat": {"id": 999, "type": "private"}}}}) is True
      and len(daemon.queue.pending_requests()) == 1)
# Status bubble adopted from the worker row, not re-sent.
sent.clear()
r = row(1004, "با حباب")
r["status_message_id"] = 4242
daemon.handle_relay_row(r)
check("worker status bubble adopted in relay mode",
      not any(m == "sendMessage" and "پیامت رسید" in p["text"]
              for m, p in sent))
# Cancel callback through relay clears pending work.
cancel_row = {"id": 1005, "update_id": 1005, "status_message_id": None,
              "update": {"update_id": 1005, "callback_query": {
                  "id": "cb1", "data": "__cancel__",
                  "from": {"id": OWNER},
                  "message": {"message_id": 4242,
                              "chat": {"id": OWNER}}}}}
check("relay glass cancel acked",
      daemon.handle_relay_row(cancel_row) is True)
check("relay glass cancel cleared queue",
      len(daemon.queue.pending_requests()) == 0)

# -- RelaySyncThread with a fake socket --------------------------------------
class FakeSocket:
    def __init__(self, messages):
        self.messages = list(messages)
        self.sent = []

    def connect(self):
        pass

    def send_json(self, data):
        self.sent.append(data)

    def send_text(self, text):
        self.sent.append(text)

    def recv_message(self, timeout):
        if self.messages:
            return self.messages.pop(0)
        raise ConnectionError("done")

    def close(self):
        pass


handled = []
fake = FakeSocket([json.dumps({"type": "rows", "rows": [
    {"id": 1}, {"id": 2}]})])
thread = RelaySyncThread(
    cfg, lambda r: handled.append(r["id"]) or True,
    log=lambda m: None, secret="test-secret",
    socket_factory=lambda: fake)
thread._stop_event.wait = lambda t: True  # one pass, no reconnect loop
thread.run()
check("relay thread handles rows in order", handled == [1, 2])
check("relay thread acks handled rows",
      {"type": "ack", "ids": [1, 2]} in fake.sent)
check("relay thread pulls on connect",
      {"type": "pull"} in fake.sent)

# -- signed requests (HMAC + nonce + timestamp) ------------------------------
import hashlib as _hashlib
import hmac as _hmac

from bridge.sleep_sync import sign_headers  # noqa: E402

_h = sign_headers("s" * 40, "POST", "/relay/api", b"{}")
_canonical = "\n".join(
    ["v1", "POST", "/relay/api", _h["X-Bridge-Timestamp"],
     _h["X-Bridge-Nonce"], _hashlib.sha256(b"{}").hexdigest()])
check("sign_headers HMAC canonical form",
      _h["X-Bridge-Signature"] == _hmac.new(
          ("s" * 40).encode(), _canonical.encode(),
          _hashlib.sha256).hexdigest())
check("sign_headers nonce unique per request",
      sign_headers("s" * 40, "GET", "/queue")["X-Bridge-Nonce"]
      != sign_headers("s" * 40, "GET", "/queue")["X-Bridge-Nonce"])
check("relay client requests carry signature headers",
      all(k in calls[0][2] for k in
          ("X-Bridge-Timestamp", "X-Bridge-Nonce", "X-Bridge-Signature")))

# -- crash boundaries ---------------------------------------------------------
# (a) Crash after WS send, before local save: handler raises, row is
# NOT acked, redelivery on reconnect handles it exactly once.
crash_state = {"fail": True}
handled2 = []


def crashy_handler(r):
    if crash_state["fail"]:
        raise RuntimeError("crash before local save")
    handled2.append(r["id"])
    return True


fake_a = FakeSocket([json.dumps({"type": "rows", "rows": [{"id": 7}]})])
t_a = RelaySyncThread(cfg, crashy_handler, log=lambda m: None,
                      secret="x" * 40, socket_factory=lambda: fake_a)
t_a._stop_event.wait = lambda t: True
t_a.run()
check("crash before local save: no ack sent",
      not any(isinstance(m, dict) and m.get("type") == "ack"
              for m in fake_a.sent))
crash_state["fail"] = False
fake_b = FakeSocket([json.dumps({"type": "rows", "rows": [{"id": 7}]})])
t_b = RelaySyncThread(cfg, crashy_handler, log=lambda m: None,
                      secret="x" * 40, socket_factory=lambda: fake_b)
t_b._stop_event.wait = lambda t: True
t_b.run()
check("redelivery after crash handled + acked once",
      handled2 == [7]
      and {"type": "ack", "ids": [7]} in fake_b.sent)

# (b) Crash after local save, before ack: the same row redelivers to
# a fresh daemon over the same queue dir; seen-set dedupe acks it
# without a second request. (Row 1004 was queued above, then the
# cancel cleared requests; use a fresh row here.)
check("pre-ack crash row queued",
      daemon.handle_relay_row(row(2001, "قبل از ack")) is True)
n_reqs = len(daemon.queue.pending_requests())
daemon2 = Daemon(cfg, client=FakeRelayClient())
check("post-save pre-ack redelivery deduped by fresh daemon",
      daemon2.handle_relay_row(row(2001, "قبل از ack")) is True
      and len(daemon2.queue.pending_requests()) == n_reqs)

# -- download truncated mid-stream: no partial file lands --------------------
class _FakeResp:
    status = 200

    def __init__(self, chunks, declared, headers=None):
        self._chunks = list(chunks)
        self._declared = declared
        self._headers = headers or {}

    def getheader(self, name):
        if name in self._headers:
            return self._headers[name]
        return self._declared if name == "Content-Length" else None

    def read(self, n=-1):
        return self._chunks.pop(0) if self._chunks else b""


class _FakeConn:
    def __init__(self, resp):
        self._resp = resp
        self.headers = {}

    def request(self, method, target, headers=None):
        self.headers = headers or {}

    def getresponse(self):
        return self._resp

    def close(self):
        pass


dl_client = RelayClient(cfg, transport=transport_ok,
                        sleep=lambda s: None)
dl_client.download_retry_seconds = 0  # refusal tests: no retry window
dl_client.secret = "d" * 40
dest = TMP / "media" / "voice.ogg"
dl_client._connection = lambda timeout: (
    _FakeConn(_FakeResp([b"x" * 40], "100")),
    type("P", (), {"path": ""})())
res = dl_client.download_file("file-id-1", dest, 20 * 1024 * 1024)
check("truncated download refused", res["ok"] is False
      and "truncated" in res["description"])
check("truncated download leaves no partial file",
      not dest.exists()
      and not list(dest.parent.glob(".voice.ogg.*.tmp")))
dl_client._connection = lambda timeout: (
    _FakeConn(_FakeResp([b"x" * 40], None)),
    type("P", (), {"path": ""})())
res = dl_client.download_file("file-id-1", dest, 20 * 1024 * 1024)
check("download without content-length refused",
      res["ok"] is False and "truncated" in res["description"]
      and not dest.exists())
dl_client._connection = lambda timeout: (
    _FakeConn(_FakeResp([b"x" * 60, b"y" * 40], "100")),
    type("P", (), {"path": ""})())
res = dl_client.download_file("file-id-1", dest, 20 * 1024 * 1024)
check("complete download lands whole",
      res["ok"] is True and dest.stat().st_size == 100)

# -- large download: parallel verified segments ------------------------------
seg_client = RelayClient(cfg, transport=transport_ok)
seg_client.secret = "s" * 40
seg_client._SEGMENT_BYTES = 40
_full = bytes(range(100))


class _SegConn:
    def __init__(self):
        self._resp = None

    def request(self, method, target, headers=None):
        import urllib.parse as _up
        q = _up.parse_qs(_up.urlparse(target).query)
        start, end = int(q["start"][0]), int(q["end"][0])
        end = min(end, 99)
        data = _full[start:end + 1]
        self._resp = _FakeResp(
            [data], str(len(data)),
            {"X-Bridge-File-Size": str(len(data)),
             "X-Bridge-Total-Size": "100"})
        self._resp.status = 206

    def getresponse(self):
        return self._resp

    def close(self):
        pass


seg_client._connection = lambda timeout: (
    _SegConn(), type("P", (), {"path": ""})())
seg_dest = TMP / "media" / "big.bin"
res = seg_client.download_file("file-id-2", seg_dest, 20 * 1024 * 1024)
check("segmented download assembles whole file",
      res["ok"] is True and seg_dest.read_bytes() == _full)

# -- upload carries signed content hash ---------------------------------------
up_client = RelayClient(cfg, transport=transport_ok)
up_client.secret = "u" * 40
src = TMP / "photo.jpg"
src.write_bytes(b"jpeg-bytes" * 1000)
captured = {}


class _FakeUploadConn:
    def putrequest(self, method, target):
        captured["target"] = target

    def putheader(self, k, v):
        captured.setdefault("headers", {})[k] = v

    def endheaders(self):
        pass

    def send(self, chunk):
        captured["sent"] = captured.get("sent", 0) + len(chunk)

    def getresponse(self):
        return _FakeResp(
            [json.dumps({"ok": True,
                         "result": {"message_id": 5}}).encode()], None)

    def close(self):
        pass


up_client._connection = lambda timeout: (
    _FakeUploadConn(), type("P", (), {"path": ""})())
res = up_client.send_file(OWNER, "photo", src)
check("upload ok via fake connection", res["ok"] is True)
check("upload content hash header matches file",
      captured["headers"].get("X-Bridge-Content-Sha256")
      == _hashlib.sha256(src.read_bytes()).hexdigest())
check("upload signed + streamed whole file",
      "X-Bridge-Signature" in captured["headers"]
      and captured["sent"] == src.stat().st_size)


# -- slow large download: long socket timeout + whole-file retry -------------
retry_client = RelayClient(cfg, transport=transport_ok,
                           sleep=lambda s: None)
retry_client.secret = "r" * 40
_attempts = {"n": 0, "timeouts": []}
def _retry_conn(timeout):
    _attempts["n"] += 1
    _attempts["timeouts"].append(timeout)
    if _attempts["n"] == 1:
        return (_FakeConn(_FakeResp([b"x" * 40], "100")),
                type("P", (), {"path": ""})())
    return (_FakeConn(_FakeResp([b"x" * 100], "100")),
            type("P", (), {"path": ""})())
retry_client._connection = _retry_conn
retry_dest = TMP / "media" / "retry.bin"
res = retry_client.download_file("file-id-3", retry_dest, 20 * 1024 * 1024)
check("truncated download retried whole and lands complete",
      res["ok"] is True and retry_dest.stat().st_size == 100
      and _attempts["n"] == 2)
check("download socket timeout covers slow buffered transfer",
      _attempts["timeouts"] and min(_attempts["timeouts"]) >= 600)


# -- long background retry: progress, cancel, window -------------------------
check("download retry window defaults to 30 minutes",
      make_cfg(bot_token="123456:abcdefghijklmnopqrstuvwxyz0123456789")
      .download_retry_seconds == 1800)
long_client = RelayClient(cfg, transport=transport_ok,
                          sleep=lambda s: None)
long_client.secret = "l" * 40
long_attempts = {"n": 0}
def _long_conn(timeout):
    long_attempts["n"] += 1
    if long_attempts["n"] <= 4:
        return (_FakeConn(_FakeResp([b"x" * 40], "100")),
                type("P", (), {"path": ""})())
    return (_FakeConn(_FakeResp([b"x" * 100], "100")),
            type("P", (), {"path": ""})())
long_client._connection = _long_conn
progress_seen = []
res = long_client.download_file(
    "file-id-4", TMP / "media" / "long.bin", 20 * 1024 * 1024,
    progress=lambda attempt, wait: progress_seen.append(attempt))
check("cut download keeps retrying past 3 attempts and lands",
      res["ok"] is True and long_attempts["n"] == 5)
check("each retry is reported for the status bubble",
      progress_seen == [2, 3, 4, 5])

cancel_client = RelayClient(cfg, transport=transport_ok,
                            sleep=lambda s: None)
cancel_client.secret = "c" * 40
cancel_client._connection = lambda timeout: (
    _FakeConn(_FakeResp([b"x" * 40], "100")),
    type("P", (), {"path": ""})())
res = cancel_client.download_file(
    "file-id-5", TMP / "media" / "cancel.bin", 20 * 1024 * 1024,
    should_continue=lambda: False)
check("owner cancel stops the download retry loop",
      res["ok"] is False and res.get("cancelled") is True
      and not (TMP / "media" / "cancel.bin").exists())

# -- set_profile_photo rides the relay upload path ---------------------------
pp_client = RelayClient(cfg, transport=transport_ok, sleep=lambda s: None)
pp_client.secret = "p" * 40
pp_captured = {}
def _pp_upload(query, path, size, mime, file_sha256=""):
    pp_captured.update(query=query, size=size, mime=mime,
                       sha=file_sha256)
    return {"ok": True, "result": True}
pp_client._upload_once = _pp_upload
res = pp_client.set_profile_photo(src)
check("set_profile_photo ok via relay upload", res["ok"] is True)
check("set_profile_photo method + owner gate + hash",
      pp_captured["query"]["method"] == "setMyProfilePhoto"
      and pp_captured["query"]["chat_id"] == OWNER
      and pp_captured["sha"]
      == _hashlib.sha256(src.read_bytes()).hexdigest())

print(f"ALL PASS ({PASS} checks)")
