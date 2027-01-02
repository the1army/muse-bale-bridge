#!/usr/bin/env python3
"""Offline tests: no network, no real token, temp dirs only.

Run: python3 tests/test_bridge.py   (or python3 -m pytest tests/)
"""
import json
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.pop("BALE_BOT_TOKEN", None)

from bridge.config import Config, ConfigError, load_config, validate
from bridge.daemon import Daemon
from bridge.queue import FileQueue, atomic_write, load_json
from bridge.bale import BaleClient, build_file_url, build_url, escape_bale_markdown, scrub
from bridge.textutil import rtl_wrap, split_text, truncate_caption, utf16_len

PASS = 0


def check(name, cond):
    global PASS
    print(("PASS" if cond else "FAIL"), name)
    if not cond:
        sys.exit(1)
    PASS += 1


def raises(fn):
    try:
        fn()
        return False
    except ConfigError:
        return True


TMP = Path(tempfile.mkdtemp(prefix="bridge-v2-test-"))
TOKEN = "123456789:" + "A" * 35
SURROGATE = "hsurr:example:placeholder"

# --- surrogate URL building (the v1 patch, now first-class) -------------
check("raw token url", build_url(TOKEN, "getMe")
      == f"https://tapi.bale.ai/bot{TOKEN}/getMe")
check("surrogate url unquoted segment",
      build_url(SURROGATE, "getUpdates")
      == f"https://tapi.bale.ai/bot{SURROGATE}/getUpdates")
check("surrogate file url",
      build_file_url(SURROGATE, "photos/x.jpg")
      == f"https://tapi.bale.ai/file/bot{SURROGATE}/photos/x.jpg")
check("scrub surrogate", SURROGATE not in scrub(f"err bot{SURROGATE}/getMe", SURROGATE))
check("scrub raw token", TOKEN not in scrub(f"token={TOKEN}", TOKEN))

# --- config ---------------------------------------------------------------
cfg_file = TMP / "config.json"
cfg_file.write_text(json.dumps({"allowed_user_ids": [111], "bot_token": SURROGATE,
                                "rich_rtl": True}))
cfg = load_config(cfg_file)
check("surrogate config loads", cfg.bot_token == SURROGATE and cfg.rich_rtl)
check("placeholder rejected", raises(
    lambda: validate(Config(allowed_user_ids=[1], bot_token="PUT_YOUR_TOKEN"))))
check("empty allowlist rejected", raises(
    lambda: validate(Config(allowed_user_ids=[], bot_token=TOKEN))))
check("string id rejected", raises(
    lambda: validate(Config(allowed_user_ids=["111"], bot_token=TOKEN))))
check("chat allowlist", cfg.chat_allowed(111) and not cfg.chat_allowed(999)
      and not cfg.chat_allowed("111"))

# --- text splitting / RTL ---------------------------------------------------
check("short text one chunk", split_text("hello") == ["hello"])
long_fa = "سلام دنیا، این یک متن طولانی است. " * 400
chunks = split_text(long_fa)
check("long fa splits within limit",
      len(chunks) > 1 and all(utf16_len(c) <= 3900 for c in chunks))
check("emoji utf16 limit",
      all(utf16_len(c) <= 100 for c in split_text("😀" * 500, limit=100)))
check("no text lost", "".join(split_text("a b " * 3000)).replace(" ", "")
      == ("a b " * 3000).replace(" ", "").replace("\n", ""))
check("caption truncated", utf16_len(truncate_caption("x" * 3000)) <= 1024)
check("rtl wrap fa", rtl_wrap("سلام").startswith("‏"))
check("rtl wrap leaves latin", rtl_wrap("hello") == "hello")

# --- queue: atomic, claims, stale recovery, dedupe state, cancel ------------
q = FileQueue(TMP / "queue")
rid = str(uuid.uuid4())
q.put_request({"id": rid, "chat_id": 111, "text": "hi"})
check("request on disk", load_json(q.request_path(rid))["text"] == "hi")
check("claim once", q.claim(rid, 300) and not q.claim(rid, 300))
# expire the lease -> stale-claim recovery
claim_file = q.dir / "claims" / f"{rid}.claim"
old = time.time() - 1000
os.utime(claim_file, (old, old))
check("stale claim recovered", q.claim(rid, 300))
atomic_write(q.reply_path(rid), {"text": "done"})
os.utime(claim_file, (old, old))
check("no reclaim after reply", not q.claim(rid, 300))
q.save_state(42, [1, 2, 3])
check("state roundtrip", q.load_state() == {"offset": 42, "seen_update_ids": [1, 2, 3]})
rid2 = str(uuid.uuid4())
q.put_request({"id": rid2, "chat_id": 111, "text": "x", "media_pending": True})
check("media-pending skipped by hook claims", rid2 not in q.claim_pending(2, 300))
check("cancel tombstone", len(q.cancel_all(111)) >= 1 and q.is_cancelled(rid2))

# --- bale client retry/backoff (mock transport) --------------------------
calls = {"n": 0}


class FakeResp:
    def __init__(self, body):
        self._body = json.dumps(body).encode()

    def read(self, n=-1):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def flaky_opener(req, timeout=None):
    calls["n"] += 1
    if calls["n"] < 3:
        raise ConnectionError("boom")
    return FakeResp({"ok": True, "result": {"id": 1}})


sleeps = []
client = BaleClient(SURROGATE, opener=flaky_opener, sleep=sleeps.append,
                        backoff_base=0.01)
r = client.call("getMe", {})
check("retry then success", r.get("ok") and calls["n"] == 3 and len(sleeps) == 2)


def conflict_opener(req, timeout=None):
    return FakeResp({"ok": False, "error_code": 409, "description": "Conflict"})


client2 = BaleClient(TOKEN, opener=conflict_opener, sleep=sleeps.append)
check("409 returned immediately",
      client2.call("getUpdates", {}).get("error_code") == 409)


def rate_opener(req, timeout=None):
    rate_opener.n += 1
    if rate_opener.n == 1:
        return FakeResp({"ok": False, "error_code": 429,
                         "parameters": {"retry_after": 2}})
    return FakeResp({"ok": True, "result": True})


rate_opener.n = 0
sleeps.clear()
client3 = BaleClient(TOKEN, opener=rate_opener, sleep=sleeps.append)
check("429 honours retry_after",
      client3.call("sendMessage", {}).get("ok") and sleeps and sleeps[0] >= 2)

# --- daemon with mock client: queue, dedupe shape, delivery, allowlist -------
sent = []


class MockClient:
    def call(self, method, payload=None, timeout=35, multipart=None, retries=None):
        sent.append((method, payload))
        return {"ok": True, "result": {"message_id": 7}}

    def send_message(self, chat_id, text, thread=None, reply_to=None, reply_markup=None, rich=False):
        sent.append(("sendMessage", {"chat_id": chat_id, "text": text}))
        return {"ok": True, "result": {"message_id": 7}}

    def send_chat_action(self, chat_id, action="typing", thread=None):
        sent.append(("sendChatAction", {"chat_id": chat_id}))
        return {"ok": True}

    def send_file(self, chat_id, kind, path, caption=None, thread=None, reply_markup=None, rich=False):
        sent.append(("sendFile", {"chat_id": chat_id, "kind": kind}))
        return {"ok": True, "result": {"message_id": 8}}


dcfg = Config(allowed_user_ids=[111], bot_token=SURROGATE, rich_rtl=True,
              base_dir=TMP, queue_dir="./queue2", attachment_root="outbox",
              batch_quiet_seconds=0)
daemon = Daemon(dcfg, client=MockClient())
daemon.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                       "message_id": 1, "text": "سلام ایتاچی"})
pending = daemon.queue.pending_requests()
check("message queued", len(pending) == 1)
req = load_json(pending[0])
check("request shape", req["text"] == "سلام ایتاچی" and req["chat_id"] == 111)
check("typing sent", any(m == "sendChatAction" for m, _ in sent))
daemon.handle_message({"chat": {"id": 999}, "from": {"id": 999},
                       "message_id": 2, "text": "spam"})
check("stranger ignored", len(daemon.queue.pending_requests()) == 1)
# reply delivery + cleanup
atomic_write(daemon.queue.reply_path(req["id"]), {"text": "سلام موری 🗿"})
daemon.deliver_file(daemon.queue.reply_path(req["id"]), is_reply=True)
check("reply delivered + cleaned",
      not daemon.queue.reply_path(req["id"]).exists()
      and not daemon.queue.request_path(req["id"]).exists()
      and any(m == "sendMessage" and "سلام موری" in p["text"] for m, p in sent))
# non-allowlist outbound parked, never sent
sent.clear()
bad = daemon.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(bad, {"chat_id": 999, "text": "spam"})
daemon.deliver_file(bad, is_reply=False)
check("non-allowlist parked", not bad.exists()
      and (daemon.queue.dir / "failed" / bad.name).exists() and not sent)
# regression (live incident, 2027-01-02): an outbound record WITHOUT
# chat_id was parked as non-allowlisted, then the notice sweep
# defaulted the missing chat to the owner and sent a bogus
# "your reply could not be sent" warning although the real reply
# had already arrived. Missing/non-allowlisted destination parks
# must stay internal: no user-facing notice, ever.
sent.clear()
no_chat = daemon.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(no_chat, {"text": "internal confirmation"})
daemon.deliver_file(no_chat, is_reply=False)
_no_chat_rec = load_json(daemon.queue.dir / "failed" / no_chat.name)
check("outbound without chat_id parked silently, no warning",
      not no_chat.exists() and not sent
      and _no_chat_rec.get("_parked_reason") == "non-allowlisted"
      and _no_chat_rec.get("_park_notified") is True
      and _no_chat_rec.get("_park_notice", {}).get("state") == "notified"
      and _no_chat_rec.get("_park_notice", {}).get("suppressed")
      == "non-allowlisted")
daemon.sweep_parked()
check("outbound without chat_id: sweep still sends no warning",
      not sent)
# a pre-fix pending non-allowlisted record already in failed/ must
# be suppressed by the sweep, not delivered to the owner
sent.clear()
_legacy_id = str(uuid.uuid4())
atomic_write(daemon.queue.dir / "failed" / f"{_legacy_id}.json",
             {"text": "internal confirmation",
              "_parked_reason": "non-allowlisted",
              "_park_notice": {"state": "pending", "chat_id": None,
                               "partial": False, "attempts": 0,
                               "next_try": 0}})
daemon.sweep_parked()
_legacy_rec = load_json(daemon.queue.dir / "failed" / f"{_legacy_id}.json")
check("pre-fix pending non-allowlisted park suppressed by sweep",
      not sent and _legacy_rec.get("_park_notified") is True
      and _legacy_rec.get("_park_notice", {}).get("state") == "notified")
# attachment guard
outbox = TMP / "outbox"
outbox.mkdir(exist_ok=True)
(outbox / "ok.txt").write_text("hi")
check("attachment in outbox ok",
      daemon.validate_attachment(str(outbox / "ok.txt"))[1] is None)
check("config attachment blocked",
      daemon.validate_attachment(str(TMP / "config.json"))[0] is None)
# regression: hook schema says "path under outbox/", so a worker writes
# "outbox/<file>"; that must not resolve to outbox/outbox/<file> and
# silently park the whole reply (live incident, 2026-12-31).
check("attachment outbox/<file> relative ok",
      daemon.validate_attachment("outbox/ok.txt")[1] is None)
check("attachment bare <file> relative ok",
      daemon.validate_attachment("ok.txt")[1] is None)
check("attachment traversal still blocked",
      daemon.validate_attachment("outbox/../config.json")[0] is None)
# a parked invalid reply must notify the owner, never vanish silently
sent.clear()
_bad_rid = str(uuid.uuid4())
atomic_write(daemon.queue.request_path(_bad_rid),
             {"id": _bad_rid, "chat_id": 111, "user_id": 111})
atomic_write(daemon.queue.reply_path(_bad_rid),
             {"text": "x", "attachments": [
                 {"type": "photo", "file_path": "outbox/missing.jpg"}]})
daemon.deliver_file(daemon.queue.reply_path(_bad_rid), is_reply=True)
check("missing attachment retries, not parked at once",
      daemon.queue.reply_path(_bad_rid).exists() and not sent)
_saved = load_json(daemon.queue.reply_path(_bad_rid))
_saved["_delivery"]["transient_attempts"] = 10
_saved["_delivery"]["next_try"] = 0
atomic_write(daemon.queue.reply_path(_bad_rid), _saved)
daemon.deliver_file(daemon.queue.reply_path(_bad_rid), is_reply=True)
check("parked invalid reply notifies owner",
      (daemon.queue.dir / "failed" / f"{_bad_rid}.json").exists()
      and any(m == "sendMessage" and "کنار گذاشته شد" in p.get("text", "")
              for m, p in sent))
_n = len(sent)
daemon.sweep_parked()
check("park notice exactly once across sweeps", len(sent) == _n)
# /status + /ping commands answer directly, never queue
sent.clear()
daemon.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                       "message_id": 3, "text": "/status"})
check("status answered", any("پل بله OK" in p.get("text", "") for _, p in sent)
      and len(daemon.queue.pending_requests()) == 0)

# --- bale markdown neutralization + marker config ---------------------------
check("markdown bold neutralised", "\u200c" in escape_bale_markdown("**bold**"))
check("markdown link neutralised", "\u200c" in escape_bale_markdown("[x](https://e.com)"))
check("snake_case untouched", escape_bale_markdown("snake_case_name") == "snake_case_name")
marker_cfg = TMP / "marker-config.json"
marker_cfg.write_text(json.dumps({"allowed_user_ids": [111]}))
check("vault marker is default token",
      load_config(marker_cfg).bot_token == "hsurr:custom.bale-bridge")
check("private chat only outbound",
      cfg.chat_allowed(111) and not cfg.chat_allowed(-100))

# --- bugfix regressions ------------------------------------------------------
check("markdown bold after punctuation neutralised",
      "\u200c" in escape_bale_markdown("(*bold*)"))
check("markdown inline code neutralised",
      "\u200c" in escape_bale_markdown("run `ls -la` now"))
check("markdown escape idempotent",
      escape_bale_markdown(escape_bale_markdown("**b** `c`"))
      == escape_bale_markdown("**b** `c`"))
dense = "**x** " * 900
check("escaped chunks fit 4096",
      all(utf16_len(escape_bale_markdown(c)) <= 4096
          for c in split_text(dense)))
check("escaped caption fits 1024",
      utf16_len(escape_bale_markdown(
          truncate_caption("**x** " * 400))) <= 1024)
for bad in ("", "/etc/passwd", "../secret", "a/../b", "a//b"):
    try:
        build_file_url("tok", bad)
        _ok = False
    except ValueError:
        _ok = True
    check(f"file url rejects {bad!r}", _ok)
check("file url quotes segments",
      build_file_url("tok", "photos/a b.jpg").endswith("/photos/a%20b.jpg"))


class _Resp:
    def __init__(self, body):
        self._body = body

    def read(self, n=-1):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


_calls = []


def _opener_factory(bodies):
    def opener(req, timeout=None):
        _calls.append(req.full_url)
        body = bodies[min(len(_calls) - 1, len(bodies) - 1)]
        if isinstance(body, Exception):
            raise body
        return _Resp(body)
    return opener


import urllib.error  # noqa: E402


def _http_error(code, payload):
    import io as _io
    return urllib.error.HTTPError(
        "https://tapi.bale.ai", code, "err", {},
        _io.BytesIO(json.dumps(payload).encode()))


_calls.clear()
c = BaleClient("123:abc", sleep=lambda s: None,
               opener=_opener_factory(
                   [_http_error(500, {"ok": False, "error_code": 500})]))
check("send_message does not retry 5xx",
      c.send_message(111, "hi").get("ok") is False and len(_calls) == 1)
_calls.clear()
c = BaleClient("123:abc", sleep=lambda s: None,
               opener=_opener_factory(
                   [_http_error(429, {"ok": False, "error_code": 429,
                                      "parameters": {"retry_after": 0}}),
                    json.dumps({"ok": True, "result": {"message_id": 1}}).encode()]))
check("send_message retries definitive 429",
      c.send_message(111, "hi").get("ok") is True and len(_calls) == 2)
_calls.clear()
c = BaleClient("123:abc", sleep=lambda s: None,
               opener=_opener_factory([b'["not", "a", "dict"]']))
check("non-dict response is network_error, no raise",
      c.call("getMe", retries=0).get("network_error") is True)
c = BaleClient("hsurr:custom.nope", sleep=lambda s: None,
               opener=_opener_factory([b'{"ok": true}']))
c._current_token = lambda: (_ for _ in ()).throw(RuntimeError("vault down"))
check("credential failure returns dict, no raise",
      c.call("getMe", retries=0).get("network_error") is True)
big = TMP / "big.bin"
big.write_bytes(b"x" * 2048)
c = BaleClient("123:abc", max_upload_bytes=1024,
               opener=_opener_factory([b'{"ok": true}']))
check("send_file size cap in client",
      c.send_file(111, "document", big).get("error_code") == 413)

from bridge.config import Config, validate as _validate  # noqa: E402
_dup = Config(allowed_user_ids=[111], bot_commands=[
    {"command": "start", "description": "a", "extra": 1},
    {"command": "start", "description": "dup"},
    {"command": "ping", "description": "b"}])
_validate(_dup)
check("bot_commands deduped and stripped",
      _dup.bot_commands == [{"command": "start", "description": "a"},
                            {"command": "ping", "description": "b"}])
try:
    _validate(Config(allowed_user_ids=[111], thinking_text="x" * 501))
    _ok = False
except (Exception, SystemExit):
    _ok = True
check("thinking_text capped", _ok)

from bridge.interactions import (extract_forward_context,  # noqa: E402
                                 extract_reply_context)
check("empty forward_origin is not forwarded",
      extract_forward_context({"forward_origin": {}}) is None)
check("reply context coerces non-string text",
      extract_reply_context(
          {"reply_to_message": {"message_id": 1, "text": 123}}
      )["text"] == "123")


# --- regression: cancel order, poison parking, claim slots ----------------
import bridge.daemon as daemon_module

q2 = FileQueue(TMP / "queue-cancel")
crid = str(uuid.uuid4())
q2.put_request({"id": crid, "chat_id": 111, "user_id": 111, "text": "x"})
seen_at_tombstone = []
orig_add = q2.add_cancelled
q2.add_cancelled = lambda rids: (seen_at_tombstone.append(
    q2.request_path(crid).exists()), orig_add(rids))[1]
cancelled = q2.cancel_all(111)
check("cancel returns rids, tombstone before delete",
      cancelled == [crid] and seen_at_tombstone == [True]
      and not q2.request_path(crid).exists() and q2.is_cancelled(crid))

q3 = FileQueue(TMP / "queue-poison")
poison = q3.dir / "requests" / f"{uuid.uuid4()}.json"
poison.write_text("{not json")
check("fresh poison not parked yet",
      q3.claim_pending(2, 300) == [] and poison.exists())
old = time.time() - 3600
os.utime(poison, (old, old))
q3.claim_pending(2, 300)
check("old poison parked", not poison.exists()
      and (q3.dir / "failed" / poison.name).exists())
mismatch = q3.dir / "requests" / f"{uuid.uuid4()}.json"
atomic_write(mismatch, {"id": "someone-else", "chat_id": 111})
os.utime(mismatch, (old, old))
q3.claim_pending(2, 300)
check("id-mismatch request parked", not mismatch.exists())
check("pending mtime guard", FileQueue._mtime(TMP / "gone.json") == 0.0)

q4 = FileQueue(TMP / "queue-slots")
for _ in range(3):
    r = str(uuid.uuid4())
    q4.put_request({"id": r, "chat_id": 111, "text": "x"})
first = q4.claim_pending(1, 300)
check("claim slots capped under lock",
      len(first) == 1 and q4.claim_pending(1, 300) == [])
orphan = q4.dir / "claims" / f"{uuid.uuid4()}.claim"
orphan.touch()
check("orphan claim not active", q4.active_claims(300) == 1)

# --- regression: daemon behaviours -----------------------------------------
def fresh_daemon(name, client=None):
    cfgx = Config(allowed_user_ids=[111], bot_token=TOKEN,
                  base_dir=TMP / name, queue_dir="./queue",
                  attachment_root="outbox", batch_quiet_seconds=0)
    (TMP / name / "outbox").mkdir(parents=True, exist_ok=True)
    return Daemon(cfgx, client=client or MockClient())


# deterministic request id: redelivered update queues once
d2 = fresh_daemon("d-dedupe")
upd = {"update_id": 4242, "message": {"chat": {"id": 111},
       "from": {"id": 111}, "message_id": 9, "text": "hi"}}
d2.handle_update(upd)
d2.handle_update(upd)
check("redelivered update queued once",
      len(d2.queue.pending_requests()) == 1)

# inline callback (no message/chat): acked, never queued
sent.clear()
d2.handle_callback({"id": "cb1", "from": {"id": 111}, "data": "x",
                    "inline_message_id": "im1"})
check("inline callback rejected not queued",
      len(d2.queue.pending_requests()) == 1
      and any(m == "answerCallbackQuery" for m, _ in sent))

# local command send failure propagates (no silent ack)
class FailClient(MockClient):
    def send_message(self, *a, **k):
        return {"ok": False, "description": "boom"}


d3 = fresh_daemon("d-cmd-fail", FailClient())
try:
    d3.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                       "message_id": 1, "text": "/ping"})
    cmd_raised = False
except RuntimeError:
    cmd_raised = True
check("command send failure raises", cmd_raised)

# ping heartbeat age/format
d3._last_poll_ok = time.time() - 10
check("ping format + age",
      d3.ping_text().startswith("🏓 pong — بیدارم (سن ضربان: 1")
      and d3.ping_text().endswith("ثانیه)"))
d3._last_poll_ok = None
check("ping unknown age",
      d3.ping_text() == "🏓 pong — خوابم (سن ضربان: نامشخص)")

# media: download error clears pending; cancel during fill not resurrected;
# transcription wired with media_root; startup resume respawns
d4 = fresh_daemon("d-media")
mrid = str(uuid.uuid4())
msg = {"chat": {"id": 111}, "from": {"id": 111}, "message_id": 5,
       "voice": {"file_id": "f1"}}
d4.queue.put_request({"id": mrid, "chat_id": 111, "user_id": 111,
                      "media_pending": True, "raw": msg,
                      "media": {"kind": "pending"}})
d4.download_media = lambda m, r: (_ for _ in ()).throw(OSError("net down"))
d4._fill_media(msg, mrid)
req = load_json(d4.queue.request_path(mrid))
check("media error clears pending",
      req["media_pending"] is False and "error" in req["media"])

crid2 = str(uuid.uuid4())
d4.queue.put_request({"id": crid2, "chat_id": 111, "user_id": 111,
                      "media_pending": True, "raw": msg})


def cancel_mid_download(m, r):
    d4.queue.cancel_all(111)
    return {"kind": "voice", "path": "/tmp/x.ogg"}


d4.download_media = cancel_mid_download
d4._fill_media(msg, crid2)
check("cancel during media fill not resurrected",
      not d4.queue.request_path(crid2).exists())

trid = str(uuid.uuid4())
voice_file = d4.queue.dir / "media" / f"{trid}-voice.ogg"
voice_file.write_bytes(b"ogg")
d4.queue.put_request({"id": trid, "chat_id": 111, "user_id": 111,
                      "media_pending": True, "raw": msg, "text": ""})
d4.download_media = lambda m, r: {"kind": "voice", "path": str(voice_file)}
enrich_calls = []
orig_enrich = daemon_module.enrich_request
daemon_module.enrich_request = lambda req, media_root=None: \
    enrich_calls.append(media_root) or False
try:
    d4._fill_media(msg, trid)
finally:
    daemon_module.enrich_request = orig_enrich
check("transcription wired with media_root",
      enrich_calls == [d4.queue.dir / "media"]
      and load_json(d4.queue.request_path(trid))["media_pending"] is False)

rrid = str(uuid.uuid4())
d4.queue.put_request({"id": rrid, "chat_id": 111, "user_id": 111,
                      "media_pending": True, "raw": msg})
submitted = []


class FakePool:
    def submit(self, fn, *a):
        submitted.append(a)


d4._media_pool = FakePool()
check("startup resume respawns media_pending",
      d4._resume_media() == 1 and submitted[0][1] == rrid)

# delivery: pre-validate attachments; per-part progress on retry
d5 = fresh_daemon("d-deliver")
sent.clear()
bad_att = d5.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(bad_att, {"chat_id": 111, "text": "hi",
                       "attachments": [{"file_path": "/etc/passwd"}]})
d5.deliver_file(bad_att, is_reply=False)
check("bad attachment pre-validated, payload not sent, notice sent",
      not any(p.get("text") == "hi" for _, p in sent)
      and any("کنار گذاشته شد" in p.get("text", "") for _, p in sent)
      and (d5.queue.dir / "failed" / bad_att.name).exists())

att_file = TMP / "d-deliver" / "outbox" / "a.txt"
att_file.write_text("data")
flaky = {"n": 0}


class FlakyClient(MockClient):
    def send_file(self, chat_id, kind, path, caption=None, thread=None,
                  reply_markup=None, rich=False):
        flaky["n"] += 1
        if flaky["n"] == 1:
            return {"ok": False, "description": "net down"}
        sent.append(("sendFile", {"chat_id": chat_id, "kind": kind}))
        return {"ok": True, "result": {"message_id": 8}}


d5.client = FlakyClient()
out = d5.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(out, {"chat_id": 111, "text": "hello",
                   "attachments": [{"file_path": str(att_file)}]})
sent.clear()
d5.deliver_file(out, is_reply=False)          # text ok, attachment fails
saved = load_json(out)
check("delivery progress persisted",
      saved["_delivery"].get("sent_text") is True
      and saved["_delivery"].get("attempts") == 1)
saved["_delivery"]["next_try"] = 0
atomic_write(out, saved)
d5.deliver_file(out, is_reply=False)          # retry: attachment only
texts = [p for m, p in sent if m == "sendMessage"]
check("retry skips completed text part",
      len(texts) == 1 and flaky["n"] == 2 and not out.exists())

# multi-attachment: each file sent once, in order; retry skips sent ones
d5b = fresh_daemon("d-multi")
multi_files = []
for name in ("m1.txt", "m2.txt", "m3.txt"):
    f = TMP / "d-multi" / "outbox" / name
    f.write_text(name)
    multi_files.append(f)
sent_names: list[str] = []
fail_second = {"armed": True}


class MultiClient(MockClient):
    def send_file(self, chat_id, kind, path, caption=None, thread=None,
                  reply_markup=None, rich=False):
        if fail_second["armed"] and Path(path).name == "m2.txt":
            fail_second["armed"] = False
            return {"ok": False, "description": "net down"}
        sent_names.append(Path(path).name)
        return {"ok": True, "result": {"message_id": 9}}


d5b.client = MultiClient()
out = d5b.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(out, {"chat_id": 111, "attachments": [
    {"file_path": str(f)} for f in multi_files]})
d5b.deliver_file(out, is_reply=False)         # m1 ok, m2 fails
saved = load_json(out)
saved["_delivery"]["next_try"] = 0
atomic_write(out, saved)
d5b.deliver_file(out, is_reply=False)         # retry: m2 + m3 only
check("multi-attachment order + retry skips sent",
      sent_names == ["m1.txt", "m2.txt", "m3.txt"] and not out.exists())

# non-dict attachment parks immediately (ValueError path, no retries)
out = d5b.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(out, {"chat_id": 111, "attachments": ["foo"]})
d5b.deliver_file(out, is_reply=False)
check("non-dict attachment parked at once",
      (d5b.queue.dir / "failed" / out.name).exists())

# parked reply cleans request + claim + thinking
d6 = fresh_daemon("d-park")
prid = str(uuid.uuid4())
d6.queue.put_request({"id": prid, "chat_id": 999, "user_id": 111})
d6.queue.claim(prid, 300)
d6._thinking[prid] = {"chat_id": 999, "message_id": 3}
atomic_write(d6.queue.reply_path(prid), {"chat_id": 999, "text": "spam"})
sent.clear()
d6.deliver_file(d6.queue.reply_path(prid), is_reply=True)
check("parked reply cleans request/claim/thinking",
      not d6.queue.request_path(prid).exists()
      and not (d6.queue.dir / "claims" / f"{prid}.claim").exists()
      and prid not in d6._thinking
      and any(m == "deleteMessage" for m, _ in sent))

# /tokens flag resets even when the batch raises
d7 = fresh_daemon("d-tokens")
orig_usage_reply = daemon_module.usage_reply
orig_fetch = daemon_module.fetch_usage
daemon_module.fetch_usage = lambda: {"weekly_used_pct": 1}
daemon_module.usage_reply = lambda snap: (_ for _ in ()).throw(
    RuntimeError("parse boom"))
try:
    worker = d7.request_tokens_reply(111, None)
    worker.join(timeout=5)
finally:
    daemon_module.usage_reply = orig_usage_reply
    daemon_module.fetch_usage = orig_fetch
check("tokens flag reset in finally",
      not worker.is_alive() and d7._tokens_running is False)

# initial offset probe failure exits loudly, never offset 0
class ProbeFailClient(MockClient):
    def call(self, method, payload=None, timeout=35, multipart=None,
             retries=None):
        if method == "getMe":
            return {"ok": True, "result": {"username": "bot"}}
        return {"ok": False, "error_code": 500, "description": "down"}


d8 = fresh_daemon("d-probe", ProbeFailClient())
d8._stop.wait = lambda *_a: False
try:
    d8.run()
    probe_raised = False
except SystemExit:
    probe_raised = True
check("offset probe failure exits loudly",
      probe_raised and d8.queue.load_state()["offset"] is None)

# --- claim attempt cap: 3 attempts then park, queue freed -------------------
qc = FileQueue(TMP / "q-cap")
cap_rid = str(uuid.uuid4())
qc.put_request({"id": cap_rid, "chat_id": 111, "text": "x"})
cap_claim = qc.dir / "claims" / f"{cap_rid}.claim"
for attempt in (1, 2, 3):
    check(f"claim attempt {attempt} ok", qc.claim(cap_rid, 300, 3))
    old = time.time() - 1000
    os.utime(cap_claim, (old, old))  # worker died; lease expired
check("4th claim parks instead", not qc.claim(cap_rid, 300, 3)
      and not qc.request_path(cap_rid).exists()
      and (qc.dir / "failed" / f"{cap_rid}.json").exists()
      and qc.is_cancelled(cap_rid)
      and load_json(qc.dir / "failed" / f"{cap_rid}.json")
      ["_parked_reason"] == "worker_attempts_exhausted")

# --- history: previous same-chat messages, caps, no forwards ----------------
dh = fresh_daemon("d-history")
dh.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                   "message_id": 1, "text": "پیام اول"})
r1 = load_json(dh.queue.pending_requests()[0])
check("first request history empty", r1["history"] == [])
atomic_write(dh.queue.reply_path(r1["id"]), {"text": "جواب اول"})
dh.deliver_file(dh.queue.reply_path(r1["id"]), is_reply=True)
dh.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                   "message_id": 2, "text": "پیام دوم",
                   "forward_from": {"id": 5}})
# forwarded message queues but is not recorded; next own message sees both
for p in dh.queue.pending_requests():
    p.unlink()
dh.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                   "message_id": 3, "text": "همان را ادامه بده"})
r3 = load_json(dh.queue.pending_requests()[0])
check("history has user+assistant, no forward",
      [h["text"] for h in r3["history"]] == ["پیام اول", "جواب اول"]
      and [h["role"] for h in r3["history"]] == ["user", "assistant"])
dh.cfg.history_limit = 1
check("history count cap", len(dh.history_for(111, 111)) == 1)
dh.cfg.history_limit = 10
dh.cfg.history_char_cap = 5
check("history char cap",
      sum(len(h["text"]) for h in dh.history_for(111, 111)) <= 5)

# --- batching: burst becomes one request; cancel discards -------------------
db = fresh_daemon("d-batch")
db.cfg.batch_quiet_seconds = 60  # manual flush in test
for i, t in enumerate(("یک", "دو", "سه"), start=1):
    db.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                       "message_id": i, "text": t})
check("batch buffered, nothing queued yet",
      len(db.queue.pending_requests()) == 0)
db.flush_batch(111, 111)
breqs = db.queue.pending_requests()
breq = load_json(breqs[0]) if breqs else {}
check("batch merged into one request",
      len(breqs) == 1 and breq.get("batch") is True
      and breq.get("text") == "یک\nدو\nسه"
      and breq.get("message_ids") == [1, 2, 3])
db.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                   "message_id": 4, "text": "لغو شود"})
db.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                   "message_id": 5, "text": "/cancel"})
check("cancel discards buffered batch",
      (111, 111) not in db._batches
      and any("لغو شد" in str(p.get("text", "")) for _, p in sent))

# --- edited messages ----------------------------------------------------------
de = fresh_daemon("d-edit")
de.handle_message({"chat": {"id": 111}, "from": {"id": 111},
                   "message_id": 10, "text": "عدد ۵"})
ereq_path = de.queue.pending_requests()[0]
de.handle_edited_message({"chat": {"id": 111}, "from": {"id": 111},
                          "message_id": 10, "text": "عدد ۶"})
check("edit replaces queued text",
      load_json(ereq_path)["text"] == "عدد ۶")
erid = ereq_path.stem
de.queue.claim(erid, 300, 3)
de.handle_edited_message({"chat": {"id": 111}, "from": {"id": 111},
                          "message_id": 10, "text": "عدد ۷"})
check("edit while claimed recorded for worker",
      load_json(de.queue.dir / "edits" / f"{erid}.json")
      ["edits"][-1]["text"] == "عدد ۷"
      and load_json(ereq_path)["edited_text"] == "عدد ۷")
de.handle_edited_message({"chat": {"id": 111}, "from": {"id": 111},
                          "message_id": 999, "text": "ناموجود"})
check("edit of unknown message ignored, no new request",
      len(de.queue.pending_requests()) == 1)

# --- thinking bubble persistence + sweep --------------------------------------
dt = fresh_daemon("d-thinking")
dt.send_thinking("rid-live", 111)
dt.queue.put_request({"id": "rid-live", "chat_id": 111, "text": "x"})
dt.send_thinking("rid-orphan", 111)
check("thinking persisted to disk",
      "rid-orphan" in load_json(TMP / "d-thinking" / "thinking.json"))
dt2 = fresh_daemon("d-thinking")  # simulated restart, same base dir
sent.clear()
swept = dt2.sweep_thinking()
check("sweep removes orphan rid, shared bubble kept for live",
      swept == 1 and "rid-live" in dt2._thinking
      and "rid-orphan" not in dt2._thinking
      and not any(m == "deleteMessage" for m, _ in sent))

# --- live status bubble: worker edits, auto-refresh, cancel, adoption -------
from bridge.status import write_status
ds = fresh_daemon("d-status")
ds.queue.put_request({"id": "rid-status", "chat_id": 111, "text": "x"})
sent.clear()
ds.send_thinking("rid-status", 111)
check("status bubble has glass cancel, no reply keyboard",
      ds._thinking["rid-status"]["text"].startswith("⏳ پیامت رسید"))
write_status(ds.queue, "rid-status", "⏳ دارم کد را بررسی می‌کنم…")
check("worker status file consumed + bubble edited in place",
      ds.process_status_updates() == 1
      and not ds.queue.status_path("rid-status").exists()
      and any(m == "editMessageText"
              and "بررسی می‌کنم" in p["text"]
              and p["reply_markup"]["inline_keyboard"][0][0]
              ["callback_data"] == "__cancel__" for m, p in sent))
sent.clear()
check("same status refreshes without pointless edit",
      ds.update_status("rid-status", "⏳ دارم کد را بررسی می‌کنم…")
      and not any(m == "editMessageText" for m, _ in sent))
created = ds._thinking["rid-status"]["created_at"]
sent.clear()
check("stale custom status auto-refresh keeps stage + elapsed",
      ds.refresh_stale_status(now=created + 180) == 1
      and any(m == "editMessageText" and "بررسی می‌کنم" in p["text"]
              and "3 دقیقه" in p["text"] for m, p in sent))
# adoption: sleep worker bubble reused, no second send
sent.clear()
ds.handle_update({"update_id": 777, "message": {
    "chat": {"id": 111}, "from": {"id": 111}, "message_id": 50,
    "text": "سلام خواب"}}, status_message_id=555)
check("second request joins shared bubble, extra receipt deleted",
      len(ds._thinking) == 2
      and len({v.get("message_id") for v in ds._thinking.values()}) == 1
      and any(m == "deleteMessage" and p.get("message_id") == 555
              for m, p in sent)
      and not any(m == "sendMessage" and "پیامت رسید" in p.get("text", "")
                  for m, p in sent))
# glass cancel: pending work cancelled locally, bubble deleted
sent.clear()
ds.handle_callback({"id": "cb-cancel", "data": "__cancel__",
                    "from": {"id": 111},
                    "message": {"message_id": 555, "chat": {"id": 111}}})
check("glass cancel cancels pending + deletes bubble, queues nothing",
      len(ds.queue.pending_requests()) == 0
      and any(m == "deleteMessage" for m, _ in sent))

# legacy minimal bubble (older daemon): auto-refresh must not freeze
dl = fresh_daemon("d-status-legacy")
dl.queue.put_request({"id": "rid-legacy", "chat_id": 111, "text": "x"})
import time as _time
dl._thinking["rid-legacy"] = {"chat_id": 111, "message_id": 42,
                              "created_at": _time.time() - 600}
sent.clear()
check("legacy minimal bubble auto-refreshes with elapsed",
      dl.refresh_stale_status() == 1
      and any(m == "editMessageText" and "هنوز دارم کار می‌کنم" in p["text"]
              and "10 دقیقه" in p["text"] for m, p in sent)
      and dl._thinking["rid-legacy"]["base_text"])

# edit failure: plain retry, then delete+resend (never frozen, logged)
class EditFailClient(MockClient):
    def call(self, method, payload=None, timeout=35, multipart=None, retries=None):
        sent.append((method, payload))
        if method == "editMessageText":
            return {"ok": False, "description": "message to edit not found"}
        return {"ok": True, "result": {"message_id": 99}}
df = fresh_daemon("d-status-fallback", client=EditFailClient())
df.queue.put_request({"id": "rid-fb", "chat_id": 111, "text": "x"})
df._thinking["rid-fb"] = {"chat_id": 111, "message_id": 42,
                          "created_at": _time.time() - 600,
                          "updated_at": _time.time() - 600,
                          "base_text": "⏳ دارم فکر می‌کنم…",
                          "text": "⏳ دارم فکر می‌کنم…", "custom": False}
sent.clear()
check("status edit failure falls back to delete+resend",
      df.refresh_stale_status() == 1
      and [m for m, _ in sent].count("editMessageText") == 2
      and any(m == "deleteMessage" for m, _ in sent)
      and any(m == "sendMessage" and "هنوز دارم کار می‌کنم" in p["text"]
              for m, p in sent)
      and df._thinking["rid-fb"]["message_id"] == 7)

# --- status bubble cleanup: late edit, delete failure, restart, races -------
# Late status edit racing delivery: edit returns "message not found"
# after clear_thinking deleted the bubble -> NO replacement bubble.
class LateEditClient(MockClient):
    daemon_ref = None
    def call(self, method, payload=None, timeout=35, multipart=None, retries=None):
        sent.append((method, payload))
        if method == "editMessageText":
            self.daemon_ref.clear_thinking("rid-late")
            return {"ok": False, "description": "Bad Request: message not found"}
        return {"ok": True, "result": {"message_id": 7}}
dlate = fresh_daemon("d-status-late", client=LateEditClient())
dlate.client.daemon_ref = dlate
dlate.queue.put_request({"id": "rid-late", "chat_id": 111, "text": "x"})
dlate._thinking["rid-late"] = {"chat_id": 111, "message_id": 42,
    "created_at": _time.time(), "updated_at": _time.time(),
    "base_text": "⏳ جمع‌بندی را آماده می‌کنم…",
    "text": "⏳ جمع‌بندی را آماده می‌کنم…", "custom": True}
sent.clear()
check("late status edit after delivery never resurrects bubble",
      dlate.update_status("rid-late", "⏳ جمع‌بندی را آماده می‌کنم… (۲)") is False
      and not any(m == "sendMessage" for m, _ in sent)
      and "rid-late" not in dlate._thinking
      and load_json(TMP / "d-status-late" / "status_cleanup.json") == [])
check("status update for finished request is dropped",
      dlate.update_status("rid-late", "⏳ هنوز") is False
      and not any(m == "sendMessage" for m, _ in sent))

# Delete failure: id persisted before/without confirmation, retried
# after a restart until Bale confirms; reply is never re-sent.
class DeleteFailClient(MockClient):
    def call(self, method, payload=None, timeout=35, multipart=None, retries=None):
        sent.append((method, payload))
        if method == "deleteMessage":
            return {"ok": False, "network_error": True,
                    "description": "relay unreachable: RemoteDisconnected"}
        return {"ok": True, "result": {"message_id": 7}}
ddel = fresh_daemon("d-status-delete", client=DeleteFailClient())
ddel._thinking["rid-del"] = {"chat_id": 111, "message_id": 4242,
    "created_at": _time.time(), "updated_at": _time.time(),
    "base_text": "⏳", "text": "⏳", "custom": True}
ddel.clear_thinking("rid-del")
persisted = load_json(TMP / "d-status-delete" / "status_cleanup.json")
check("failed bubble delete persists id for retry",
      len(persisted) == 1 and persisted[0]["message_id"] == 4242
      and persisted[0]["attempts"] >= 1)
ddel2 = fresh_daemon("d-status-delete")  # restart, healthy client
sent.clear()
check("persisted bubble cleanup retries after restart",
      ddel2.process_status_cleanup(force=True) == 1
      and any(m == "deleteMessage" and p["message_id"] == 4242
              for m, p in sent)
      and load_json(TMP / "d-status-delete" / "status_cleanup.json") == [])
# "message not found" on delete is idempotent success, no retry entry.
class DeleteGoneClient(MockClient):
    def call(self, method, payload=None, timeout=35, multipart=None, retries=None):
        sent.append((method, payload))
        return {"ok": False, "description": "Bad Request: message not found"}
dgone = fresh_daemon("d-status-gone", client=DeleteGoneClient())
check("delete of already-gone bubble is success, nothing persisted",
      dgone.enqueue_status_cleanup(111, 5151, "rid-gone") is True
      and load_json(TMP / "d-status-gone" / "status_cleanup.json") == [])

# Replacement bubble created while delivery finishes: orphan deleted.
class ResendRaceClient(MockClient):
    daemon_ref = None
    def call(self, method, payload=None, timeout=35, multipart=None, retries=None):
        sent.append((method, payload))
        if method == "editMessageText":
            return {"ok": False, "description": "message to edit not found"}
        return {"ok": True, "result": {"message_id": 7}}
    def send_message(self, chat_id, text, thread=None, reply_to=None,
                     reply_markup=None, rich=False):
        sent.append(("sendMessage", {"chat_id": chat_id, "text": text}))
        self.daemon_ref.clear_thinking("rid-race")  # delivery lands mid-resend
        return {"ok": True, "result": {"message_id": 99}}
drace = fresh_daemon("d-status-race", client=ResendRaceClient())
drace.client.daemon_ref = drace
drace.queue.put_request({"id": "rid-race", "chat_id": 111, "text": "x"})
drace._thinking["rid-race"] = {"chat_id": 111, "message_id": 42,
    "created_at": _time.time(), "updated_at": _time.time(),
    "base_text": "⏳", "text": "⏳", "custom": True}
sent.clear()
check("replacement bubble orphaned by delivery race is deleted",
      drace.update_status("rid-race", "⏳ مرحله تازه") is False
      and any(m == "deleteMessage" and p["message_id"] == 99
              for m, p in sent)
      and load_json(TMP / "d-status-race" / "status_cleanup.json") == [])


# --- 1.5.3: persistent tombstone, DELIVERING, sweep, stable key ----------
# Tombstone survives restart and >24h; expires only after the TTL.
dtomb = fresh_daemon("d-status-tombstone")
dtomb.queue.put_request({"id": "rid-tomb", "chat_id": 111, "text": "x"})
dtomb._thinking["rid-tomb"] = {"chat_id": 111, "message_id": 42,
    "created_at": _time.time(), "updated_at": _time.time(),
    "base_text": "⏳", "text": "⏳", "custom": True}
dtomb.clear_thinking("rid-tomb")
check("finished tombstone persisted to disk",
      "rid-tomb" in load_json(TMP / "d-status-tombstone"
                              / "status_finished.json"))
dtomb2 = fresh_daemon("d-status-tombstone")  # restart
sent.clear()
check("late status after restart never resurrects bubble",
      dtomb2.update_status("rid-tomb", "⏳ جمع‌بندی") is False
      and not any(m == "sendMessage" for m, _ in sent))
atomic_write(TMP / "d-status-tombstone" / "status_finished.json",
             {"rid-tomb": _time.time() - 25 * 3600})
check("tombstone still holds after 25h",
      fresh_daemon("d-status-tombstone")._status_is_finished("rid-tomb"))
atomic_write(TMP / "d-status-tombstone" / "status_finished.json",
             {"rid-tomb": _time.time() - 8 * 86400})
check("tombstone expires after TTL",
      not fresh_daemon("d-status-tombstone")._status_is_finished("rid-tomb"))

# DELIVERING: creation/edit/refresh closed; failure -> ACTIVE again.
ddlv = fresh_daemon("d-status-delivering")
ddlv.queue.put_request({"id": "rid-dlv", "chat_id": 111, "text": "x"})
ddlv.send_thinking("rid-dlv", 111)
ddlv._begin_status_delivery("rid-dlv")
sent.clear()
check("delivering closes status edit/create/refresh",
      ddlv.update_status("rid-dlv", "⏳ مرحله") is False
      and ddlv.refresh_stale_status(now=_time.time() + 9999) == 0
      and not any(m in ("sendMessage", "editMessageText") for m, _ in sent)
      and ddlv._thinking["rid-dlv"]["state"] == "delivering")
ddlv._end_status_delivery("rid-dlv")
check("failed delivery returns bubble to ACTIVE",
      ddlv._thinking["rid-dlv"]["state"] == "active"
      and ddlv.update_status("rid-dlv", "⏳ مرحله تازه") is True)

# deliver_file: status edit attempted mid-send is refused; success
# ends in CLOSING (tombstone) with the bubble deleted exactly once.
class MidSendStatusClient(MockClient):
    daemon_ref = None
    mid_result = None
    def send_message(self, chat_id, text, thread=None, reply_to=None,
                     reply_markup=None, rich=False):
        self.mid_result = self.daemon_ref.update_status(
            "rid-mid", "⏳ جمع‌بندی را آماده می‌کنم…")
        return super().send_message(chat_id, text, thread=thread,
                                    reply_to=reply_to,
                                    reply_markup=reply_markup, rich=rich)
dmid = fresh_daemon("d-status-midsend", client=MidSendStatusClient())
dmid.client.daemon_ref = dmid
dmid.queue.put_request({"id": "rid-mid", "chat_id": 111, "text": "x"})
dmid.send_thinking("rid-mid", 111)
atomic_write(dmid.queue.reply_path("rid-mid"), {"text": "جواب نهایی"})
sent.clear()
dmid.deliver_file(dmid.queue.reply_path("rid-mid"), is_reply=True)
check("mid-delivery status refused, bubble closed after success",
      dmid.client.mid_result is False
      and dmid._status_is_finished("rid-mid")
      and "rid-mid" not in dmid._thinking
      and [m for m, _ in sent].count("deleteMessage") == 1)

# Delivery failure (send fails): bubble back to ACTIVE, retry pending.
class SendFailClient(MockClient):
    def send_message(self, *a, **k):
        return {"ok": False, "description": "boom"}
dfail = fresh_daemon("d-status-sendfail", client=SendFailClient())
dfail.queue.put_request({"id": "rid-sf", "chat_id": 111, "text": "x"})
dfail._thinking["rid-sf"] = {"chat_id": 111, "message_id": 42,
    "created_at": _time.time(), "updated_at": _time.time(),
    "base_text": "⏳", "text": "⏳", "custom": True}
atomic_write(dfail.queue.reply_path("rid-sf"), {"text": "جواب"})
dfail.deliver_file(dfail.queue.reply_path("rid-sf"), is_reply=True)
check("failed delivery keeps live bubble for retry",
      not dfail._status_is_finished("rid-sf")
      and not dfail._status_is_delivering("rid-sf")
      and dfail._thinking["rid-sf"]["state"] == "active")

# Save failures are logged, never silent.
import bridge.daemon as _daemon_mod
dlog = fresh_daemon("d-status-savelog")
_logs = []
dlog.log = _logs.append
_real_atomic = _daemon_mod.atomic_write
_daemon_mod.atomic_write = lambda *a, **k: (_ for _ in ()).throw(
    OSError("disk full"))
try:
    _ok1 = dlog._save_thinking()
    _ok2 = dlog._save_status_cleanup()
    _ok3 = dlog._save_status_finished()
finally:
    _daemon_mod.atomic_write = _real_atomic
check("persist failures logged and reported",
      _ok1 is False and _ok2 is False and _ok3 is False
      and len(_logs) == 3
      and any("thinking persist failed" in m for m in _logs)
      and any("status cleanup persist failed" in m for m in _logs))

# Stable relay idempotency key per bubble across cleanup retries.
class KeyClient(MockClient):
    keys = []
    def call(self, method, payload=None, timeout=35, multipart=None,
             retries=None, **kw):
        self.keys.append(kw.get("idempotency_key"))
        return {"ok": False, "network_error": True,
                "description": "relay unreachable: RemoteDisconnected"}
dkey = fresh_daemon("d-status-key", client=KeyClient())
dkey.cfg.relay_enabled = True
dkey.enqueue_status_cleanup(111, 4242, "rid-key")
dkey.process_status_cleanup(force=True)
check("delete cleanup reuses one stable idempotency key",
      KeyClient.keys == ["status-delete-111-4242"] * 2)

# Periodic sweep keeps batch bubbles, removes true orphans.
from bridge.daemon import STATUS_SWEEP_INTERVAL
dsw = fresh_daemon("d-status-sweep")
dsw._thinking["rid-batch"] = {"chat_id": 111, "message_id": 42,
    "created_at": _time.time(), "updated_at": _time.time(),
    "base_text": "⏳", "text": "⏳", "custom": False}
dsw._batches[(111, 111)] = {"rid": "rid-batch"}
check("sweep keeps batch bubble before request file exists",
      dsw.sweep_thinking() == 0 and "rid-batch" in dsw._thinking
      and 30 <= STATUS_SWEEP_INTERVAL <= 60)
dsw._batches.clear()
check("sweep removes orphan once batch is gone",
      dsw.sweep_thinking() == 1 and "rid-batch" not in dsw._thinking)

# Matrix: deterministic scenarios x30 + 1000 seeded interleavings.
# Invariant: after finish, no status op ever recreates a bubble and
# no cleanup entry is left behind (delete succeeds in the mock).
import random as _random
dmx = fresh_daemon("d-status-matrix")
_matrix_ok = 0
for _i in range(30):
    _rid = f"rid-mx-{_i}"
    dmx.queue.put_request({"id": _rid, "chat_id": 111, "text": "x"})
    dmx.send_thinking(_rid, 111)
    dmx._begin_status_delivery(_rid)
    assert dmx.update_status(_rid, "⏳ جمع‌بندی") is False
    dmx._end_status_delivery(_rid)
    assert dmx.update_status(_rid, "⏳ مرحله") is True
    dmx.clear_thinking(_rid)
    assert dmx.update_status(_rid, "⏳ دیررس") is False
    assert _rid not in dmx._thinking
    _matrix_ok += 1
check("status matrix scenarios x30", _matrix_ok == 30)
_rng = _random.Random(153)
_random_ok = 0
for _i in range(1000):
    _rid = f"rid-rnd-{_i}"
    dmx.queue.put_request({"id": _rid, "chat_id": 111, "text": "x"})
    _ops = ["send", "update", "begin", "end", "refresh", "clear",
            "late"]
    _rng.shuffle(_ops)
    _finished = False
    for _op in _ops:
        if _op == "send":
            dmx.send_thinking(_rid, 111)
        elif _op == "update":
            dmx.update_status(_rid, "⏳ مرحله")
        elif _op == "begin":
            dmx._begin_status_delivery(_rid)
        elif _op == "end":
            dmx._end_status_delivery(_rid)
        elif _op == "refresh":
            dmx.refresh_stale_status(now=_time.time() + 9999)
        elif _op == "clear":
            dmx.clear_thinking(_rid)
            _finished = True
        elif _op == "late" and _finished:
            assert dmx.update_status(_rid, "⏳ دیررس") is False
            assert _rid not in dmx._thinking
    if not _finished:
        dmx.clear_thinking(_rid)
    assert _rid not in dmx._thinking
    assert dmx.update_status(_rid, "⏳ دیررس") is False
    _random_ok += 1
check("status random interleavings x1000 seed=153",
      _random_ok == 1000 and dmx._status_cleanup == [])

# last-seen usage: recorded, persisted, payload has no stale age line
du = fresh_daemon("d-usage-last")
du.record_usage({"ts": 1700000000, "weekly_used_pct": 12.0})
payload = du.last_usage_payload()
check("last usage recorded + payload for sleep worker",
      payload["ts"] == 1700000000 and "12٪" in payload["text"]
      and "آخرین ثبت" not in payload["text"]
      and load_json(TMP / "d-usage-last" / "usage_last.json")
      ["weekly_used_pct"] == 12.0)
from bridge.daemon import usage_reply as _usage_reply
check("last usage reply wording with age",
      "آخرین ثبت: 10 دقیقه پیش" in _usage_reply(
          {"ts": 1000, "weekly_used_pct": 12.0}, last=True, now=1600)
      and "عدد زنده نیست" in _usage_reply(
          {"ts": 1000, "weekly_used_pct": 12.0}, last=True, now=1600))

# --- setup id discovery: only private /start, no replies ----------------------
from bridge.setup_id import extract_start_id, find_id
check("setup id accepts private start",
      extract_start_id({"message": {"chat": {"id": 42},
                                     "from": {"id": 42, "username": "u"},
                                     "text": "/start"}}) == (42, "u"))
check("setup id rejects group/other text",
      extract_start_id({"message": {"chat": {"id": -1},
                                     "from": {"id": 42},
                                     "text": "/start"}}) is None
      and extract_start_id({"message": {"chat": {"id": 42},
                                         "from": {"id": 42},
                                         "text": "سلام"}}) is None)


class SetupClient:
    def __init__(self):
        self.calls = []
        self.batches = [
            {"ok": True, "result": [{"update_id": 5}]},
            {"ok": True, "result": [
                {"update_id": 6, "message": {"chat": {"id": 42},
                                              "from": {"id": 42},
                                              "text": "سلام"}},
                {"update_id": 7, "message": {"chat": {"id": 42},
                                              "from": {"id": 42},
                                              "text": "/start"}}]}]

    def call(self, method, payload=None, timeout=35, retries=None):
        self.calls.append(method)
        return self.batches.pop(0)


sc = SetupClient()
check("setup find_id confirms and never sends",
      find_id(sc, timeout=30, confirm=lambda *_a: True) == 42
      and set(sc.calls) == {"getUpdates"})

# --- voice intro cap ------------------------------------------------------------
from bridge.daemon import voice_intro, VOICE_TEXT_CAP
from bridge.tts import MAX_TTS_CHARS
check("voice cap 600 + short intro",
      MAX_TTS_CHARS == 600 and VOICE_TEXT_CAP == 600
      and len(voice_intro("جمله اول اینجاست. " * 100)) <= 340
      and voice_intro("متن کوتاه").endswith("متنی می‌فرستم."))

# --- batch durability: crash inside the quiet window loses nothing ----------
dc = fresh_daemon("d-batch-crash")
dc.cfg.batch_quiet_seconds = 60
dc.handle_update({"update_id": 501, "message": {"chat": {"id": 111},
                  "from": {"id": 111}, "message_id": 1, "text": "اول"}})
dc.handle_update({"update_id": 502, "message": {"chat": {"id": 111},
                  "from": {"id": 111}, "message_id": 2, "text": "دوم"}})
check("batch persisted on disk before offset ack",
      len(list((dc.queue.dir / "batches").glob("*.json"))) == 1
      and len(dc.queue.pending_requests()) == 0)
# Simulate crash: abandon dc (timers never fire), new daemon recovers.
for b in dc._batches.values():
    if b.get("timer"):
        b["timer"].cancel()
dc2 = fresh_daemon("d-batch-crash")
check("crash recovery flushes persisted batch",
      dc2.recover_batches() == 1
      and len(dc2.queue.pending_requests()) == 1
      and load_json(dc2.queue.pending_requests()[0])["text"] == "اول\nدوم"
      and not list((dc2.queue.dir / "batches").glob("*.json")))
check("batch recovery is idempotent", dc2.recover_batches() == 0
      and len(dc2.queue.pending_requests()) == 1)
# Corrupt batch files are parked in queue/failed/, never silently deleted.
(dc2.queue.dir / "batches" / "corrupt1.json").write_text("{not json")
(dc2.queue.dir / "batches" / "corrupt2.json").write_text(
    '{"rid": 7, "messages": "nope"}')
check("corrupt batches parked in queue/failed",
      dc2.recover_batches() == 0
      and not list((dc2.queue.dir / "batches").glob("*.json"))
      and (dc2.queue.dir / "failed" / "corrupt1.json").read_text() == "{not json"
      and (dc2.queue.dir / "failed" / "corrupt2.json").exists()
      and len(dc2.queue.pending_requests()) == 1)
# If queue/failed cannot be created, recovery must not raise and the
# corrupt batch stays put for a later retry (mkdir is inside the try).
import shutil as _shutil
_shutil.rmtree(dc2.queue.dir / "failed")
(dc2.queue.dir / "failed").write_text("not a dir")
(dc2.queue.dir / "batches" / "corrupt3.json").write_text("{bad")
check("unparkable corrupt batch kept, recovery does not raise",
      dc2.recover_batches() == 0
      and (dc2.queue.dir / "batches" / "corrupt3.json").exists())

# --- attachment guard: sensitive names denied even inside outbox --------------
da = fresh_daemon("d-attach-guard")
for bad_name in ("secrets.local.json", ".env", "id_rsa", "key.pem",
                 "my-secret.txt", "credentials.json", ".hidden"):
    f = TMP / "d-attach-guard" / "outbox" / bad_name
    f.write_text("x")
    check(f"sensitive attachment blocked {bad_name}",
          da.validate_attachment(str(f))[0] is None)

# --- file_id attachments: bounded shape, count cap ---------------------------
sent.clear()
da._deliver_payload(111, {"attachments": [
    {"type": "document", "file_id": "abc123"}]}, {})
check("file_id resend allowed", any(m == "sendDocument" for m, _ in sent))
for bad_att, label in (
        ({"type": "document", "file_id": "has space"}, "file_id with space"),
        ({"type": "bogus", "file_id": "abc"}, "file_id bad type")):
    try:
        da._deliver_payload(111, {"attachments": [bad_att]}, {})
        _ok = False
    except ValueError:
        _ok = True
    check(f"{label} blocked", _ok)
try:
    da._deliver_payload(111, {"attachments": [
        {"type": "document", "file_id": f"f{i}"} for i in range(11)]}, {})
    _ok = False
except ValueError:
    _ok = True
check("attachment count capped at 10", _ok)


# --- v1.5.4 review gaps: path forms, symlink, late file, durable notice ---
for _form in ("sandbox://workspace/outbox/ok.txt", "file:///tmp/ok.txt",
              "C:\\tmp\\ok.txt"):
    check(f"unsupported path form rejected {_form[:12]}",
          daemon.validate_attachment(_form)[0] is None)
_link = outbox / "escape.txt"
try:
    _link.symlink_to(TMP / "config.json")
except FileExistsError:
    pass
check("symlink escaping attachment_root blocked",
      daemon.validate_attachment("outbox/escape.txt")[0] is None)
_fa = outbox / "فایل تست.txt"
_fa.write_text("x")
check("persian spaced filename ok",
      daemon.validate_attachment("outbox/فایل تست.txt")[1] is None)
# late-appearing file: first attempt retries, then delivery succeeds
sent.clear()
_late_rid = str(uuid.uuid4())
atomic_write(daemon.queue.request_path(_late_rid),
             {"id": _late_rid, "chat_id": 111, "user_id": 111})
atomic_write(daemon.queue.reply_path(_late_rid),
             {"text": "x", "attachments": [
                 {"type": "photo", "file_path": "outbox/late.jpg"}]})
daemon.deliver_file(daemon.queue.reply_path(_late_rid), is_reply=True)
(outbox / "late.jpg").write_text("img")
_saved = load_json(daemon.queue.reply_path(_late_rid))
_saved["_delivery"]["next_try"] = 0
atomic_write(daemon.queue.reply_path(_late_rid), _saved)
daemon.deliver_file(daemon.queue.reply_path(_late_rid), is_reply=True)
check("late-appearing attachment delivered on retry",
      not daemon.queue.reply_path(_late_rid).exists()
      and any(m == "sendFile" for m, _ in sent))
# durable notice survives a fresh daemon (restart) and fires once
sent.clear()
_notice_rid = str(uuid.uuid4())
_np = daemon.queue.dir / "failed" / f"{_notice_rid}.json"
atomic_write(_np, {"chat_id": 111, "_parked_reason": "invalid-payload",
                   "_park_notice": {"state": "pending", "chat_id": 111,
                                    "partial": True, "attempts": 0,
                                    "next_try": 0}})
daemon.sweep_parked()
daemon.sweep_parked()
check("durable partial park notice exactly once",
      sum(1 for m, p in sent if "بخشی از جوابم رسید" in p.get("text", "")) == 1
      and load_json(_np)["_park_notice"]["state"] == "notified")

# --- v1.5.5 review gaps: corrupt/legacy park records, caps, candidates ---
import bridge.daemon as _dm
sent.clear()
for _i in range(10):
    _bad = daemon.queue.dir / "failed" / f"corrupt-{_i}.json"
    _bad.write_text("{not json")
    _good = daemon.queue.dir / "failed" / f"good-{_i}.json"
    atomic_write(_good, {"chat_id": 111, "_parked_reason": "x",
        "_park_notice": {"state": "pending", "chat_id": 111,
                         "partial": False, "attempts": "bad",
                         "next_try": "bad"}})
daemon.sweep_parked()
check("corrupt park records quarantined x10",
      len(list((daemon.queue.dir / "failed" / "quarantine").glob("corrupt-*.json"))) == 10)
check("good notices delivered despite corrupt neighbours x10",
      sum(1 for m, pp in sent if "ارسالش انجام نشد" in pp.get("text", "")) == 10)
# legacy failed without notice migrates and notifies once
sent.clear()
for _i in range(10):
    atomic_write(daemon.queue.dir / "failed" / f"legacy-{_i}.json",
                 {"chat_id": 111, "_parked_reason": "invalid-payload"})
daemon.sweep_parked(); daemon.sweep_parked()
check("legacy failed migrated+notified once x10",
      all(load_json(daemon.queue.dir / "failed" / f"legacy-{_i}.json")
          ["_park_notice"]["state"] == "notified" for _i in range(10)))
# notice attempt cap
sent.clear()
_cap = daemon.queue.dir / "failed" / "cap.json"
atomic_write(_cap, {"chat_id": 111, "_park_notice":
    {"state": "pending", "chat_id": 111, "partial": False,
     "attempts": 20, "next_try": 0}})
daemon.sweep_parked()
check("park notice attempt cap -> failed, no send",
      load_json(_cap)["_park_notice"]["state"] == "failed" and not sent)
# direct-mode sending crash -> UNKNOWN, never resent
sent.clear()
_unk = daemon.queue.dir / "failed" / "unknown.json"
atomic_write(_unk, {"chat_id": 111, "_park_notice":
    {"state": "sending", "chat_id": 111, "partial": False,
     "attempts": 1, "next_try": 0}})
_relay_was = daemon.cfg.relay_enabled
daemon.cfg.relay_enabled = False
daemon.sweep_parked()
daemon.cfg.relay_enabled = _relay_was
check("direct-mode sending -> UNKNOWN not resent",
      load_json(_unk)["_park_notice"].get("unknown") is True and not sent)
# protected first candidate does not shadow valid second
(outbox / "config.json").write_text("x")
check("protected candidate skipped for valid second",
      daemon.validate_attachment("config.json")[0] is None)
# transient attempts separate counter, capped at 10
sent.clear()
_tr = str(uuid.uuid4())
atomic_write(daemon.queue.request_path(_tr),
             {"id": _tr, "chat_id": 111, "user_id": 111})
atomic_write(daemon.queue.reply_path(_tr),
             {"text": "x", "attachments": [
                 {"type": "photo", "file_path": "outbox/never.jpg"}]})
for _i in range(11):
    _rp = daemon.queue.reply_path(_tr)
    if not _rp.exists():
        break
    _d = load_json(_rp); _d.setdefault("_delivery", {})["next_try"] = 0
    atomic_write(_rp, _d)
    daemon.deliver_file(_rp, is_reply=True)
check("transient attachment parks after 10 separate tries with notice",
      not daemon.queue.reply_path(_tr).exists()
      and (daemon.queue.dir / "failed" / f"{_tr}.json").exists())


# --- v1.5.6 review gaps: sweep starvation, sidecar, legacy owner ---
# 950 terminal + 50 pending: one sweep must reach all 50 pending
d156 = fresh_daemon("d-156")
_fd = d156.queue.dir / "failed"; _fd.mkdir(parents=True, exist_ok=True)
for _i in range(950):
    atomic_write(_fd / f"a-notified-{_i:04d}.json",
                 {"chat_id": 111, "_park_notified": True,
                  "_park_notice": {"state": "notified", "chat_id": 111,
                                   "attempts": 0, "next_try": 0}})
for _i in range(50):
    atomic_write(_fd / f"z-pending-{_i:02d}.json",
                 {"chat_id": 111, "_parked_reason": "x",
                  "_park_notice": {"state": "pending", "chat_id": 111,
                                   "attempts": 0, "next_try": 0}})
sent.clear(); d156.sweep_parked()
check("sweep starvation: 950 notified + 50 pending all notified",
      sum(1 for m, pp in sent if "ارسالش انجام نشد" in pp.get("text", "")) == 50)
sent.clear(); d156.sweep_parked()
check("sweep starvation: second sweep sends nothing", not sent)
# sidecar + main record = one park, exactly one notice x10
d156b = fresh_daemon("d-156b")
_fd = d156b.queue.dir / "failed"; _fd.mkdir(parents=True, exist_ok=True)
for _i in range(10):
    _rid = f"side-{_i}"
    atomic_write(_fd / f"{_rid}.json",
                 {"chat_id": 111, "_parked_reason": "x",
                  "_park_notice": {"state": "pending", "chat_id": 111,
                                   "attempts": 0, "next_try": 0}})
    atomic_write(_fd / f"{_rid}.park-notice.json",
                 {"chat_id": 111, "_parked_reason": "x",
                  "_park_notice": {"state": "pending", "chat_id": 111,
                                   "attempts": 0, "next_try": 0}})
sent.clear(); d156b.sweep_parked(); d156b.sweep_parked()
check("sidecar+main exactly one notice x10",
      sum(1 for m, pp in sent if "ارسالش انجام نشد" in pp.get("text", "")) == 10)
# legacy reply without chat_id notifies owner x10, never suppressed
d156c = fresh_daemon("d-156c")
_fd = d156c.queue.dir / "failed"; _fd.mkdir(parents=True, exist_ok=True)
for _i in range(10):
    atomic_write(_fd / f"legacy-nochat-{_i}.json",
                 {"text": "x", "_parked_reason": "invalid-payload"})
sent.clear(); d156c.sweep_parked(); d156c.sweep_parked()
check("legacy without chat_id notifies owner once x10",
      sum(1 for m, pp in sent if pp.get("chat_id") == 111
          and "ارسالش انجام نشد" in pp.get("text", "")) == 10)
# normalization: inf next_try, float attempts, corrupt state + notified
d156d = fresh_daemon("d-156d")
_fd = d156d.queue.dir / "failed"; _fd.mkdir(parents=True, exist_ok=True)
(_fd / "inf.json").write_text(
    '{"chat_id":111,"_park_notice":{"state":"pending","chat_id":111,'
    '"attempts":2.0,"next_try":Infinity}}')
atomic_write(_fd / "corrupt-state.json",
             {"chat_id": 111, "_park_notified": True,
              "_park_notice": {"state": "bogus", "chat_id": 111,
                               "attempts": 0, "next_try": 0}})
sent.clear(); d156d.sweep_parked()
check("inf next_try + float attempts normalized and notified",
      sum(1 for m, pp in sent if "ارسالش انجام نشد" in pp.get("text", "")) == 1
      and load_json(_fd / "inf.json")["_park_notice"]["attempts"] == 2)
check("corrupt state with _park_notified never resent",
      load_json(_fd / "corrupt-state.json")["_park_notice"]["state"] == "notified")
# quarantine notifies owner exactly once
(_fd / "broken.json").write_text("{nope")
sent.clear(); d156d.sweep_parked(); d156d.sweep_parked()
check("quarantined record notifies owner once",
      sum(1 for m, pp in sent if "ارسالش انجام نشد" in pp.get("text", "")) == 1)
# real candidate tests: oversize/protected first, valid second
d156e = fresh_daemon("d-156e")
_ob = TMP / "d-156e" / "outbox"
(_ob / "big.bin").write_bytes(b"x" * (21 * 1024 * 1024))
(_ob / "outbox").mkdir(exist_ok=True)
(_ob / "outbox" / "big.bin").write_text("small")
check("oversize first candidate skipped for valid second",
      d156e.validate_attachment("outbox/big.bin")[0] is not None
      and d156e.validate_attachment("outbox/big.bin")[0].stat().st_size == 5)
(_ob / "secrets.local.json").write_text("x")
try:
    (_ob / "link.txt").symlink_to(_ob / "secrets.local.json")
except FileExistsError:
    pass
(_ob / "outbox" / "link.txt").write_text("ok")
check("protected first candidate skipped for valid second",
      d156e.validate_attachment("outbox/link.txt")[0] is not None
      and d156e.validate_attachment("outbox/link.txt")[0].read_text() == "ok")


# Duplicate-bubble guard: edit failure + unconfirmed delete keeps the
# old bubble and sends NO replacement (one visible bubble).
class EditDeleteUncertainClient(MockClient):
    def call(self, method, payload=None, timeout=35, multipart=None,
             retries=None, idempotency_key=None):
        sent.append((method, payload))
        if method == "editMessageText":
            return {"ok": False, "description": "relay unreachable"}
        if method == "deleteMessage":
            return {"ok": False, "error_code": 409,
                    "description": "idempotency-uncertain"}
        return {"ok": True, "result": {"message_id": 99}}
    def send_message(self, chat_id, text, thread=None, reply_to=None,
                     reply_markup=None, rich=False, idempotency_key=None):
        sent.append(("sendMessage", {"chat_id": chat_id, "text": text,
                                     "idempotency_key": idempotency_key}))
        return {"ok": True, "result": {"message_id": 99}}
ddup = fresh_daemon("d-status-duplicate-guard",
                    client=EditDeleteUncertainClient())
ddup.queue.put_request({"id": "rid-dup", "chat_id": 111, "text": "x"})
ddup._thinking["rid-dup"] = {"chat_id": 111, "message_id": 355,
    "created_at": _time.time(), "updated_at": _time.time(),
    "base_text": "⏳", "text": "⏳", "custom": True}
sent.clear()
_dup_ok = all(ddup.update_status("rid-dup", "⏳ مرحله تازه") is True
              for _ in range(30))
check("unconfirmed delete x30: no replacement bubble, old retained",
      _dup_ok
      and ddup._thinking["rid-dup"]["message_id"] == 355
      and not any(m == "sendMessage" for m, _ in sent)
      and len(load_json(TMP / "d-status-duplicate-guard"
                        / "status_cleanup.json")) == 1)
# Creating claim fences adoption/stage race; stable creation key.
ddup._status_creating.add("rid-creating")
sent.clear()
ddup.send_thinking("rid-creating", 111, status_message_id=396)
check("creating claim fences second bubble",
      "rid-creating" not in ddup._thinking and not sent)
ddup._status_creating.discard("rid-creating")
sent.clear()
ddup.send_thinking("rid-stable", 222)
check("status creation uses stable per-chat generation key",
      any(m == "sendMessage"
          and str(p.get("idempotency_key", "")).startswith(
              "status-bubble-chat-222-g")
          for m, p in sent))



# Shared bubble: concurrent same chat 2/5/20 x30, separate chats,
# clear only after last, restart reconciler, delete cap.
import threading as _threading
class SharedClient(MockClient):
    def __init__(self):
        self.lock = _threading.Lock(); self.next_mid = 5000; self.sends = 0
    def send_message(self, chat_id, text, thread=None, reply_to=None,
                     reply_markup=None, rich=False, idempotency_key=None):
        time.sleep(0.002)
        with self.lock:
            self.sends += 1; mid = self.next_mid; self.next_mid += 1
        sent.append(("sendMessage", {"chat_id": chat_id, "text": text,
                                     "idempotency_key": idempotency_key}))
        return {"ok": True, "result": {"message_id": mid}}
_shared_ok = 0
for _n in (2, 5, 20):
    for _run in range(30):
        _client = SharedClient()
        _d = fresh_daemon(f"d-shared-{_n}-{_run}", client=_client)
        _threads = [_threading.Thread(
            target=_d.send_thinking, args=(f"rid-{k}", 111))
            for k in range(_n)]
        for _t in _threads: _t.start()
        for _t in _threads: _t.join()
        _mids = {v["message_id"] for v in _d._thinking.values()}
        if _client.sends == 1 and len(_mids) == 1 \
                and len(_d._thinking) == _n:
            _shared_ok += 1
        sent.clear()
        for k in range(_n - 1):
            _d.clear_thinking(f"rid-{k}")
        _early_delete = any(m == "deleteMessage" for m, _ in sent)
        _d.clear_thinking(f"rid-{_n - 1}")
        _final_delete = sum(1 for m, _ in sent if m == "deleteMessage")
        if _early_delete or _final_delete != 1:
            _shared_ok -= 1
check("shared bubble concurrent 2/5/20 x30 one create, last delete",
      _shared_ok == 90)
_dsep_client = SharedClient()
_dsep = fresh_daemon("d-shared-separate", client=_dsep_client)
_dsep.send_thinking("rid-a", 111); _dsep.send_thinking("rid-b", 222)
check("separate chats separate bubbles",
      _dsep_client.sends == 2
      and _dsep._thinking["rid-a"]["message_id"]
      != _dsep._thinking["rid-b"]["message_id"])
# Restart reconciler: duplicate bubbles same chat coalesce to one.
_drec = fresh_daemon("d-shared-restart", client=SharedClient())
_drec._thinking = {
    "r1": {"chat_id": 111, "message_id": 601, "created_at": time.time(),
           "updated_at": time.time(), "base_text": "x", "text": "x"},
    "r2": {"chat_id": 111, "message_id": 602, "created_at": time.time(),
           "updated_at": time.time() + 1, "base_text": "y", "text": "y"}}
_drec._save_thinking(); sent.clear()
check("restart reconciler coalesces duplicate bubbles",
      _drec._coalesce_shared_bubbles() == 1
      and {v["message_id"] for v in _drec._thinking.values()} == {602})
# Delete cap: attempts >=20 -> daily retry + alert flag once.
_dcap = fresh_daemon("d-delete-cap", client=EditDeleteUncertainClient())
_dcap._status_cleanup = [{"chat_id": 111, "message_id": 355,
                          "attempts": 19, "next_try": 0}]
_dcap.process_status_cleanup(now=1000, force=True)
check("delete loop capped at 20 with daily backoff + alert",
      _dcap._status_cleanup[0]["attempts"] == 20
      and _dcap._status_cleanup[0]["next_try"] == 1000 + 86400
      and _dcap._status_cleanup[0].get("alerted") is True)


print(f"ALL PASS ({PASS} checks)")
