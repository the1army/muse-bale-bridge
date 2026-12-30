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
              base_dir=TMP, queue_dir="./queue2", attachment_root="outbox")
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
# attachment guard
outbox = TMP / "outbox"
outbox.mkdir(exist_ok=True)
(outbox / "ok.txt").write_text("hi")
check("attachment in outbox ok",
      daemon.validate_attachment(str(outbox / "ok.txt"))[1] is None)
check("config attachment blocked",
      daemon.validate_attachment(str(TMP / "config.json"))[0] is None)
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
                  attachment_root="outbox")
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
check("bad attachment pre-validated, nothing sent",
      not sent and (d5.queue.dir / "failed" / bad_att.name).exists())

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

print(f"ALL PASS ({PASS} checks)")
