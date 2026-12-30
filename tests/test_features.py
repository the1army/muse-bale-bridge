#!/usr/bin/env python3
"""Offline tests for Bale inline buttons, reply/forward handling
and opt-in multi-user. No network, no real token, temp dirs only.

Run: python3 tests/test_features.py   (or python3 -m pytest tests/)
"""
import json
import os
import sys
import tempfile
import threading
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.pop("BALE_BOT_TOKEN", None)

import bridge.daemon as daemon_module
from bridge.config import DEFAULT_COMMANDS, Config, ConfigError, validate
from bridge.daemon import (ALLOWED_UPDATES, BUTTON_CMDS, REPLY_BUTTONS,
                           Daemon, parse_usage_text, usage_reply)
from bridge.interactions import (context_instruction,
                                 extract_forward_context,
                                 extract_reply_context,
                                 normalize_inline_keyboard,
                                 parse_reaction_spec)
from bridge.queue import atomic_write, load_json
from bridge.bale import BaleClient

PASS = 0


def check(name, cond):
    global PASS
    print(("PASS" if cond else "FAIL"), name)
    if not cond:
        sys.exit(1)
    PASS += 1


def raises_value(fn):
    try:
        fn()
        return False
    except ValueError:
        return True


def raises_config(fn):
    try:
        fn()
        return False
    except ConfigError:
        return True


TMP = Path(tempfile.mkdtemp(prefix="bridge-v2-features-"))
TOKEN = "123456789:" + "A" * 35
OWNER, GUEST, STRANGER = 111, 222, 999

# --- config: multi-user opt-in, default single-user -----------------------
check("single user default ok",
      validate(Config(allowed_user_ids=[OWNER], bot_token=TOKEN)).owner_id
      == OWNER)
check("second user without opt-in rejected", raises_config(
    lambda: validate(Config(allowed_user_ids=[OWNER, GUEST],
                            bot_token=TOKEN))))
multi = validate(Config(allowed_user_ids=[OWNER, GUEST], multi_user=True,
                        bot_token=TOKEN))
check("multi-user opt-in ok, owner is first",
      multi.is_owner(OWNER) and not multi.is_owner(GUEST)
      and multi.user_allowed(GUEST))
check("explicit owner", validate(Config(
    allowed_user_ids=[OWNER, GUEST], multi_user=True, owner_user_id=GUEST,
    bot_token=TOKEN)).is_owner(GUEST))
check("owner outside allowlist rejected", raises_config(lambda: validate(
    Config(allowed_user_ids=[OWNER], owner_user_id=GUEST, bot_token=TOKEN))))
check("duplicate ids rejected", raises_config(lambda: validate(
    Config(allowed_user_ids=[OWNER, OWNER], multi_user=True,
           bot_token=TOKEN))))
check("multi_user must be bool", raises_config(lambda: validate(
    Config(allowed_user_ids=[OWNER], multi_user="yes", bot_token=TOKEN))))
check("callback_ack_text capped", raises_config(lambda: validate(
    Config(allowed_user_ids=[OWNER], bot_token=TOKEN,
           callback_ack_text="x" * 201))))

# --- inline keyboard validation ---------------------------------------------
kb = normalize_inline_keyboard(
    [["Yes", {"text": "No", "callback_data": "no"}],
     {"text": "Site", "url": "https://example.com"}])
check("keyboard shorthand + url (Bale actions only)",
      kb["inline_keyboard"][0][0] == {"text": "Yes", "callback_data": "Yes"}
      and kb["inline_keyboard"][1][0]["url"] == "https://example.com")
check("web_app button refused on Bale", raises_value(
    lambda: normalize_inline_keyboard(
        [[{"text": "App", "web_app": "https://example.com/app"}]])))
check("copy_text/switch_inline refused on Bale", raises_value(
    lambda: normalize_inline_keyboard([[{"text": "C", "copy_text": "x"}]]))
    and raises_value(lambda: normalize_inline_keyboard(
        [[{"text": "S", "switch_inline_query": "q"}]])))
check("keyboard absent/empty", normalize_inline_keyboard(None) is None
      and normalize_inline_keyboard([]) == {"inline_keyboard": []})
check("callback_data 64-byte cap (utf8)", raises_value(
    lambda: normalize_inline_keyboard([[ {"text": "x",
                                          "callback_data": "🗿" * 17}]])))
check("button needs exactly one action", raises_value(
    lambda: normalize_inline_keyboard(
        [[{"text": "x", "callback_data": "a", "url": "https://e.com"}]]))
    and raises_value(lambda: normalize_inline_keyboard([[{"text": "x"}]])))
check("button url scheme checked", raises_value(
    lambda: normalize_inline_keyboard(
        [[{"text": "x", "url": "javascript:alert(1)"}]])))
check("button text required", raises_value(
    lambda: normalize_inline_keyboard([[{"callback_data": "a"}]])))

# --- reactions: inert on Bale -------------------------------------------------
check("reaction spec inert", parse_reaction_spec("👍") is None
      and parse_reaction_spec("") is None
      and parse_reaction_spec({"custom_emoji_id": "1"}) is None)

# --- forward / reply extraction ------------------------------------------------
fwd_channel = {"forward_from_chat": {"id": -1001, "type": "channel",
                                     "title": "News", "username": "news"},
               "forward_from_message_id": 55, "forward_date": 1700000000,
               "forward_signature": "admin"}
fc = extract_forward_context(fwd_channel)
check("forward from channel (Bale legacy fields)", fc["type"] == "chat"
      and fc["from_chat"]["username"] == "news" and fc["message_id"] == 55)
check("forward hidden user (legacy sender name)",
      extract_forward_context(
          {"forward_sender_name": "Secret", "forward_date": 1})["from_name"]
      == "Secret")
check("forward legacy fields", extract_forward_context(
    {"forward_from": {"id": 5, "username": "old"}, "forward_date": 9})
    == {"type": "user", "from_user": {"id": 5, "username": "old"},
        "date": 9})
check("not forwarded", extract_forward_context({"text": "hi"}) is None)

reply_msg = {"reply_to_message": {
                 "message_id": 42, "text": "original", "date": 10,
                 "from": {"id": 7, "username": "botty", "is_bot": True},
                 "photo": [{"file_id": "p"}]},
             "quote": {"text": "orig", "position": 0, "is_manual": True}}
rc = extract_reply_context(reply_msg)
check("reply context rich + compat from", rc["message_id"] == 42
      and rc["from"] == "botty" and rc["from_user"]["is_bot"]
      and rc["media_kinds"] == ["photo"] and rc["quote"]["text"] == "orig")
check("external reply", extract_reply_context(
    {"external_reply": {"origin": {"type": "channel", "date": 1,
                                   "chat": {"id": -1, "type": "channel"}},
                        "message_id": 3}})["external"]["message_id"] == 3)
check("no reply context", extract_reply_context({"text": "hi"}) is None)
check("context instruction mentions forward",
      "FORWARDED" in context_instruction(fc, rc))

# --- bale client payloads (mock transport) --------------------------------------
sent_payloads = []


class FakeResp:
    def __init__(self, body):
        self._body = json.dumps(body).encode()

    def read(self, n=-1):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def capture_opener(req, timeout=None):
    body = req.data or b""
    try:
        sent_payloads.append((req.full_url, req.full_url.rsplit("/", 1)[-1],
                              json.loads(body)))
    except Exception:
        sent_payloads.append((req.full_url, req.full_url.rsplit("/", 1)[-1], body))
    return FakeResp({"ok": True, "result": {"message_id": 1}})


client = BaleClient(TOKEN, opener=capture_opener, sleep=lambda s: None)
client.send_message(OWNER, "**pick**", reply_markup=kb, reply_to=9)
client.set_message_reaction(OWNER, 42, [{"type": "emoji", "emoji": "👍"}])
client.answer_callback_query("cb1", text="ok")
client.edit_message_text(OWNER, 42, "edited", reply_markup=kb)
client.edit_message_reply_markup(OWNER, 42)
check("client hits tapi.bale.ai", sent_payloads[0][0].startswith(
      "https://tapi.bale.ai/bot"))
check("client sendMessage keyboard + reply_to_message_id, no parse_mode",
      sent_payloads[0][2]["reply_markup"] == kb
      and sent_payloads[0][2]["reply_to_message_id"] == 9
      and "parse_mode" not in sent_payloads[0][2]
      and "reply_parameters" not in sent_payloads[0][2])
check("client plain text markdown-neutralised",
      "\u200c" in sent_payloads[0][2]["text"])
check("client reaction is inert (no API call)",
      all(m != "setMessageReaction" for _, m, _ in sent_payloads))
check("client answerCallbackQuery payload",
      sent_payloads[1][2] == {"callback_query_id": "cb1", "text": "ok",
                              "show_alert": False})
check("client edit payloads",
      sent_payloads[2][1] == "editMessageText"
      and sent_payloads[3][2]["reply_markup"] == {"inline_keyboard": []})
check("bale update types informational, no reactions",
      "message_reaction" not in ALLOWED_UPDATES
      and "callback_query" in ALLOWED_UPDATES)

# --- daemon with mock client -----------------------------------------------------
sent = []


class MockClient:
    def call(self, method, payload=None, timeout=35, multipart=None,
             retries=None):
        sent.append((method, payload))
        return {"ok": True, "result": {"message_id": 7}}

    def send_message(self, chat_id, text, thread=None, reply_to=None,
                     reply_markup=None, rich=False):
        sent.append(("sendMessage", {"chat_id": chat_id, "text": text,
                                     "reply_to": reply_to,
                                     "reply_markup": reply_markup}))
        return {"ok": True, "result": {"message_id": 7}}

    def send_chat_action(self, chat_id, action="typing", thread=None):
        sent.append(("sendChatAction", {"chat_id": chat_id}))
        return {"ok": True}

    def send_file(self, chat_id, kind, path, caption=None, thread=None,
                  reply_markup=None, rich=False):
        sent.append(("sendFile", {"chat_id": chat_id, "kind": kind,
                                  "reply_markup": reply_markup}))
        return {"ok": True, "result": {"message_id": 8}}

    def answer_callback_query(self, callback_id, text=None, show_alert=False):
        sent.append(("answerCallbackQuery",
                     {"callback_query_id": callback_id, "text": text}))
        return {"ok": True}

    def set_message_reaction(self, chat_id, message_id, reaction,
                             is_big=False):
        sent.append(("setMessageReaction",
                     {"chat_id": chat_id, "message_id": message_id,
                      "reaction": reaction}))
        return {"ok": True}

    def edit_message_text(self, chat_id, message_id, text, reply_markup=None,
                          rich=False):
        sent.append(("editMessageText",
                     {"chat_id": chat_id, "message_id": message_id,
                      "text": text, "reply_markup": reply_markup}))
        return {"ok": True, "result": {"message_id": message_id}}

    def edit_message_reply_markup(self, chat_id, message_id,
                                  reply_markup=None):
        sent.append(("editMessageReplyMarkup",
                     {"chat_id": chat_id, "message_id": message_id,
                      "reply_markup": reply_markup}))
        return {"ok": True}


def make_daemon(name, **over):
    cfg = Config(allowed_user_ids=[OWNER], bot_token=TOKEN, base_dir=TMP,
                 queue_dir=f"./{name}", attachment_root="outbox",
                 thinking_text="", batch_quiet_seconds=0, **over)
    return Daemon(cfg, client=MockClient())


def queued(daemon):
    return [load_json(p) for p in daemon.queue.pending_requests()]


d = make_daemon("q1", callback_ack_text="got it")
# reply-to + forward context land on the request
d.handle_message({"chat": {"id": OWNER, "type": "private"},
                  "from": {"id": OWNER, "username": "mori"},
                  "message_id": 10, "text": "look at this",
                  **fwd_channel, **reply_msg})
req = queued(d)[0]
check("request forward+reply context", req["is_forwarded"]
      and req["forward"]["from_chat"]["username"] == "news"
      and req["reply_to"]["message_id"] == 42 and req["is_owner"]
      and "FORWARDED" in req["instruction"])
# forwarded command is queued, never executed
sent.clear()
d.handle_message({"chat": {"id": OWNER}, "from": {"id": OWNER},
                  "message_id": 11, "text": "/status", **fwd_channel})
check("forwarded /status not executed",
      len(queued(d)) == 2
      and not any("پل بله OK" in str(p) for _, p in sent))
# inline keyboard on reply delivery (last chunk), quote-reply
sent.clear()
atomic_write(d.queue.reply_path(req["id"]),
             {"text": "pick one", "quote_reply": True,
              "inline_keyboard": [[{"text": "Yes", "callback_data": "yes"}]]})
d.deliver_file(d.queue.reply_path(req["id"]), is_reply=True)
msg = [p for m, p in sent if m == "sendMessage"][0]
check("reply carries keyboard + quote",
      msg["reply_markup"]["inline_keyboard"][0][0]["callback_data"] == "yes"
      and msg["reply_to"] == 10)
# reaction-only reply: inert success on Bale, no API call, cleaned up
req2 = queued(d)[0]
sent.clear()
atomic_write(d.queue.reply_path(req2["id"]), {"reaction": "👍"})
d.deliver_file(d.queue.reply_path(req2["id"]), is_reply=True)
check("reaction-only reply inert + cleaned",
      not any(m == "setMessageReaction" for m, _ in sent)
      and not d.queue.request_path(req2["id"]).exists())
# reaction + text: text still delivers
d.handle_message({"chat": {"id": OWNER}, "from": {"id": OWNER},
                  "message_id": 12, "text": "hi again"})
req3 = queued(d)[-1]
sent.clear()
atomic_write(d.queue.reply_path(req3["id"]),
             {"text": "hello", "reaction": "🔥"})
d.deliver_file(d.queue.reply_path(req3["id"]), is_reply=True)
check("reaction+text delivers text only",
      any(m == "sendMessage" and p["text"] == "hello" for m, p in sent)
      and not any(m == "setMessageReaction" for m, _ in sent))
# invalid keyboard parked immediately, not retried
bad = d.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(bad, {"chat_id": OWNER, "text": "x",
                   "inline_keyboard": [[{"text": "x", "url": "ftp://no"}]]})
d.deliver_file(bad, is_reply=False)
check("invalid keyboard parked at once",
      (d.queue.dir / "failed" / bad.name).exists())
# edit delivery (button flow: replace text + drop keyboard)
sent.clear()
edit = d.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(edit, {"chat_id": OWNER, "edit_message_id": 7,
                    "text": "done ✅", "inline_keyboard": []})
d.deliver_file(edit, is_reply=False)
check("edit delivery", sent[0][0] == "editMessageText"
      and sent[0][1]["reply_markup"] == {"inline_keyboard": []})
# callback tap: ack with configured text, enriched request queued
sent.clear()
d.handle_update({"update_id": 1, "callback_query": {
    "id": "cb9", "from": {"id": OWNER, "username": "mori"}, "data": "yes",
    "message": {"message_id": 7, "text": "pick one",
                "chat": {"id": OWNER}}}})
cb_req = queued(d)[-1]
check("callback acked + queued enriched",
      ("answerCallbackQuery",
       {"callback_query_id": "cb9", "text": "got it"}) in sent
      and cb_req["kind"] == "callback_query" and cb_req["text"] == "yes"
      and cb_req["callback"]["message_text"] == "pick one")
# stranger callback: silent ack, no work queued
n_before = len(queued(d))
d.handle_update({"update_id": 2, "callback_query": {
    "id": "cbX", "from": {"id": STRANGER}, "data": "yes",
    "message": {"message_id": 7, "chat": {"id": STRANGER}}}})
check("stranger callback not queued", len(queued(d)) == n_before)
# inbound reaction-shaped updates: ignored entirely on Bale
n_before = len(queued(d))
for upd in [
        {"update_id": 3, "message_reaction": {
            "chat": {"id": OWNER}, "user": {"id": OWNER}, "message_id": 7,
            "old_reaction": [], "new_reaction": [{"type": "emoji",
                                                  "emoji": "❤️"}]}},
        {"update_id": 4, "message_reaction_count": {
            "chat": {"id": -100}, "message_id": 7, "reactions": []}},
        {"update_id": 5, "pre_checkout_query": {"id": "p1"}}]:
    d.handle_update(upd)
check("reaction/pre_checkout updates not queued",
      len(queued(d)) == n_before)

# --- 2x2 reply buttons + local /tokens -----------------------------------------
check("reply keyboard shape + button mapping",
      REPLY_BUTTONS == {"keyboard": [[{"text": "🏓 پینگ"},
                                      {"text": "📊 وضعیت"}],
                                     [{"text": "🪙 مصرف توکن ها"},
                                      {"text": "🛑 لغو"}]]}
      and BUTTON_CMDS == {"🏓 پینگ": "/ping", "📊 وضعیت": "/status",
                          "🪙 مصرف توکن ها": "/tokens",
                          "🪙 توکن‌ها": "/tokens", "🛑 لغو": "/cancel"})
check("tokens in default command menu",
      {"command": "tokens", "description": "مصرف توکن میوز"}
      in DEFAULT_COMMANDS)
sample_usage = ("The user does not have a subscription.\n"
                "Usage: 2% of free weekly limit.\n"
                "Weekly limit resets Jan 6 at 7:25 AM +0330\n"
                "额外的使用额度: 已使用 0%（剩余 10 亿个词元）")
snap = parse_usage_text(sample_usage)
check("usage parser sample (weekly/reset/extra/remaining)",
      snap["weekly_used_pct"] == 2.0
      and snap["reset_text"] == "6 ژانویه ساعت 7:25 AM +0330"
      and snap["extra_used_pct"] == 0.0
      and snap["extra_remaining_billions"] == 1.0)
check("usage reply Persian summary",
      "مصرف هفتگی رایگان: 2٪ (مانده: 98٪)" in usage_reply(snap)
      and "مصرف اضافه: 0٪ استفاده شده، 1 میلیارد توکن مانده"
      in usage_reply(snap)
      and usage_reply(snap).endswith("زنده خوانده شد؛ مدل بیدار نشد."))
check("usage parser failure", parse_usage_text("no numbers here") is None)

db = make_daemon("q-buttons")


def wait_tokens(daemon):
    thread = daemon._tokens_thread
    if thread is not None:
        thread.join(timeout=5)


def owner_msg(text, message_id, **extra):
    return {"chat": {"id": OWNER, "type": "private"},
            "from": {"id": OWNER}, "message_id": message_id,
            "text": text, **extra}


sent.clear()
db.handle_message(owner_msg("/start", 20))
check("start reply carries reply keyboard + mentions /tokens",
      sent[-1][0] == "sendMessage"
      and sent[-1][1]["reply_markup"] == REPLY_BUTTONS
      and "/tokens مصرف توکن میوز" in sent[-1][1]["text"]
      and queued(db) == [])
db._last_poll_ok = __import__("time").time()
for label, needle in (("🏓 پینگ", "🏓 pong — بیدارم (سن ضربان: 0 ثانیه)"),
                      ("📊 وضعیت", "پل بله OK"),
                      ("🛑 لغو", "صف خالیه.")):
    sent.clear()
    db.handle_message(owner_msg(label, 21))
    check(f"button {label} handled locally with keyboard",
          queued(db) == [] and len(sent) == 1
          and needle in sent[0][1]["text"]
          and sent[0][1]["reply_markup"] == REPLY_BUTTONS)
# /tokens via button: async fetch, local reply, never queued
orig_fetch_usage = daemon_module.fetch_usage
daemon_module.fetch_usage = lambda: parse_usage_text(sample_usage)
try:
    sent.clear()
    db.handle_message(owner_msg("🪙 مصرف توکن ها", 22))
    wait_tokens(db)
finally:
    daemon_module.fetch_usage = orig_fetch_usage
check("tokens button local reply with keyboard, not queued",
      queued(db) == [] and len(sent) == 1
      and "مصرف هفتگی رایگان: 2٪" in sent[0][1]["text"]
      and sent[0][1]["reply_markup"] == REPLY_BUTTONS)
# /tokens failure reply (slash form + alternate button label coalescing)
daemon_module.fetch_usage = lambda: None
try:
    sent.clear()
    db.handle_message(owner_msg("/tokens", 23))
    wait_tokens(db)
finally:
    daemon_module.fetch_usage = orig_fetch_usage
check("tokens failure shows last recorded, not queued",
      queued(db) == [] and len(sent) == 1
      and "مصرف هفتگی رایگان: 2٪" in sent[0][1]["text"]
      and "آخرین ثبت" in sent[0][1]["text"]
      and "عدد زنده نیست" in sent[0][1]["text"]
      and sent[0][1]["reply_markup"] == REPLY_BUTTONS)
fetch_calls = []
fetch_gate = threading.Event()


def gated_fetch():
    fetch_calls.append(1)
    fetch_gate.wait(timeout=5)
    return parse_usage_text(sample_usage)


daemon_module.fetch_usage = gated_fetch
try:
    sent.clear()
    db.handle_message(owner_msg("🪙 توکن‌ها", 24))
    db.handle_message(owner_msg("🪙 مصرف توکن ها", 25))
    fetch_gate.set()
    wait_tokens(db)
finally:
    daemon_module.fetch_usage = orig_fetch_usage
check("concurrent tokens presses coalesce to one fetch + one reply",
      fetch_calls == [1] and len(sent) == 1 and queued(db) == [])
# forwarded button label queues as a normal forwarded message
sent.clear()
db.handle_message(owner_msg("🏓 پینگ", 26, **fwd_channel))
check("forwarded button label queued, not executed",
      len(queued(db)) == 1 and queued(db)[0]["text"] == "🏓 پینگ"
      and not any("pong" in (p.get("text") or "")
                  for m, p in sent if m == "sendMessage"))
# final text reply without inline markup carries the reply keyboard
req_b = queued(db)[0]
sent.clear()
atomic_write(db.queue.reply_path(req_b["id"]), {"text": "final answer"})
db.deliver_file(db.queue.reply_path(req_b["id"]), is_reply=True)
check("final text reply carries reply keyboard",
      sent[-1][0] == "sendMessage"
      and sent[-1][1]["reply_markup"] == REPLY_BUTTONS)
# inline markup wins over the reply keyboard on the same message
sent.clear()
inline_out = db.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(inline_out,
             {"chat_id": OWNER, "text": "pick",
              "inline_keyboard": [[{"text": "Yes", "callback_data": "yes"}]]})
db.deliver_file(inline_out, is_reply=False)
check("inline markup precedence over reply keyboard",
      sent[-1][1]["reply_markup"] == {"inline_keyboard": [
          [{"text": "Yes", "callback_data": "yes"}]]})
# attachment-only final reply: first attachment carries the keyboard
(TMP / "outbox").mkdir(exist_ok=True)
(TMP / "outbox" / "note.txt").write_text("hi", encoding="utf-8")
sent.clear()
att_out = db.queue.dir / "outbound" / f"{uuid.uuid4()}.json"
atomic_write(att_out, {"chat_id": OWNER, "attachments": [
    {"type": "document", "file_path": "note.txt"},
    {"type": "document", "file_path": "note.txt"}]})
db.deliver_file(att_out, is_reply=False)
files_sent = [p for m, p in sent if m == "sendFile"]
check("attachment-only reply keyboard on first attachment",
      len(files_sent) == 2
      and files_sent[0]["reply_markup"] == REPLY_BUTTONS
      and files_sent[1]["reply_markup"] is None)
# voice final reply carries the reply keyboard
orig_synthesize = daemon_module.synthesize


class FakeSynth:
    ok = True
    backend = "fake"
    detail = ""

    def __init__(self, path):
        self.path = path


def fake_synthesize(text, dest, preset=None):
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(b"ogg")
    return FakeSynth(dest)


daemon_module.synthesize = fake_synthesize
try:
    sent.clear()
    db._deliver_payload(OWNER, {"text": "سلام", "voice": True},
                        {"id": "voice-btn", "user_id": OWNER})
finally:
    daemon_module.synthesize = orig_synthesize
check("voice reply carries reply keyboard",
      sent[-1][0] == "sendFile" and sent[-1][1]["kind"] == "voice"
      and sent[-1][1]["reply_markup"] == REPLY_BUTTONS)

# --- private-chat-only behaviour ----------------------------------------------
dm = Daemon(Config(allowed_user_ids=[OWNER, GUEST], multi_user=True,
                   allowed_chat_ids=[-100], bot_token=TOKEN, base_dir=TMP,
                   queue_dir="./q3", attachment_root="outbox",
                   thinking_text="", batch_quiet_seconds=0), client=MockClient())
dm.handle_message({"chat": {"id": GUEST, "type": "private"},
                   "from": {"id": GUEST, "username": "guest"},
                   "message_id": 1, "text": "hi from guest"})
g_req = queued(dm)[0]
check("guest private message queued, not owner",
      g_req["user_id"] == GUEST and g_req["is_owner"] is False)
sent.clear()
dm.handle_message({"chat": {"id": GUEST}, "from": {"id": GUEST},
                   "message_id": 2, "text": "/status"})
check("guest /status denied", any("مالکه" in str(p) for _, p in sent)
      and len(queued(dm)) == 1)
# group chats are never served, even for the owner / listed chat ids
dm.handle_message({"chat": {"id": -100, "type": "supergroup"},
                   "from": {"id": OWNER}, "message_id": 3, "text": "owner job"})
dm.handle_message({"chat": {"id": -100, "type": "supergroup"},
                   "from": {"id": GUEST}, "message_id": 4, "text": "guest job"})
check("group messages ignored (private only)",
      [r["text"] for r in queued(dm)] == ["hi from guest"])
check("outbound group chat not allowed", not dm.cfg.chat_allowed(-100))

# --- voice reply to voice -------------------------------------------------
def test_voice_reply():
    from bridge.tts import clean_for_speech, detect_lang, wants_voice_reply
    assert wants_voice_reply({"input_kinds": ["voice"]}, {}, True)
    assert wants_voice_reply({"media": {"kind": "audio"}}, {}, True)
    assert not wants_voice_reply({"input_kinds": ["photo"]}, {}, True)
    assert not wants_voice_reply({"input_kinds": ["voice"]}, {}, False)
    assert not wants_voice_reply({"input_kinds": ["voice"]},
                                 {"voice": False}, True)
    assert wants_voice_reply({"input_kinds": []}, {"voice": True}, False)
    assert clean_for_speech("**سلام** `کد` https://x.y 🗿") == "سلام کد"
    assert detect_lang("سلام") == "fa" and detect_lang("hi") == "en"
    print("voice-reply checks ok")
test_voice_reply()


def test_voice_presets_and_prefs(tmp_path=None):
    from bridge.tts import VOICE_PRESETS
    from bridge.voice_prefs import VoicePrefs
    assert {"parisa", "mana", "voca_female", "voca_male",
            "maya"} == set(VOICE_PRESETS)
    import tempfile
    from pathlib import Path
    with tempfile.TemporaryDirectory() as d:
        prefs = VoicePrefs(Path(d) / "voice_prefs.json")
        assert prefs.get(1) == "parisa"
        assert prefs.set(1, "mana") and prefs.get(1) == "mana"
        assert not prefs.set(1, "nope") and prefs.get(1) == "mana"
        assert prefs.get(2) == "parisa"  # per-user isolation

test_voice_presets_and_prefs()
print(f"ALL PASS ({PASS} checks)")
