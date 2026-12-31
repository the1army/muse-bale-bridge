#!/usr/bin/env python3
"""Offline tests for scripts/send-bale.py shim + hook payload.

No network: make_client is monkeypatched; temp dirs only.
Run: python3 tests/test_bale_shim.py
"""
import importlib.util
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.pop("BALE_BOT_TOKEN", None)

PASS = 0


def check(name, cond):
    global PASS
    print(("PASS" if cond else "FAIL"), name)
    if not cond:
        sys.exit(1)
    PASS += 1


TMP = Path(tempfile.mkdtemp(prefix="bale-shim-test-"))
(TMP / "outbox").mkdir()
(TMP / "outbox" / "note.txt").write_text("hi")
(TMP / "config.json").write_text(json.dumps({
    "allowed_user_ids": [111],
    "bot_token": "hsurr:custom.bale-bridge",
    "queue_dir": "./queue", "attachment_root": "outbox"}))
os.chdir(TMP)
os.environ["BRIDGE_CONFIG"] = str(TMP / "config.json")

spec = importlib.util.spec_from_file_location(
    "send_bale", ROOT / "scripts" / "send-bale.py")
shim = importlib.util.module_from_spec(spec)
spec.loader.exec_module(shim)

sent = []


class FakeClient:
    def __init__(self, token=None, **kw):
        sent.append(("init", token))

    def send_message(self, chat_id, text, **kw):
        sent.append(("text", chat_id, text))
        return {"ok": True, "result": {"message_id": 42}}

    def send_file(self, chat_id, kind, path, caption=None, **kw):
        sent.append(("file", chat_id, kind, str(path), caption))
        return {"ok": True, "result": {"message_id": 43}}


shim.make_client = lambda cfg: FakeClient()

check("shim text sends", shim.main(
    ["text", "111", "--for", "daily-2026-01-01", "گزارش روزانه"]) == 0
    and ("text", 111, "گزارش روزانه") in sent)
check("shim duplicate refused, nothing resent", shim.main(
    ["text", "111", "--for", "daily-2026-01-01", "دوباره"]) == 3
    and [s for s in sent if s[0] == "text"].__len__() == 1)
check("shim non-allowlisted chat refused", shim.main(
    ["text", "999", "--for", "x1", "spam"]) == 2)
check("shim file sends from outbox", shim.main(
    ["file", "111", "--for", "file-1", "outbox/note.txt", "توضیح"]) == 0
    and any(s[0] == "file" and s[2] == "document" for s in sent))
check("shim file outside outbox refused", shim.main(
    ["file", "111", "--for", "file-2", "config.json"]) == 2)
check("shim missing --for refused",
      shim.main(["text", "111", "hi"]) == 2)
state = json.loads((TMP / "state" / "send-bale-replied.json").read_text())
check("shim replied keys persisted",
      state["daily-2026-01-01"]["status"] == "sent"
      and state["file-1"]["message_id"] == 43)

# --for inside message text is literal; duplicate flag refused
check("shim --for in text is literal", shim.main(
    ["text", "111", "--for", "lit-1", "price --for you"]) == 0
    and ("text", 111, "price --for you") in sent)
check("shim duplicate --for refused", shim.main(
    ["text", "111", "--for", "a", "--for", "b", "hi"]) == 2)


class FailClient(FakeClient):
    result = {"ok": False, "error_code": 400, "description": "bad request"}

    def send_message(self, chat_id, text, **kw):
        return dict(self.result)


shim.make_client = lambda cfg: FailClient()
check("shim definitive 4xx releases key", shim.main(
    ["text", "111", "--for", "rel-1", "hi"]) == 1
    and "rel-1" not in json.loads(
        (TMP / "state" / "send-bale-replied.json").read_text()))
FailClient.result = {"ok": False, "network_error": True,
                     "description": "timeout"}
check("shim network error keeps key", shim.main(
    ["text", "111", "--for", "keep-1", "hi"]) == 1
    and json.loads((TMP / "state" / "send-bale-replied.json")
                   .read_text())["keep-1"]["status"] == "uncertain")
check("shim uncertain key not resent", shim.main(
    ["text", "111", "--for", "keep-1", "hi again"]) == 3)
FailClient.result = {"ok": False, "error_code": 429,
                     "description": "too many requests"}
check("shim exhausted 429 keeps key", shim.main(
    ["text", "111", "--for", "keep-429", "hi"]) == 1
    and "keep-429" in json.loads(
        (TMP / "state" / "send-bale-replied.json").read_text()))
# corrupt state fails closed, file untouched
state_file = TMP / "state" / "send-bale-replied.json"
good_state = state_file.read_text()
state_file.write_text("{corrupt")
check("shim corrupt state fails closed", shim.main(
    ["text", "111", "--for", "new-1", "hi"]) == 1
    and state_file.read_text() == "{corrupt")
state_file.write_text(good_state)
shim.make_client = lambda cfg: FakeClient()

# --- hook: one JSON object, structured protocol, cheap silent ---
from bridge import hook as hook_mod  # noqa: E402
from bridge.queue import FileQueue  # noqa: E402

hook_mod.revive_daemon = lambda base: False  # never spawn in tests
q = FileQueue(TMP / "queue")
q.put_request({"id": "req-1", "chat_id": 111, "text": "سلام"})
import io  # noqa: E402
from contextlib import redirect_stdout  # noqa: E402

buf = io.StringIO()
with redirect_stdout(buf):
    rc = hook_mod.main([])
payload = json.loads(buf.getvalue())
check("hook wakes with request id", rc == 0 and payload["wake"] is True
      and payload["request_ids"] == ["req-1"])
_proto = payload.get("bridge_protocol") or {}
check("hook protocol is structured data, no directive text",
      "instruction" not in payload
      and _proto.get("protocol") == "bale-bridge/1"
      and _proto.get("ids") == ["req-1"]
      and _proto.get("reply_path_template") == "queue/replies/{id}.json"
      and (_proto.get("constraints") or {}).get("reactions_supported") is False
      and "MUST" not in json.dumps(payload)
      and "Never" not in json.dumps(payload))
buf = io.StringIO()
with redirect_stdout(buf):
    rc = hook_mod.main([])
check("hook silent when claimed/empty",
      rc == 0 and json.loads(buf.getvalue()) == {"wake": False})

os.environ["HOOK_RECHECK_MS"] = "not-a-number"
buf = io.StringIO()
with redirect_stdout(buf):
    rc = hook_mod.main([])
check("hook bad HOOK_RECHECK_MS still one JSON",
      rc == 0 and json.loads(buf.getvalue()) == {"wake": False})
del os.environ["HOOK_RECHECK_MS"]
_orig_load = hook_mod.load_config
hook_mod.load_config = lambda: (_ for _ in ()).throw(RuntimeError("boom"))
buf = io.StringIO()
with redirect_stdout(buf):
    rc = hook_mod.main([])
hook_mod.load_config = _orig_load
check("hook config error still one JSON",
      rc == 0 and json.loads(buf.getvalue()) == {"wake": False})
check("daemon_alive rejects foreign run_daemon",
      hook_mod.daemon_alive(TMP) is False)

print(f"ALL PASS ({PASS} checks)")
