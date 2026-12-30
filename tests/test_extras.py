#!/usr/bin/env python3
"""Offline tests for transcribe / status_panel / install.sh.

No network, no real token/key, temp dirs only.
Run: python3 tests/test_extras.py
"""
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
for var in ("BALE_BOT_TOKEN", "GROQ_API_KEY", "OPENAI_API_KEY",
            "BRIDGE_TRANSCRIBE_API_KEY", "BRIDGE_TRANSCRIBE_CMD",
            "BRIDGE_TRANSCRIBE_BACKEND"):
    os.environ.pop(var, None)

from bridge import transcribe as tr
from bridge.queue import atomic_write, load_json
from bridge.status_panel import assert_loopback, collect_status, render_html, serve

PASS = 0


def check(name, cond):
    global PASS
    print(("PASS" if cond else "FAIL"), name)
    if not cond:
        sys.exit(1)
    PASS += 1


TMP = Path(tempfile.mkdtemp(prefix="bridge-extras-test-"))


def set_env(**kw):
    for k in list(os.environ):
        if k.startswith(("BRIDGE_TRANSCRIBE", "BRIDGE_TINYASR")) or k in (
                "GROQ_API_KEY", "OPENAI_API_KEY"):
            del os.environ[k]
    os.environ.update({k: v for k, v in kw.items() if v is not None})


# --- transcription: command backend (the universal local hook) -------------
audio = TMP / "voice.ogg"
audio.write_bytes(b"fake-ogg-bytes")
fake_cmd = TMP / "fake_transcribe.py"
fake_cmd.write_text(
    "import sys; print('سلام دنیا' if sys.argv[-1].endswith('.ogg')"
    " else 'wrong file')\n")
set_env(BRIDGE_TRANSCRIBE_CMD=f"{sys.executable} {fake_cmd} {{file}}")
check("command backend detected", tr.available_backend()[0] == "command")
result = tr.transcribe_file(audio)
check("command backend transcribes",
      result.text == "سلام دنیا" and result.backend == "command")

fake_json = TMP / "fake_json.py"
fake_json.write_text(
    "import json; print(json.dumps({'text': 'hello', 'language': 'en'}))\n")
set_env(BRIDGE_TRANSCRIBE_CMD=f"{sys.executable} {fake_json}")
result = tr.transcribe_file(audio)  # no {file}: path appended
check("command JSON output + appended path",
      result.text == "hello" and result.language == "en")

# --- transcription: tinyasr backend (local en-fa, fake install) ------------
stt_home = TMP / "stt-home"
(stt_home / "models" / "tinyasr").mkdir(parents=True)
(stt_home / "scripts").mkdir()
(stt_home / ".venv-stt" / "bin").mkdir(parents=True)
(stt_home / "models" / "tinyasr" / "en-fa.tzf.gz").write_bytes(b"model")
(stt_home / "models" / "tinyasr" / "silero_vad.onnx.gz").write_bytes(b"vad")
(stt_home / "scripts" / "tinyasr-transcribe.py").write_text(
    "import json,sys; print(json.dumps({'ok':True,"
    "'text':'سلام، این یک ویس است','language':'fa'},ensure_ascii=False))\n")
os.symlink(sys.executable, stt_home / ".venv-stt" / "bin" / "python")
set_env(BRIDGE_TINYASR_HOME=str(stt_home))
check("tinyasr auto-detected when installed",
      tr.available_backend()[0] == "tinyasr")
result = tr.transcribe_file(audio)
check("tinyasr transcribes Persian voice",
      result.text == "سلام، این یک ویس است" and result.backend == "tinyasr"
      and result.language == "fa")
set_env(BRIDGE_TRANSCRIBE_BACKEND="tinyasr",
        BRIDGE_TINYASR_HOME=str(TMP / "no-stt-here"))
check("tinyasr missing is honest unavailable",
      tr.available_backend()[0] is None
      and "install.sh --stt" in tr.available_backend()[1])

# --- transcription: honest unavailable, API never auto-selected ------------
set_env(BRIDGE_TRANSCRIBE_BACKEND="off")
check("off means unavailable", tr.available_backend()[0] is None)
try:
    tr.transcribe_file(audio)
    check("unavailable raises", False)
except tr.TranscriptionUnavailable:
    check("unavailable raises", True)

set_env(GROQ_API_KEY="test-key-not-real")  # auto must NOT pick api
check("api not auto-selected with key present",
      tr.available_backend()[0] != "api")
set_env(BRIDGE_TRANSCRIBE_BACKEND="api", GROQ_API_KEY="test-key-not-real")
backend, detail = tr.available_backend()
check("api explicit opt-in", backend == "api"
      and "test-key-not-real" not in detail)

seen = {}


class FakeResp:
    def read(self):
        return json.dumps({"text": "transcribed via api"}).encode()

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def fake_opener(req, timeout=None):
    seen["auth"] = req.headers.get("Authorization")
    seen["body"] = req.data
    seen["url"] = req.full_url
    return FakeResp()


result = tr.transcribe_file(audio, opener=fake_opener)
check("api backend transcribes (mocked)",
      result.text == "transcribed via api" and result.backend == "api")
check("api sends auth + file, key not in body",
      seen["auth"] == "Bearer test-key-not-real"
      and b"voice.ogg" in seen["body"]
      and b"test-key-not-real" not in seen["body"])

# --- request enrichment ------------------------------------------------------
queue_dir = TMP / "queue"
for sub in ("requests", "replies", "claims", "outbound", "failed", "media"):
    (queue_dir / sub).mkdir(parents=True)
media_file = queue_dir / "media" / "r1-voice.ogg"
media_file.write_bytes(b"fake-ogg")
req = {"id": "r1", "text": "caption here",
       "media": {"kind": "voice", "path": str(media_file)}}
set_env(BRIDGE_TRANSCRIBE_CMD=f"{sys.executable} {fake_cmd} {{file}}")
check("enrich changes request", tr.enrich_request(req, media_root=queue_dir / "media"))
check("transcript fields set",
      req["transcript_status"] == "done" and req["transcript"] == "سلام دنیا"
      and req["media"]["transcript"] == "سلام دنیا")
check("caption kept, transcript merged into text",
      req["text"].startswith("caption here")
      and "[voice transcript] سلام دنیا" in req["text"])
check("enrich idempotent", not tr.enrich_request(
    req, media_root=queue_dir / "media")
    and req["text"].count("[voice transcript]") == 1)

req2 = {"id": "r2", "text": "", "media": {"kind": "voice",
                                           "path": str(media_file)}}
set_env(BRIDGE_TRANSCRIBE_BACKEND="off")
check("unavailable recorded, text untouched",
      tr.enrich_request(req2, media_root=queue_dir / "media")
      and req2["transcript_status"] == "unavailable" and req2["text"] == "")

outside = TMP / "outside.ogg"
outside.write_bytes(b"x")
req3 = {"id": "r3", "text": "", "media": {"kind": "voice",
                                           "path": str(outside)}}
set_env(BRIDGE_TRANSCRIBE_CMD=f"{sys.executable} {fake_cmd} {{file}}")
check("media path outside queue/media refused",
      tr.enrich_request(req3, media_root=queue_dir / "media")
      and req3["transcript_status"] == "failed")

check("non-voice untouched", not tr.enrich_request(
    {"id": "r4", "text": "hi", "media": {"kind": "photo",
                                         "path": str(media_file)}},
    media_root=queue_dir / "media"))
check("media-pending untouched", not tr.enrich_request(
    {"id": "r5", "text": "", "media_pending": True,
     "media": {"kind": "voice", "path": str(media_file)}},
    media_root=queue_dir / "media"))

# --- watcher (--once semantics) ----------------------------------------------
rid = str(uuid.uuid4())
voice_media = queue_dir / "media" / f"{rid}-voice.ogg"
voice_media.write_bytes(b"fake-ogg")
atomic_write(queue_dir / "requests" / f"{rid}.json",
             {"id": rid, "text": "",
              "media": {"kind": "voice", "path": str(voice_media)}})
rid_done = str(uuid.uuid4())
atomic_write(queue_dir / "requests" / f"{rid_done}.json",
             {"id": rid_done, "text": "",
              "media": {"kind": "voice", "path": str(voice_media)}})
atomic_write(queue_dir / "replies" / f"{rid_done}.json", {"text": "done"})
updated = tr.watch(queue_dir, once=True)
on_disk = load_json(queue_dir / "requests" / f"{rid}.json")
check("watch enriches voice request once",
      updated == 1 and on_disk["transcript_status"] == "done"
      and "سلام دنیا" in on_disk["text"])
check("watch writes transcript sidecar",
      (queue_dir / "media" / f"{rid}.transcript.txt")
      .read_text(encoding="utf-8").strip() == "سلام دنیا")
check("watch skips request with reply",
      "transcript_status" not in load_json(
          queue_dir / "requests" / f"{rid_done}.json"))
check("watch second pass is a no-op", tr.watch(queue_dir, once=True) == 0)

# --- status panel: counts only, no content ------------------------------------
base = TMP / "panel"
(base / "queue" / "requests").mkdir(parents=True)
for sub in ("replies", "claims", "outbound", "failed", "media"):
    (base / "queue" / sub).mkdir(parents=True)
secret = "SECRET-MESSAGE-TEXT-xyz"
atomic_write(base / "queue" / "requests" / "abc.json",
             {"id": "abc", "chat_id": 424242, "text": secret})
atomic_write(base / "queue" / "failed" / "bad.json", {"text": secret})
(base / "queue" / "claims" / "abc.claim").touch()
(base / "heartbeat").write_text("0")
(base / "config.json").write_text(json.dumps(
    {"bot_token": "111:SECRETTOKEN", "queue_dir": "./queue"}))
set_env()
status = collect_status(base)
blob = json.dumps(status) + render_html(status)
check("panel counts queue", status["queue"]["pending_requests"] == 1
      and status["queue"]["failed_parked"] == 1
      and status["queue"]["active_claims"] == 1)
check("panel leaks no content/ids/token",
      secret not in blob and "424242" not in blob
      and "SECRETTOKEN" not in blob and "abc" not in blob)
check("panel daemon down reported", status["ok"] is False
      and status["daemon_alive"] is False)

try:
    assert_loopback("0.0.0.0")
    check("non-loopback bind refused", False)
except SystemExit:
    check("non-loopback bind refused", True)
check("loopback allowed", assert_loopback("127.0.0.1") == "127.0.0.1")

server = serve("127.0.0.1", 0, base=base)
port = server.server_address[1]
threading.Thread(target=server.serve_forever, daemon=True).start()
try:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/status.json",
                                timeout=5) as resp:
        data = json.loads(resp.read())
        check("panel json endpoint", data["queue"]["pending_requests"] == 1
              and resp.headers.get("Cache-Control") == "no-store")
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as resp:
        page = resp.read().decode()
        check("panel html endpoint", "Pending requests" in page
              and secret not in page)
    try:
        urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=5)
        check("healthz 503 when daemon down", False)
    except urllib.error.HTTPError as e:
        check("healthz 503 when daemon down", e.code == 503)
    try:
        req_post = urllib.request.Request(
            f"http://127.0.0.1:{port}/", data=b"x", method="POST")
        urllib.request.urlopen(req_post, timeout=5)
        check("panel is read-only", False)
    except urllib.error.HTTPError as e:
        check("panel is read-only", e.code == 405)
finally:
    server.shutdown()
    server.server_close()

# --- install.sh ----------------------------------------------------------------
install_copy = TMP / "install-copy"
shutil.copytree(ROOT, install_copy, ignore=shutil.ignore_patterns(
    ".git", "queue", "outbox", "config.json", "daemon.log", "daemon.pid",
    "daemon.instance.lock", "heartbeat", "state.json", "cancelled.json",
    "__pycache__", "*.pyc", "muse-bale-bridge-v2.service.example",
    ".venv-stt", "models", ".tts", "history.jsonl", "thinking.json",
    "secrets.local.json", "IMPLEMENTATION-REPORT.fa.md"))
env = dict(os.environ, BALE_BOT_TOKEN="123456789:" + "A" * 35)
env.pop("BRIDGE_USER_ID", None)
proc = subprocess.run(
    ["bash", "install.sh", "--dir", str(install_copy),
     "--user-id", "111222333", "--skip-tests"],
    cwd=install_copy, env=env, capture_output=True, text=True, timeout=60)
check("installer runs", proc.returncode == 0)
cfg_path = install_copy / "config.json"
cfg = json.loads(cfg_path.read_text())
check("installer config correct",
      cfg["allowed_user_ids"] == [111222333]
      and cfg["bot_token"] == "123456789:" + "A" * 35)
check("installer config mode 0600",
      stat.S_IMODE(cfg_path.stat().st_mode) == 0o600)
check("installer queue dirs", (install_copy / "queue" / "requests").is_dir()
      and (install_copy / "outbox").is_dir())
check("installer token not printed",
      "123456789:" not in proc.stdout + proc.stderr)

proc2 = subprocess.run(
    ["bash", "install.sh", "--dir", str(install_copy),
     "--user-id", "999", "--skip-tests"],
    cwd=install_copy, env=env, capture_output=True, text=True, timeout=60)
cfg2 = json.loads(cfg_path.read_text())
check("installer never overwrites config without --force",
      proc2.returncode == 0 and cfg2["allowed_user_ids"] == [111222333])
check("installer warns explicit choices not applied over existing config",
      "WARNING" in proc2.stdout and "NOT applied" in proc2.stdout)
check("installer writes local service file, not the tracked example",
      (install_copy / "muse-bale-bridge-v2.service.local").exists()
      and not (install_copy / "muse-bale-bridge-v2.service.example").exists())

proc3 = subprocess.run(["bash", "install.sh", "--help"],
                       cwd=install_copy, capture_output=True, text=True,
                       timeout=30)
check("installer --help", proc3.returncode == 0
      and "--user-id" in proc3.stdout)

fresh = TMP / "install-fresh"
proc4 = subprocess.run(
    ["bash", str(install_copy / "install.sh"), "--dir", str(fresh),
     "--user-id", "555", "--no-token", "--skip-tests"],
    cwd=TMP, env={k: v for k, v in env.items()
                  if k != "BALE_BOT_TOKEN"},
    capture_output=True, text=True, timeout=60)
cfg4 = json.loads((fresh / "config.json").read_text()) \
    if (fresh / "config.json").exists() else {}
check("installer copies to fresh dir, vault marker token",
      proc4.returncode == 0 and cfg4.get("allowed_user_ids") == [555]
      and cfg4.get("bot_token") == "hsurr:custom.bale-bridge"
      and (fresh / "bridge" / "daemon.py").exists()
      and not (fresh / "queue" / "requests" / "abc.json").exists())

# Private runtime data in the source must not ride along to a fresh dir.
(install_copy / "history.jsonl").write_text("{}\n")
(install_copy / "secrets.local.json").write_text("{}\n")
(install_copy / "thinking.json").write_text("{}\n")
fresh2 = TMP / "install-fresh2"
proc5 = subprocess.run(
    ["bash", str(install_copy / "install.sh"), "--dir", str(fresh2),
     "--user-id", "556", "--no-token", "--skip-tests"],
    cwd=TMP, env={k: v for k, v in env.items()
                  if k != "BALE_BOT_TOKEN"},
    capture_output=True, text=True, timeout=60)
check("installer does not copy private data",
      proc5.returncode == 0
      and not (fresh2 / "history.jsonl").exists()
      and not (fresh2 / "secrets.local.json").exists()
      and not (fresh2 / "thinking.json").exists()
      and not (fresh2 / "config.json.bak").exists())

# --- regression: tts/transcribe/panel hardening ------------------------------
from bridge import tts as tts_mod

# synthesize never raises: bad timeout value + uncreatable dest dir
os.environ["BRIDGE_TTS_TIMEOUT"] = "not-a-number"
os.environ["BRIDGE_TTS_BACKEND"] = "off"
res = tts_mod.synthesize("سلام", TMP / "x.ogg")
check("tts bad timeout env does not raise", res.ok is False)
blocker = TMP / "blocker"
blocker.write_text("file, not a dir")
res = tts_mod.synthesize("سلام", blocker / "sub" / "x.ogg")
check("tts uncreatable dest dir does not raise", res.ok is False)
os.environ.pop("BRIDGE_TTS_TIMEOUT", None)

# auto fallback chain: failing command backend falls through to piper
os.environ["BRIDGE_TTS_BACKEND"] = "auto"
os.environ["BRIDGE_TTS_CMD"] = "false {text} {out} {lang} {literal}"
model = TMP / "fa_IR-test-medium.onnx"
model.write_bytes(b"fake")
os.environ["BRIDGE_TTS_PIPER_MODEL"] = str(model)
os.environ["BRIDGE_TTS_PIPER_BIN"] = f"{sys.executable} -c pass"
orig_run = tts_mod.subprocess.run
def fake_run(args, **kw):
    if isinstance(args, list) and "-m" in args and str(model) in args:
        out = Path(args[args.index("-f") + 1])
        out.write_bytes(b"RIFFfake-wav")
        return subprocess.CompletedProcess(args, 0, "", "")
    return orig_run(args, **kw)
tts_mod.subprocess.run = fake_run
try:
    dest_wav = TMP / "voice-out.wav"  # dest .wav must not self-delete
    res = tts_mod.synthesize("سلام دنیا", dest_wav)
finally:
    tts_mod.subprocess.run = orig_run
check("tts auto falls back command->piper, dest .wav kept",
      res.ok and res.backend == "piper" and dest_wav.exists()
      and dest_wav.stat().st_size > 0)
check("tts no temp leftovers",
      not list(TMP.glob("voice-out.tmp-*")))

# command template: env vars carry text, literal braces survive
os.environ.pop("BRIDGE_TTS_PIPER_MODEL", None)
os.environ.pop("BRIDGE_TTS_PIPER_BIN", None)
os.environ["BRIDGE_TTS_BACKEND"] = "command"
os.environ["BRIDGE_TTS_CMD"] = (
    "printf '%s' \"$BRIDGE_TTS_TEXT\" > \"$BRIDGE_TTS_OUT\"; "
    "echo '{not_a_placeholder}' >/dev/null")
res = tts_mod.synthesize("hello {world}", TMP / "cmd-out.ogg")
check("tts command env text + literal braces",
      res.ok and (TMP / "cmd-out.ogg").read_text() == "hello {world}")
for var in ("BRIDGE_TTS_BACKEND", "BRIDGE_TTS_CMD"):
    os.environ.pop(var, None)

# piper env model nonexistent: clear detail, no crash
os.environ["BRIDGE_TTS_BACKEND"] = "piper"
os.environ["BRIDGE_TTS_PIPER_MODEL"] = str(TMP / "nope.onnx")
status = tts_mod.backend_status()
check("piper missing env model reported clearly",
      status["backend"] == "unavailable"
      and "does not exist" in status["detail"])
os.environ.pop("BRIDGE_TTS_BACKEND", None)
os.environ.pop("BRIDGE_TTS_PIPER_MODEL", None)

# _to_opus: ffmpeg failure never copies WAV into .ogg
src_wav = TMP / "in.wav"; src_wav.write_bytes(b"RIFFfake")
dst_ogg = TMP / "out.ogg"; dst_ogg.write_bytes(b"partial")
orig_which = tts_mod.shutil.which
tts_mod.shutil.which = lambda name: "/usr/bin/ffmpeg"
tts_mod.subprocess.run = lambda args, **kw: subprocess.CompletedProcess(
    args, 1, b"", b"boom")
try:
    out = tts_mod._to_opus(src_wav, dst_ogg)
finally:
    tts_mod.shutil.which = orig_which
    tts_mod.subprocess.run = orig_run
check("opus conversion failure returns None, no wav-in-ogg",
      out is None and not dst_ogg.exists())

# transcribe API: http non-localhost refused, filename sanitized, bounded
set_env(BRIDGE_TRANSCRIBE_BACKEND="api", GROQ_API_KEY="test-key-not-real",
        BRIDGE_TRANSCRIBE_API_URL="http://evil.example.com/v1/transcribe")
try:
    tr.transcribe_file(audio, opener=fake_opener)
    check("api http non-localhost refused", False)
except tr.TranscriptionError:
    check("api http non-localhost refused", True)
check("api filename sanitized",
      tr._safe_filename('../../etc/pa"ss\r\nwd.ogg') == "pa_ss__wd.ogg"
      and "/" not in tr._safe_filename("a/b.ogg"))

class HugeResp(FakeResp):
    def read(self, n=-1):
        return b"x" * (tr._API_MAX_RESPONSE + 10)
set_env(BRIDGE_TRANSCRIBE_BACKEND="api", GROQ_API_KEY="test-key-not-real")
try:
    tr.transcribe_file(audio, opener=lambda req, timeout=None: HugeResp())
    check("api oversized response refused", False)
except tr.TranscriptionError:
    check("api oversized response refused", True)
set_env()

# enrich race: reply appears / request deleted during transcription
race_id = str(uuid.uuid4())
atomic_write(queue_dir / "requests" / f"{race_id}.json",
             {"id": race_id, "text": "",
              "media": {"kind": "voice", "path": str(voice_media)}})
def racing_transcriber(path):
    atomic_write(queue_dir / "replies" / f"{race_id}.json", {"text": "x"})
    return tr.Transcript("late", "command")
changed = tr.enrich_request_file(queue_dir / "requests" / f"{race_id}.json",
                                 transcriber=racing_transcriber)
check("enrich gives up when reply appears mid-transcription",
      changed is False
      and "transcript_status" not in load_json(
          queue_dir / "requests" / f"{race_id}.json")
      and not (queue_dir / "media" / f"{race_id}.transcript.txt").exists())

gone_id = str(uuid.uuid4())
atomic_write(queue_dir / "requests" / f"{gone_id}.json",
             {"id": gone_id, "text": "",
              "media": {"kind": "voice", "path": str(voice_media)}})
def deleting_transcriber(path):
    (queue_dir / "requests" / f"{gone_id}.json").unlink()
    return tr.Transcript("late", "command")
changed = tr.enrich_request_file(queue_dir / "requests" / f"{gone_id}.json",
                                 transcriber=deleting_transcriber)
check("enrich does not resurrect deleted request or sidecar",
      changed is False
      and not (queue_dir / "requests" / f"{gone_id}.json").exists()
      and not (queue_dir / "media" / f"{gone_id}.transcript.txt").exists())

# CLI parsing: invalid values exit 2, no traceback
for argv, fn in ((["--interval", "abc"], tr.main),
                 (["--request"], tr.main),
                 (["--port", "abc"], __import__(
                     "bridge.status_panel", fromlist=["main"]).main),
                 (["--port", "99999"], __import__(
                     "bridge.status_panel", fromlist=["main"]).main)):
    try:
        fn(argv)
        check(f"cli rejects {argv}", False)
    except SystemExit as e:
        check(f"cli rejects {argv}", e.code == 2)

# status panel IPv6 loopback bind (skip where IPv6 unavailable)
try:
    server6 = serve("::1", 0, base=base)
except OSError:
    server6 = None
if server6 is not None:
    threading.Thread(target=server6.serve_forever, daemon=True).start()
    try:
        with urllib.request.urlopen(
                f"http://[::1]:{server6.server_address[1]}/healthz",
                timeout=5) as resp:
            code6 = resp.status
    except urllib.error.HTTPError as e:
        code6 = e.code
    finally:
        server6.shutdown(); server6.server_close()
    check("panel binds ::1", code6 in (200, 503))

# voice prefs: unwritable location returns False, concurrent sets safe
from bridge.voice_prefs import VoicePrefs
bad_prefs = VoicePrefs(blocker / "voice_prefs.json")
check("voice prefs OSError returns False",
      bad_prefs.set(1, "mana") is False)
prefs = VoicePrefs(TMP / "prefs" / "voice_prefs.json")
threads = [threading.Thread(target=prefs.set, args=(i, "mana"))
           for i in range(20)]
[t.start() for t in threads]; [t.join() for t in threads]
check("voice prefs concurrent sets all persist",
      all(prefs.get(i) == "mana" for i in range(20)))

# fa_voice espeak: -- before text, failure raises
sys.path.insert(0, str(ROOT))
import fa_voice
captured = {}
class FakeAva(fa_voice.Ava):
    def __init__(self):
        self.sym = {"<unk>": 0, "<bos>": 1, "<eos>": 2, "<sp>": 3}
        self.symbols = []
orig_fa_run = fa_voice.subprocess.run
def fake_espeak(args, **kw):
    captured["args"] = args
    return subprocess.CompletedProcess(args, 0, "həloʊ", "")
fa_voice.subprocess.run = fake_espeak
try:
    FakeAva()._en_symbols("-danger --help")
finally:
    fa_voice.subprocess.run = orig_fa_run
check("espeak text after --", captured["args"][-2:] == ["--", "-danger --help"])
fa_voice.subprocess.run = lambda args, **kw: subprocess.CompletedProcess(
    args, 3, "", "bad voice")
try:
    FakeAva()._en_symbols("hello")
    check("espeak failure raises", False)
except RuntimeError:
    check("espeak failure raises", True)
finally:
    fa_voice.subprocess.run = orig_fa_run


print(f"ALL PASS ({PASS} checks)")
