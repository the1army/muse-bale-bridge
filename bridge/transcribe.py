"""Voice auto-transcription: pluggable backends, no new paid key required.

Backends (``BRIDGE_TRANSCRIBE_BACKEND`` = auto|tinyasr|command|whisper|
faster-whisper|api|off, default ``auto``):

- ``tinyasr``: the local TinyASR en-fa model (Persian + English,
  GPL-3.0-or-later, optional install -- see docs/EXTRAS.md). Runs in
  ``.venv-stt`` next to the install with local model files under
  ``models/tinyasr/``; fully offline, audio never leaves the machine.
  Installed only with explicit consent (installer ``--stt``/``--voice``
  or its prompt); a voice note never triggers a download.

- ``command``: any local command you already have, via
  ``BRIDGE_TRANSCRIBE_CMD`` (``{file}`` / ``{lang}`` placeholders, or the
  audio path is appended). Stdout is the transcript, plain text or
  ``{"text": "..."}`` JSON. This is the universal hook: whisper.cpp,
  vosk, a wrapper script, anything.
- ``faster-whisper``: the ``faster_whisper`` Python module, if installed
  (``pip install faster-whisper``). The model is loaded once and cached,
  from local files only -- it is NEVER downloaded silently. To fetch a
  model on first use, explicitly set
  ``BRIDGE_TRANSCRIBE_ALLOW_DOWNLOAD=1``. Execution is bounded by
  ``BRIDGE_TRANSCRIBE_TIMEOUT`` (a timed-out run is abandoned in a
  daemon thread; it cannot be force-killed in-process).
- ``whisper``: the ``whisper`` CLI from openai-whisper, if on PATH
  (first run downloads the model).
- ``api``: an OpenAI-compatible transcription endpoint, ONLY when
  explicitly selected AND a key you already have is in the environment
  (``GROQ_API_KEY`` / ``OPENAI_API_KEY`` / ``BRIDGE_TRANSCRIBE_API_KEY``).
  Audio is never sent to a third party just because a key happens to be
  in the environment: ``auto`` never picks this backend.

``auto`` order: command (if configured) -> tinyasr -> faster-whisper ->
whisper CLI -> unavailable. When nothing is available the request is left untouched
except for an honest ``transcript_status: "unavailable"`` note; the
worker still gets the voice file path exactly as before.

Integration, best first:

1. In ``Daemon._fill_media`` (daemon.py), before ``media_pending`` is
   cleared -- the hook already skips media-pending requests, so the
   transcript is guaranteed to be in the request before any worker
   claims it::

       from .transcribe import transcribe_media_inplace
       transcribe_media_inplace(req)   # never raises

2. No daemon change: run the watcher next to the daemon::

       python3 -m bridge.transcribe --watch            # poll queue/
       python3 -m bridge.transcribe --watch --once     # cron / tests

   The watcher enriches voice/audio requests in place and
   drops a ``queue/media/<id>.transcript.txt`` sidecar. Honest limit:
   without (1) there is a race -- a worker may claim the request before
   transcription finishes, so it should re-read the request file (or
   check the sidecar) if ``transcript_status`` is absent.

CLI::

    python3 -m bridge.transcribe --check          # which backend, if any
    python3 -m bridge.transcribe voice.ogg        # print transcript
    python3 -m bridge.transcribe --request queue/requests/<id>.json

Env: BRIDGE_TRANSCRIBE_BACKEND, BRIDGE_TRANSCRIBE_CMD,
BRIDGE_TRANSCRIBE_LANG (e.g. ``fa``; unset = auto-detect),
BRIDGE_TRANSCRIBE_MODEL (default ``base``), BRIDGE_TRANSCRIBE_TIMEOUT
(seconds, default 300), BRIDGE_TRANSCRIBE_MAX_MB (default 25),
BRIDGE_TRANSCRIBE_API_URL / _API_KEY / _API_MODEL.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import importlib.util
import json
import os
import shlex
import shutil
import subprocess
import sys
import re
import tempfile
import threading
import time
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from pathlib import Path

from .queue import atomic_write, load_json

VOICE_KINDS = ("voice", "audio")
MARKER = "[voice transcript]"

UNAVAILABLE_HINT = (
    "no transcription backend available. Enable one (no new paid key "
    "needed): re-run install.sh --stt for local TinyASR (fa/en), or "
    "pip install faster-whisper, or install the whisper CLI, "
    "or set BRIDGE_TRANSCRIBE_CMD to a local command, or -- only if you "
    "already have one -- set BRIDGE_TRANSCRIBE_BACKEND=api with "
    "GROQ_API_KEY/OPENAI_API_KEY in the environment."
)


class TranscriptionUnavailable(RuntimeError):
    """No backend is configured/installed (not a transcription failure)."""


class TranscriptionError(RuntimeError):
    """A backend ran but failed."""


@dataclass
class Transcript:
    text: str
    backend: str
    language: str | None = None


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def _timeout() -> float:
    try:
        return max(5.0, float(_env("BRIDGE_TRANSCRIBE_TIMEOUT") or 300))
    except ValueError:
        return 300.0


def _max_bytes() -> int:
    try:
        return max(1, int(_env("BRIDGE_TRANSCRIBE_MAX_MB") or 25)) * 1024 * 1024
    except ValueError:
        return 25 * 1024 * 1024


def _api_key() -> tuple[str, str, str] | None:
    """(key, url, model) from an already-existing key, or None.

    The key value is returned for the Authorization header only; it is
    never logged or included in any status output."""
    if _env("BRIDGE_TRANSCRIBE_API_KEY"):
        return (_env("BRIDGE_TRANSCRIBE_API_KEY"),
                _env("BRIDGE_TRANSCRIBE_API_URL")
                or "https://api.openai.com/v1/audio/transcriptions",
                _env("BRIDGE_TRANSCRIBE_API_MODEL") or "whisper-1")
    if _env("GROQ_API_KEY"):
        return (_env("GROQ_API_KEY"),
                _env("BRIDGE_TRANSCRIBE_API_URL")
                or "https://api.groq.com/openai/v1/audio/transcriptions",
                _env("BRIDGE_TRANSCRIBE_API_MODEL")
                or "whisper-large-v3-turbo")
    if _env("OPENAI_API_KEY"):
        return (_env("OPENAI_API_KEY"),
                _env("BRIDGE_TRANSCRIBE_API_URL")
                or "https://api.openai.com/v1/audio/transcriptions",
                _env("BRIDGE_TRANSCRIBE_API_MODEL") or "whisper-1")
    return None


def available_backend() -> tuple[str | None, str]:
    """(backend name or None, human detail). Never includes key values,
    never runs anything, never touches the network."""
    choice = (_env("BRIDGE_TRANSCRIBE_BACKEND") or "auto").lower()
    if choice == "off":
        return None, "disabled (BRIDGE_TRANSCRIBE_BACKEND=off)"
    if choice in ("auto", "command") and _env("BRIDGE_TRANSCRIBE_CMD"):
        return "command", "BRIDGE_TRANSCRIBE_CMD is set"
    if choice == "command":
        return None, "BRIDGE_TRANSCRIBE_CMD is not set"
    if choice in ("auto", "tinyasr") and _tinyasr_setup() is not None:
        return "tinyasr", "TinyASR en-fa model installed (local, offline)"
    if choice == "tinyasr":
        return None, ("TinyASR not installed (run install.sh --stt; "
                      "nothing is downloaded without consent)")
    if choice in ("auto", "faster-whisper") and \
            importlib.util.find_spec("faster_whisper") is not None:
        return "faster-whisper", "faster_whisper module installed (local)"
    if choice == "faster-whisper":
        return None, "faster_whisper module not installed"
    if choice in ("auto", "whisper") and shutil.which("whisper"):
        return "whisper", "whisper CLI on PATH (local)"
    if choice == "whisper":
        return None, "whisper CLI not on PATH"
    if choice == "api":
        if _api_key():
            return "api", "existing API key in environment (explicit opt-in)"
        return None, "no GROQ_API_KEY/OPENAI_API_KEY in environment"
    if choice != "auto":
        return None, f"unknown BRIDGE_TRANSCRIBE_BACKEND={choice!r}"
    return None, UNAVAILABLE_HINT


# -- backends ---------------------------------------------------------------

def _tinyasr_home() -> Path:
    env = _env("BRIDGE_TINYASR_HOME")
    if env:
        return Path(env).expanduser()
    return Path(__file__).resolve().parent.parent


def _tinyasr_setup() -> tuple[Path, Path, Path, Path] | None:
    """(python, helper, model, vad) if TinyASR is installed, else None.

    Pure filesystem check: never downloads, never runs anything."""
    home = _tinyasr_home()
    model = home / "models" / "tinyasr" / "en-fa.tzf.gz"
    vad = home / "models" / "tinyasr" / "silero_vad.onnx.gz"
    helper = home / "scripts" / "tinyasr-transcribe.py"
    if not (model.is_file() and vad.is_file() and helper.is_file()):
        return None
    venv_py = home / ".venv-stt" / "bin" / "python"
    if venv_py.is_file():
        return venv_py, helper, model, vad
    if importlib.util.find_spec("tinyasr") is not None:
        return Path(sys.executable), helper, model, vad
    return None


def _run_tinyasr(path: Path, language: str | None) -> Transcript:
    setup = _tinyasr_setup()
    if setup is None:
        raise TranscriptionUnavailable(
            "TinyASR not installed (run install.sh --stt)")
    python, helper, model, vad = setup
    argv = [str(python), str(helper), str(path),
            "--model", str(model), "--vad", str(vad)]
    if language in ("fa", "en"):
        argv += ["--language", language]
    try:
        proc = subprocess.run(argv, capture_output=True, text=True,
                              timeout=_timeout())
    except (OSError, subprocess.TimeoutExpired) as e:
        raise TranscriptionError(f"tinyasr failed: {e}") from e
    try:
        data = json.loads((proc.stdout or "").strip().splitlines()[-1])
    except (ValueError, IndexError):
        raise TranscriptionError(
            f"tinyasr exit {proc.returncode}: "
            f"{(proc.stderr or '').strip()[:200]}")
    if proc.returncode != 0 or not data.get("ok"):
        raise TranscriptionError(
            f"tinyasr failed: {str(data.get('error'))[:200]}")
    text = str(data.get("text") or "").strip()
    if not text:
        raise TranscriptionError("tinyasr produced no text (silence?)")
    return Transcript(text, "tinyasr", data.get("language") or language)


def _run_command(path: Path, language: str | None) -> Transcript:
    template = _env("BRIDGE_TRANSCRIBE_CMD")
    if not template:
        raise TranscriptionUnavailable("BRIDGE_TRANSCRIBE_CMD is not set")
    argv = [tok.replace("{file}", str(path))
            .replace("{lang}", language or "")
            for tok in shlex.split(template)]
    if "{file}" not in template:
        argv.append(str(path))
    try:
        proc = subprocess.run(argv, capture_output=True, text=True,
                              timeout=_timeout())
    except (OSError, subprocess.TimeoutExpired) as e:
        raise TranscriptionError(f"transcribe command failed: {e}") from e
    if proc.returncode != 0:
        raise TranscriptionError(
            f"transcribe command exit {proc.returncode}: "
            f"{(proc.stderr or '').strip()[:200]}")
    out = (proc.stdout or "").strip()
    if out.startswith("{"):
        try:
            data = json.loads(out)
            out = str(data.get("text") or "").strip()
            language = data.get("language") or language
        except (ValueError, AttributeError):
            pass
    if not out:
        raise TranscriptionError("transcribe command produced no text")
    return Transcript(out, "command", language)


_FW_MODELS: dict[str, object] = {}
_FW_LOCK = threading.Lock()


def _fw_model(name: str):
    """Load (once, cached) a faster-whisper model. Local files only
    unless BRIDGE_TRANSCRIBE_ALLOW_DOWNLOAD explicitly opts in, so a
    voice note never triggers a surprise network download."""
    with _FW_LOCK:
        if name in _FW_MODELS:
            return _FW_MODELS[name]
        from faster_whisper import WhisperModel
        allow = _env("BRIDGE_TRANSCRIBE_ALLOW_DOWNLOAD").lower() in (
            "1", "true", "yes")
        try:
            model = WhisperModel(name, device="cpu", compute_type="int8",
                                 local_files_only=not allow)
        except TypeError:
            # Very old faster-whisper without local_files_only: only
            # proceed for an existing local path or explicit opt-in.
            if not allow and not Path(name).expanduser().exists():
                raise TranscriptionError(
                    "faster-whisper model not present locally and "
                    "downloads are disabled "
                    "(set BRIDGE_TRANSCRIBE_ALLOW_DOWNLOAD=1 to fetch)")
            model = WhisperModel(name, device="cpu", compute_type="int8")
        _FW_MODELS[name] = model
        return model


def _fw_transcribe(path: Path, language: str | None) -> Transcript:
    model = _fw_model(_env("BRIDGE_TRANSCRIBE_MODEL") or "base")
    segments, info = model.transcribe(str(path), language=language)
    text = "".join(seg.text for seg in segments).strip()
    if not text:
        raise TranscriptionError("faster-whisper produced no text")
    return Transcript(text, "faster-whisper",
                      getattr(info, "language", None) or language)


def _run_faster_whisper(path: Path, language: str | None) -> Transcript:
    try:
        import faster_whisper  # noqa: F401
    except ImportError as e:
        raise TranscriptionUnavailable(
            "faster_whisper module not installed") from e
    # Bounded execution: run in a worker thread and stop waiting after
    # the timeout. The thread is a daemon and cannot be force-killed,
    # but the caller (daemon/watcher) is never blocked past the bound.
    pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="bridge-fw")
    try:
        future = pool.submit(_fw_transcribe, path, language)
        return future.result(timeout=_timeout())
    except concurrent.futures.TimeoutError as e:
        raise TranscriptionError(
            f"faster-whisper timed out after {_timeout():.0f}s") from e
    except TranscriptionError:
        raise
    except Exception as e:
        raise TranscriptionError(
            f"faster-whisper failed: {type(e).__name__}: {e}") from e
    finally:
        pool.shutdown(wait=False)


def _run_whisper_cli(path: Path, language: str | None) -> Transcript:
    exe = shutil.which("whisper")
    if not exe:
        raise TranscriptionUnavailable("whisper CLI not on PATH")
    with tempfile.TemporaryDirectory(prefix="bridge-whisper-") as tmp:
        argv = [exe, str(path),
                "--model", _env("BRIDGE_TRANSCRIBE_MODEL") or "base",
                "--output_format", "txt", "--output_dir", tmp,
                "--fp16", "False"]
        if language:
            argv += ["--language", language]
        try:
            proc = subprocess.run(argv, capture_output=True, text=True,
                                  timeout=_timeout())
        except (OSError, subprocess.TimeoutExpired) as e:
            raise TranscriptionError(f"whisper CLI failed: {e}") from e
        out_file = Path(tmp) / (path.stem + ".txt")
        if proc.returncode != 0 or not out_file.exists():
            raise TranscriptionError(
                f"whisper CLI exit {proc.returncode}: "
                f"{(proc.stderr or '').strip()[:200]}")
        text = out_file.read_text(encoding="utf-8").strip()
    if not text:
        raise TranscriptionError("whisper CLI produced no text")
    return Transcript(text, "whisper", language)


_API_MAX_RESPONSE = 1024 * 1024  # transcript JSON is tiny; cap the read


def _safe_filename(name: str) -> str:
    """Multipart-safe filename: basename only, no quotes/CRLF/paths."""
    base = Path(name or "audio").name
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "_", base).strip("._") or "audio"
    return cleaned[:100]


def _run_api(path: Path, language: str | None, opener=None) -> Transcript:
    found = _api_key()
    if not found:
        raise TranscriptionUnavailable(
            "no GROQ_API_KEY/OPENAI_API_KEY in environment")
    key, url, model = found
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https" and parsed.hostname not in (
            "localhost", "127.0.0.1", "::1"):
        raise TranscriptionError(
            "transcription API URL must be https (http only for localhost)")
    boundary = "bridge-" + uuid.uuid4().hex
    body = b""
    for name, value in (("model", model), ("language", language or "")):
        if not value:
            continue
        body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                 f"name=\"{name}\"\r\n\r\n{value}\r\n").encode()
    body += (f"--{boundary}\r\nContent-Disposition: form-data; "
             f"name=\"file\"; filename=\"{_safe_filename(path.name)}\"\r\n"
             "Content-Type: application/octet-stream\r\n\r\n").encode()
    body += path.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Authorization": f"Bearer {key}",
        "Content-Type": f"multipart/form-data; boundary={boundary}",
    })
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(req, timeout=_timeout()) as resp:
            try:
                raw = resp.read(_API_MAX_RESPONSE + 1)
            except TypeError:  # minimal fake openers in tests
                raw = resp.read()
            if len(raw) > _API_MAX_RESPONSE:
                raise TranscriptionError(
                    "transcription API response too large")
            data = json.loads(raw.decode("utf-8", "replace"))
    except TranscriptionError:
        raise
    except Exception as e:  # never echo the key or the audio
        raise TranscriptionError(
            f"transcription API failed: {type(e).__name__}") from e
    text = str(data.get("text") or "").strip() if isinstance(data, dict) else ""
    if not text:
        raise TranscriptionError("transcription API returned no text")
    return Transcript(text, "api", language)


_RUNNERS = {
    "tinyasr": _run_tinyasr,
    "command": _run_command,
    "faster-whisper": _run_faster_whisper,
    "whisper": _run_whisper_cli,
    "api": _run_api,
}


def transcribe_file(path: str | Path, language: str | None = None,
                    backend: str | None = None, opener=None) -> Transcript:
    """Transcribe one audio file. Raises TranscriptionUnavailable when no
    backend is available, TranscriptionError when a backend fails."""
    p = Path(path)
    if not p.is_file():
        raise TranscriptionError(f"audio file not found: {p}")
    if p.stat().st_size > _max_bytes():
        raise TranscriptionError(
            f"audio file too large (>{_max_bytes() // (1024 * 1024)} MB cap)")
    if backend is None:
        backend, detail = available_backend()
        if backend is None:
            raise TranscriptionUnavailable(detail)
    runner = _RUNNERS.get(backend)
    if runner is None:
        raise TranscriptionUnavailable(f"unknown backend {backend!r}")
    lang = language if language is not None else (_env("BRIDGE_TRANSCRIBE_LANG") or None)
    if backend == "api":
        return _run_api(p, lang, opener=opener)
    return runner(p, lang)


# -- request enrichment -------------------------------------------------------

def _merge_text(req: dict, transcript: str) -> None:
    """Put the transcript where the existing worker already looks
    (``text``), keeping any caption. Idempotent."""
    current = (req.get("text") or "").strip()
    addition = f"{MARKER} {transcript}"
    if addition in current:
        return
    req["text"] = f"{current}\n\n{addition}" if current else addition


def enrich_request(req: dict, *, media_root: Path | None = None,
                   force: bool = False, transcriber=None) -> bool:
    """Add transcript fields to a request dict in place. Returns True if
    the dict changed. Never raises: failures are recorded as
    ``transcript_status``/``transcript_error`` and the original request
    (voice file path included) is preserved for the worker."""
    if not isinstance(req, dict):
        return False
    media = req.get("media")
    if not isinstance(media, dict) or media.get("kind") not in VOICE_KINDS:
        return False
    if req.get("media_pending"):
        return False
    if not force and req.get("transcript_status") in ("done", "failed",
                                                      "unavailable"):
        return False
    raw_path = media.get("path")
    if not raw_path or not isinstance(raw_path, str):
        return False
    path = Path(raw_path)
    if media_root is not None:
        try:
            resolved = path.resolve()
            root = Path(media_root).resolve()
        except OSError:
            return False
        if root not in resolved.parents:
            req["transcript_status"] = "failed"
            req["transcript_error"] = "media path outside queue/media"
            return True
        path = resolved
    if not path.is_file():
        return False  # download may still be landing; try next poll
    try:
        result = (transcriber or transcribe_file)(path)
    except TranscriptionUnavailable as e:
        req["transcript_status"] = "unavailable"
        req["transcript_error"] = str(e)[:300]
        return True
    except Exception as e:
        req["transcript_status"] = "failed"
        req["transcript_error"] = f"{type(e).__name__}: {e}"[:300]
        return True
    req["transcript"] = result.text
    req["transcript_status"] = "done"
    req["transcript_backend"] = result.backend
    if result.language:
        req["transcript_language"] = result.language
    req.pop("transcript_error", None)
    media["transcript"] = result.text
    _merge_text(req, result.text)
    return True


def transcribe_media_inplace(req: dict) -> bool:
    """Daemon hook point: call in ``_fill_media`` after the download and
    before ``media_pending`` is cleared. Never raises."""
    try:
        return enrich_request(req)
    except Exception:
        return False


def enrich_request_file(path: Path, *, force: bool = False,
                        transcriber=None) -> bool:
    """Enrich one queue/requests/<id>.json on disk, atomically.

    Guards against resurrecting a request the daemon already delivered
    and deleted: if the file vanished or changed under us, re-read and
    merge onto the fresh copy, or give up. Skips requests that already
    have a reply (delivery is imminent/done)."""
    path = Path(path)
    try:
        before = path.stat()
    except OSError:
        return False
    req = load_json(path)
    if not isinstance(req, dict):
        return False
    queue_dir = path.parent.parent
    if (queue_dir / "replies" / path.name).exists():
        return False
    if not enrich_request(req, media_root=queue_dir / "media",
                          force=force, transcriber=transcriber):
        return False
    try:
        after = path.stat()
    except OSError:
        return False  # delivered + deleted while transcribing; don't revive
    if (after.st_mtime_ns, after.st_size) != (before.st_mtime_ns,
                                              before.st_size):
        fresh = load_json(path)
        if not isinstance(fresh, dict) or \
                fresh.get("transcript_status") == "done":
            return False
        for key in ("transcript", "transcript_status", "transcript_backend",
                    "transcript_language", "transcript_error"):
            if key in req:
                fresh[key] = req[key]
        if isinstance(fresh.get("media"), dict) and \
                isinstance(req.get("media"), dict) and \
                req["media"].get("transcript"):
            fresh["media"]["transcript"] = req["media"]["transcript"]
        if req.get("transcript"):
            _merge_text(fresh, req["transcript"])
        req = fresh
    # Final race check immediately before writing: if the daemon
    # delivered (reply appeared) or deleted the request while we were
    # transcribing, do not resurrect or overwrite it.
    if (queue_dir / "replies" / path.name).exists() or not path.exists():
        return False
    atomic_write(path, req)
    if req.get("transcript_status") == "done" and req.get("transcript") \
            and path.exists():
        sidecar = queue_dir / "media" / f"{path.stem}.transcript.txt"
        try:
            fd = os.open(sidecar, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(req["transcript"] + "\n")
        except OSError:
            pass
    return True


def watch(queue_dir: Path, *, once: bool = False, interval: float = 1.0,
          transcriber=None) -> int:
    """Poll queue/requests and enrich voice requests. Returns how many
    request files were updated (in --once mode / total when stopped)."""
    requests = Path(queue_dir) / "requests"
    total = 0
    while True:
        try:
            paths = sorted(requests.glob("*.json"),
                           key=lambda p: p.stat().st_mtime)
        except OSError:
            paths = []
        for path in paths:
            try:
                if enrich_request_file(path, transcriber=transcriber):
                    total += 1
                    print(f"transcribe: updated {path.name}", flush=True)
            except Exception as e:  # one bad file never kills the watcher
                print(f"transcribe: {path.name}: {type(e).__name__}",
                      file=sys.stderr, flush=True)
        if once:
            return total
        time.sleep(max(0.1, interval))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="bridge.transcribe",
        description="Voice auto-transcription for the Bale bridge")
    parser.add_argument("--check", action="store_true",
                        help="print which backend is available (JSON)")
    parser.add_argument("--watch", action="store_true",
                        help="poll queue/requests and enrich voice requests")
    parser.add_argument("--once", action="store_true",
                        help="with --watch: one pass, then exit")
    parser.add_argument("--queue", metavar="DIR",
                        help="queue directory for --watch")
    parser.add_argument("--interval", type=float, default=1.0,
                        help="--watch poll interval seconds (default 1)")
    parser.add_argument("--request", metavar="FILE",
                        help="enrich one queue/requests/<id>.json")
    parser.add_argument("--force", action="store_true",
                        help="with --request: re-transcribe even if done")
    parser.add_argument("file", nargs="?",
                        help="audio file to transcribe and print")
    args = parser.parse_args(argv)
    if args.interval <= 0:
        parser.error("--interval must be positive")
    if args.check:
        backend, detail = available_backend()
        print(json.dumps({"backend": backend, "detail": detail},
                         ensure_ascii=False))
        return 0 if backend else 3
    if args.watch:
        queue_dir = Path(args.queue) if args.queue else Path(
            _env("BRIDGE_QUEUE_DIR") or
            Path(__file__).resolve().parent.parent / "queue")
        try:
            watch(queue_dir, once=args.once, interval=args.interval)
        except KeyboardInterrupt:
            pass
        return 0
    if args.request:
        path = Path(args.request)
        changed = enrich_request_file(path, force=args.force)
        req = load_json(path, {})
        if not isinstance(req, dict):
            req = {}
        print(json.dumps({
            "changed": changed,
            "transcript_status": req.get("transcript_status"),
            "transcript": req.get("transcript"),
        }, ensure_ascii=False))
        return 0 if req.get("transcript_status") == "done" else 3
    if args.file:
        try:
            result = transcribe_file(args.file)
        except TranscriptionUnavailable as e:
            print(f"unavailable: {e}", file=sys.stderr)
            return 3
        except TranscriptionError as e:
            print(f"error: {e}", file=sys.stderr)
            return 1
        print(result.text)
        return 0
    parser.print_usage(sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
