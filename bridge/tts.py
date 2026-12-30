"""Voice replies: text -> Bale voice note (OGG/Opus), pluggable TTS.

When a request arrived as voice/audio and the worker's reply
has text, the daemon can speak the reply back as a voice note instead
of sending text (config ``voice_reply_to_voice``, default on; a reply
may force it with ``"voice": true`` or opt out with ``"voice": false``).
If synthesis or the voice send fails, the daemon falls back to the
plain text reply — the user always gets an answer.

Backends (``BRIDGE_TTS_BACKEND`` = auto|command|piper|muse|off):

- ``command``: any local command via ``BRIDGE_TTS_CMD`` with ``{text}``
  / ``{out}`` / ``{lang}`` placeholders (shell-quoted for you; other
  braces stay literal); it must write an audio file to ``{out}``.
  The same values are also passed safely in the environment as
  ``$BRIDGE_TTS_TEXT`` / ``$BRIDGE_TTS_OUT`` / ``$BRIDGE_TTS_LANG`` --
  prefer those in your own scripts. Universal hook for espeak-ng, a
  wrapper script, anything.
- ``piper``: offline Piper TTS. Needs a voice model: set
  ``BRIDGE_TTS_PIPER_MODEL`` to a ``.onnx`` path (e.g. the Persian
  ``fa_IR-amir-medium``), or drop models in ``.tts/voices/`` next to the
  repo. The piper executable is ``BRIDGE_TTS_PIPER_BIN``, else
  ``.tts/venv/bin/python -m piper``, else ``piper`` on PATH. Output is
  converted to OGG/Opus with ffmpeg when available (Bale voice
  notes want Opus); without ffmpeg the WAV is sent as-is.
- ``muse``: the Muse ``/opt/hatch/bin/tts`` CLI, when present. Note it
  does not support Persian (fa) — synthesis then fails and the daemon
  falls back to text.

``auto`` order: command (if configured) -> fa (local Persian models)
-> piper (if a model is found) -> unavailable. In auto mode a backend
that fails falls through to the next one; a forced backend does not. The ``muse`` CLI backend
is explicit-only (``BRIDGE_TTS_BACKEND=muse``): auto never calls it, so
no reply text leaves the machine by default. All auto backends are
local; when none is installed synthesis fails and the daemon sends
the plain text reply instead.

CLI::

    python3 -m bridge.tts --check            # which backend, if any
    python3 -m bridge.tts "سلام" out.ogg    # synthesize one file
"""
from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
VOICE_KINDS = ("voice", "audio")
MAX_TTS_CHARS = 1500  # longer replies stay text (links/code don't speak well)


@dataclass
class TtsResult:
    ok: bool
    path: Path | None = None
    backend: str = "unavailable"
    detail: str = ""


def clean_for_speech(text: str) -> str:
    """Strip markdown/emoji-ish noise so TTS reads words, not symbols."""
    t = re.sub(r"```.*?```", " ", text, flags=re.S)
    t = re.sub(r"`([^`]*)`", r"\1", t)
    t = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", t)
    t = re.sub(r"https?://\S+", " ", t)
    t = re.sub(r"[*_#>|~]", " ", t)
    t = re.sub(r"[\U0001F000-\U0001FAFF☀-➿️]", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def detect_lang(text: str) -> str:
    return "fa" if re.search(r"[؀-ۿ]", text) else "en"


def _timeout() -> float:
    """BRIDGE_TTS_TIMEOUT, defensively parsed (never raises)."""
    try:
        return min(3600.0, max(5.0, float(
            os.environ.get("BRIDGE_TTS_TIMEOUT") or 120)))
    except (TypeError, ValueError):
        return 120.0


# Voice presets: (label_fa, label_en). Real Persian voices, no
# pitch-shifted stand-ins (the old Piper presets all sounded male):
# - voca_female/voca_male: tiny-voca-persian (Apache-2.0 lineage)
# - parisa/mana: tiny-ava v2 Persian female (CC BY 4.0 — credit
#   Mehdi Allahyari / OncillaAI, see README)
# - maya: tiny-ava v2 English female (CC BY 4.0, same credit)
# Persian text is spoken as Persian; English stays English (Maya).
# Synthesis runs in fa_voice.py under the fa-tts venv; Piper
# remains the fallback when the fa models are not installed.
VOICE_PRESETS = {
    "parisa": ("پریسا (زن فارسی)", "Parisa (Persian female)"),
    "mana": ("مانا (زن فارسی)", "Mana (Persian female)"),
    "voca_female": ("زن فارسی ۲", "Persian female 2"),
    "voca_male": ("مرد فارسی", "Persian male"),
    "maya": ("مایا (زن انگلیسی)", "Maya (English female)"),
}
DEFAULT_PRESET = "parisa"


def _fa_python() -> Path | None:
    env = os.environ.get("BRIDGE_TTS_FA_PYTHON")
    cands = [Path(env).expanduser()] if env else []
    cands += [REPO / ".tts" / "fa-venv" / "bin" / "python",
              REPO.parent / ".bridge-tts" / "fa-venv" / "bin" / "python"]
    return next((c for c in cands if c.exists()), None)


def _fa_dirs() -> list[Path]:
    dirs = []
    if os.environ.get("BRIDGE_TTS_FA_DIR"):
        dirs.append(Path(os.environ["BRIDGE_TTS_FA_DIR"]).expanduser())
    dirs += [REPO / ".tts" / "fa", REPO.parent / ".bridge-tts" / "fa"]
    return dirs


def _fa_pieces_ok(base: Path, preset: str, lang: str) -> bool:
    """Every file/tool fa_voice.py needs for this preset+language."""
    ava = (base / "ava" / "tiny-ava-v2.onnx").exists() and \
        (base / "ava" / "tiny-ava-v2.json").exists()
    voca_code = (base / "voca" / "code" / "tiny_voca").is_dir()
    if lang == "en" or preset == "maya":
        return ava and shutil.which("espeak-ng") is not None
    if preset in ("voca_female", "voca_male"):
        return voca_code and \
            (base / "voca" / "tiny-voca-persian.pt").exists()
    # parisa/mana: ava model + voca phonemizer code
    return ava and voca_code


def _fa_available(preset: str | None = None, lang: str | None = None) -> bool:
    if _fa_python() is None or not (REPO / "fa_voice.py").exists():
        return False
    if preset is None and lang is None:
        # Any preset at all (for backend detection); synthesize()
        # re-checks the exact preset/language before trying.
        return any(_fa_pieces_ok(d, p, "en" if p == "maya" else "fa")
                   for d in _fa_dirs() for p in VOICE_PRESETS)
    preset = preset if preset in VOICE_PRESETS else DEFAULT_PRESET
    lang = lang or ("en" if preset == "maya" else "fa")
    return any(_fa_pieces_ok(d, preset, lang) for d in _fa_dirs())


def _voices_dirs():
    return (REPO / ".tts" / "voices", REPO.parent / ".bridge-tts" / "voices")


def _piper_model(preset: str = DEFAULT_PRESET, lang: str = "fa") -> Path | None:
    env = os.environ.get("BRIDGE_TTS_PIPER_MODEL")
    if env:
        path = Path(env).expanduser()
        return path if path.exists() else None  # status reports it clearly
    want = "en" if (lang == "en" or preset == "maya") else "fa"
    hints = ("en", "english") if want == "en" else ("fa", "persian", "farsi")
    models: list[Path] = []
    for voices in _voices_dirs():
        if voices.is_dir():
            models += sorted(voices.glob("*.onnx"))
    if not models:
        return None
    matching = [m for m in models
                if any(h in m.name.lower() for h in hints)]
    if matching:
        return matching[0]
    # A single model is presumably the intended one; with several and
    # none matching the language, refuse rather than speak wrong-lang.
    return models[0] if len(models) == 1 else None


def _piper_cmd() -> list[str] | None:
    env = os.environ.get("BRIDGE_TTS_PIPER_BIN")
    if env:
        return shlex.split(env)
    for venv_py in (REPO / ".tts" / "venv" / "bin" / "python",
                    REPO.parent / ".bridge-tts" / "venv" / "bin" / "python"):
        if venv_py.exists():
            return [str(venv_py), "-m", "piper"]
    exe = shutil.which("piper")
    return [exe] if exe else None


def _backend_chain(preset: str = DEFAULT_PRESET,
                   lang: str = "fa") -> tuple[list[str], str]:
    """(backends to try in order, why-empty detail).

    Auto mode chains every available local backend so one failure
    falls through to the next; a forced backend is tried alone.
    ``muse`` stays explicit-only and is never in the auto chain."""
    forced = os.environ.get("BRIDGE_TTS_BACKEND", "auto").lower()
    if forced == "off":
        return [], "BRIDGE_TTS_BACKEND=off"
    if forced == "muse":
        if Path("/opt/hatch/bin/tts").exists():
            return ["muse"], ""
        return [], "muse tts CLI missing"
    if forced not in ("auto", "command", "fa", "piper"):
        return [], f"unknown BRIDGE_TTS_BACKEND={forced!r}"
    chain: list[str] = []
    problems: list[str] = []
    if forced in ("auto", "command"):
        if os.environ.get("BRIDGE_TTS_CMD"):
            chain.append("command")
        elif forced == "command":
            problems.append("BRIDGE_TTS_CMD not set")
    if forced in ("auto", "fa"):
        if _fa_available(preset, lang):
            chain.append("fa")
        elif forced == "fa":
            problems.append(
                f"Persian fa models/venv incomplete for preset={preset} "
                f"lang={lang} (ava model+json, voca, espeak-ng for English)")
    if forced in ("auto", "piper"):
        env_model = os.environ.get("BRIDGE_TTS_PIPER_MODEL")
        if env_model and not Path(env_model).expanduser().exists():
            problems.append(
                f"BRIDGE_TTS_PIPER_MODEL does not exist: {env_model}")
        elif _piper_model(preset, lang) and _piper_cmd():
            chain.append("piper")
        elif forced == "piper":
            problems.append("piper model/binary missing")
    if chain:
        return chain, ""
    return [], "; ".join(problems) or \
        "no local TTS (fa models, piper, or BRIDGE_TTS_CMD)"


def backend_status() -> dict:
    chain, detail = _backend_chain()
    if not chain:
        forced = os.environ.get("BRIDGE_TTS_BACKEND", "auto").lower()
        return {"backend": "off" if forced == "off" else "unavailable",
                "detail": detail}
    backend = chain[0]
    if backend == "command":
        detail = "BRIDGE_TTS_CMD set"
    elif backend == "fa":
        detail = "tiny-voca + tiny-ava Persian voices"
    elif backend == "piper":
        model = _piper_model()
        detail = f"model {model.name}" if model else "piper"
    elif backend == "muse":
        detail = "/opt/hatch/bin/tts (no Persian support)"
    if len(chain) > 1:
        detail += f" (fallback: {', '.join(chain[1:])})"
    return {"backend": backend, "detail": detail}


def _to_opus(src: Path, dest: Path, pitch: float = 1.0,
             tempo: float = 1.0, extra: str = "",
             timeout: float | None = None) -> Path | None:
    """Convert to OGG/Opus when dest is .ogg. Returns dest, or None on
    failure -- a WAV is never copied into a .ogg name. Non-.ogg dests
    (and already-Opus sources) are copied as-is."""
    timeout = _timeout() if timeout is None else timeout
    if dest.suffix == ".ogg" and src.suffix != ".ogg":
        if not shutil.which("ffmpeg"):
            return None
        filt = []
        if pitch != 1.0 or tempo != 1.0:
            filt.append(f"rubberband=pitch={pitch}:tempo={tempo}:"
                        "formant=preserved")
        if extra:
            filt.append(extra)
        if filt:
            filt.append("aresample=48000")
        args = ["ffmpeg", "-y", "-v", "error", "-i", str(src)]
        if filt:
            args += ["-af", ",".join(filt)]
        args += ["-ar", "48000", "-ac", "1", "-c:a", "libopus",
                 "-b:a", "48k", str(dest)]
        try:
            r = subprocess.run(args, capture_output=True, timeout=timeout)
        except (OSError, subprocess.TimeoutExpired):
            if dest != src:
                dest.unlink(missing_ok=True)
            return None
        if r.returncode == 0 and dest.exists() and dest.stat().st_size > 0:
            return dest
        if dest != src:
            dest.unlink(missing_ok=True)  # partial/corrupt output
        return None
    if src != dest:
        try:
            shutil.copyfile(src, dest)
        except OSError:
            return None
    return dest if dest.exists() and dest.stat().st_size > 0 else None


def _tmp_sibling(dest: Path, suffix: str) -> Path:
    """Unique temp path next to dest (never dest itself, even when
    dest already ends in .wav/.mp3)."""
    return dest.with_name(f"{dest.stem}.tmp-{uuid.uuid4().hex[:12]}{suffix}")


def _finish_audio(raw: Path, dest: Path, backend: str,
                  extra: str = "") -> TtsResult:
    """Convert raw synth output to dest via a temp file, atomically."""
    out_tmp = _tmp_sibling(dest, dest.suffix or ".ogg")
    try:
        out = _to_opus(raw, out_tmp, extra=extra)
        if out is None:
            return TtsResult(False, backend=backend,
                             detail="opus conversion failed (ffmpeg)")
        out_tmp.replace(dest)
        return TtsResult(True, dest, backend)
    finally:
        if out_tmp != dest:
            out_tmp.unlink(missing_ok=True)


def _attempt(backend: str, spoken: str, dest: Path, lang: str,
             preset: str, timeout: float) -> TtsResult:
    """One backend attempt. May raise; synthesize() catches."""
    if backend == "command":
        # Text travels in the environment (no interpolation at all);
        # {text}/{out}/{lang} placeholders are substituted with
        # shell-quoted values and any other braces stay literal, so
        # templates containing e.g. awk '{print}' cannot crash us.
        out_tmp = _tmp_sibling(dest, dest.suffix or ".ogg")
        env = dict(os.environ, BRIDGE_TTS_TEXT=spoken,
                   BRIDGE_TTS_OUT=str(out_tmp), BRIDGE_TTS_LANG=lang)
        values = {"text": shlex.quote(spoken),
                  "out": shlex.quote(str(out_tmp)), "lang": shlex.quote(lang)}
        cmd = re.sub(r"\{(text|out|lang)\}",
                     lambda m: values[m.group(1)],
                     os.environ["BRIDGE_TTS_CMD"])
        try:
            r = subprocess.run(["bash", "-c", cmd], capture_output=True,
                               text=True, timeout=timeout, env=env)
            if r.returncode != 0 or not out_tmp.exists() \
                    or out_tmp.stat().st_size == 0:
                return TtsResult(False, backend=backend,
                                 detail=(r.stderr or "command failed")[:200])
            out_tmp.replace(dest)
            return TtsResult(True, dest, backend)
        finally:
            if out_tmp != dest:
                out_tmp.unlink(missing_ok=True)
    if backend == "fa":
        wav = _tmp_sibling(dest, ".wav")
        try:
            r = subprocess.run(
                [str(_fa_python()), str(REPO / "fa_voice.py"),
                 preset, lang, str(wav)],
                input=spoken, capture_output=True, text=True,
                timeout=timeout)
            if r.returncode != 0 or not wav.exists() \
                    or wav.stat().st_size == 0:
                return TtsResult(False, backend=backend,
                                 detail=(r.stderr or "fa tts failed")[:200])
            return _finish_audio(wav, dest, backend,
                                 extra="loudnorm=I=-16:TP=-1.5")
        finally:
            if wav != dest:
                wav.unlink(missing_ok=True)
    if backend == "piper":
        model = _piper_model(preset, lang)
        if model is None:
            env_model = os.environ.get("BRIDGE_TTS_PIPER_MODEL")
            return TtsResult(False, backend=backend, detail=(
                f"BRIDGE_TTS_PIPER_MODEL does not exist: {env_model}"
                if env_model else "no piper model for this language"))
        wav = _tmp_sibling(dest, ".wav")
        try:
            r = subprocess.run(
                _piper_cmd() + ["-m", str(model),
                                "--noise-scale", "0.55",
                                "--noise-w-scale", "0.8",
                                "--sentence-silence", "0.25",
                                "-f", str(wav)],
                input=spoken, capture_output=True, text=True,
                timeout=timeout)
            if r.returncode != 0 or not wav.exists() \
                    or wav.stat().st_size == 0:
                return TtsResult(False, backend=backend,
                                 detail=(r.stderr or "piper failed")[:200])
            return _finish_audio(wav, dest, backend)
        finally:
            if wav != dest:
                wav.unlink(missing_ok=True)
    if backend == "muse":
        mp3 = _tmp_sibling(dest, ".mp3")
        try:
            r = subprocess.run(
                ["/opt/hatch/bin/tts", "speak", "--text-stdin",
                 "--language", lang, "--output", str(mp3)],
                input=spoken, capture_output=True, text=True,
                timeout=timeout)
            if r.returncode != 0 or not mp3.exists() \
                    or mp3.stat().st_size == 0:
                return TtsResult(False, backend=backend,
                                 detail=(r.stderr or "muse tts failed")[:200])
            return _finish_audio(mp3, dest, backend)
        finally:
            if mp3 != dest:
                mp3.unlink(missing_ok=True)
    return TtsResult(False, backend=backend, detail="unknown backend")


def synthesize(text: str, dest: Path, lang: str | None = None,
               preset: str = DEFAULT_PRESET) -> TtsResult:
    """Never raises; failure returns ok=False so caller sends text."""
    backend = "unavailable"
    try:
        dest = Path(dest)
        spoken = clean_for_speech(text)
        if not spoken:
            return TtsResult(False, detail="nothing speakable")
        if len(spoken) > MAX_TTS_CHARS:
            return TtsResult(False,
                             detail=f"text too long ({len(spoken)} chars)")
        lang = lang or detect_lang(spoken)
        preset = preset if preset in VOICE_PRESETS else DEFAULT_PRESET
        dest.parent.mkdir(parents=True, exist_ok=True)
        timeout = _timeout()
        chain, detail = _backend_chain(preset, lang)
        if not chain:
            forced = os.environ.get("BRIDGE_TTS_BACKEND", "auto").lower()
            return TtsResult(False,
                             backend="off" if forced == "off" else backend,
                             detail=detail)
        errors: list[str] = []
        for backend in chain:
            try:
                result = _attempt(backend, spoken, dest, lang, preset,
                                  timeout)
            except Exception as e:  # timeout, missing binary, ...
                result = TtsResult(False, backend=backend,
                                   detail=str(e)[:200])
            if result.ok:
                return result
            errors.append(f"{backend}: {result.detail}")
        return TtsResult(False, backend=chain[-1],
                         detail="; ".join(errors)[:300])
    except Exception as e:
        return TtsResult(False, backend=backend, detail=str(e)[:200])


def wants_voice_reply(req: dict, data: dict, cfg_enabled: bool) -> bool:
    """Voice in -> voice out, unless the reply says otherwise."""
    if "voice" in data:
        return data["voice"] is True
    if not cfg_enabled:
        return False
    kinds = set(req.get("input_kinds") or [])
    media_kind = (req.get("media") or {}).get("kind")
    return bool(kinds & set(VOICE_KINDS)) or media_kind in VOICE_KINDS


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv == ["--check"]:
        print(backend_status())
        return 0
    if len(argv) == 2:
        res = synthesize(argv[0], Path(argv[1]))
        print(res)
        return 0 if res.ok else 1
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
