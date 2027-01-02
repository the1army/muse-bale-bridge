"""Bridge daemon: long-poll Bale, queue requests, deliver replies.

Reliability rules:
- Offset is persisted only AFTER an update is durably handled (request
  file on disk / command answered); a crash redelivers, never loses.
  Batched messages are persisted to queue/batches/ on every append,
  before the offset moves, and recovered (flushed) on startup, so a
  crash inside the quiet window cannot lose them either; the same
  durability is what makes the sleep cloud ack safe.
- Updates are deduped by update_id (persisted), so redelivery after a
  crash never double-answers.
- A poison update is acked after 3 handling failures instead of wedging
  the queue forever.
- Reply delivery tracks attempts in-file with backoff; poison replies are
  parked in queue/failed, cancelled replies are suppressed, and nothing
  is ever sent to a chat outside the allowlist.
- While a request is pending, a typing indicator is refreshed and a
  live status bubble ("thinking" placeholder, with an inline cancel
  button) shows progress: the worker edits it in place via
  queue/status/<id>.json during long work, the daemon auto-refreshes
  it with elapsed time, and it is deleted on delivery.
- Single instance via flock; graceful SIGTERM/SIGINT shutdown.
"""
from __future__ import annotations

import fcntl
import inspect
import json
import math
import os
import re
import signal
import subprocess
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from .config import Config, load_config
from .bale import BaleClient, escape_bale_markdown, scrub
from .interactions import (context_note,
                           extract_forward_context, extract_reply_context,
                           normalize_inline_keyboard, user_brief)
from .queue import FileQueue, atomic_write, load_json, now_iso
from .relay import RelaySyncThread, make_client
from .sleep_sync import DrainedIds, SleepSyncThread
from .textutil import rtl_wrap, split_text, truncate_caption
from .transcribe import enrich_request
from .tts import VOICE_PRESETS, synthesize, wants_voice_reply
from .voice_prefs import VoicePrefs

MEDIA_KINDS = ("photo", "voice", "audio", "video", "animation",
               "document", "sticker")  # Bale: no video_note field
EXT_BY_KIND = {"photo": ".jpg", "voice": ".ogg", "audio": ".mp3",
               "video": ".mp4", "animation": ".mp4",
               "sticker": ".webp", "document": ""}
# Bale getUpdates accepts ONLY offset/limit/timeout (no allowed_updates);
# update types are message/edited_message/callback_query/pre_checkout_query.
ALLOWED_UPDATES = ["message", "edited_message", "callback_query",
                   "pre_checkout_query"]  # informational only, never sent
MAX_DELIVERY_ATTEMPTS = 8
MAX_PARK_NOTICE_ATTEMPTS = 20
MAX_TRANSIENT_ATTACHMENT_ATTEMPTS = 10
PARK_SWEEP_BATCH = 50
# Finished-request tombstones outlive restarts for a week (the
# requirement is at least 24h): a status file/edit that arrives
# late, even after a restart, can never resurrect a bubble.
STATUS_TOMBSTONE_TTL = 7 * 86400
STATUS_SWEEP_INTERVAL = 45  # periodic orphan sweep, seconds
VOICE_TEXT_CAP = 600  # spoken replies stay short; longer gets an intro


def voice_intro(text: str) -> str:
    """Short spoken intro for a long reply (full text follows)."""
    clean = " ".join((text or "").split())
    cut = clean[:300]
    for sep in ("。", ". ", "؟ ", "! ", "؛ ", "، "):
        idx = cut.rfind(sep)
        if idx > 80:
            cut = cut[:idx + 1]
            break
    return cut.rstrip() + " ادامه‌ش رو متنی می‌فرستم."
# Persistent 2x2 reply keyboard from the previous Bale bridge. Bale's
# ReplyKeyboardMarkup documents only the "keyboard" field. Pressing a
# button sends its label as an ordinary text message, so handle_message
# maps those exact labels back to local commands and never queues them.
REPLY_BUTTONS = {"keyboard": [[{"text": "🏓 پینگ"}, {"text": "📊 وضعیت"}],
                              [{"text": "🪙 مصرف توکن ها"},
                               {"text": "🛑 لغو"}]]}
BUTTON_CMDS = {"🏓 پینگ": "/ping", "📊 وضعیت": "/status",
               "🪙 مصرف توکن ها": "/tokens", "🪙 توکن‌ها": "/tokens",
               "🛑 لغو": "/cancel"}
# Inline (glass) cancel under the live status bubble, like the
# Telegram bridge: one tap cancels the pending work in this chat.
# Inline only — the status bubble never carries the reply keyboard,
# so deleting it cannot drop the persistent 2x2 in Bale clients.
STATUS_CANCEL = {"inline_keyboard": [[{"text": "🛑 لغو",
                                       "callback_data": "__cancel__"}]]}
STATUS_TEXT_CAP = 500

_MONTHS_FA = {"Jan": "ژانویه", "Feb": "فوریه", "Mar": "مارس",
              "Apr": "آوریل", "May": "مه", "Jun": "ژوئن", "Jul": "ژوئیه",
              "Aug": "اوت", "Sep": "سپتامبر", "Oct": "اکتبر",
              "Nov": "نوامبر", "Dec": "دسامبر"}
_FA_DIGITS = str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩٫٬٪",
                           "01234567890123456789.,%")


def _usage_num(s) -> float:
    return float(str(s).translate(_FA_DIGITS).replace(",", ""))


def _remaining_billions(value: float, unit) -> float:
    unit = (unit or "").strip().lower()
    if unit == "亿":
        return value / 10.0
    if unit in ("十亿", "b", "billion", "billions", "میلیارد"):
        return value
    if unit in ("百万", "m", "million", "millions", "میلیون"):
        return value / 1000.0
    if unit in ("千", "k", "thousand", "thousands", "هزار"):
        return value / 1000000.0
    return value / 1000000000.0


def parse_usage_text(text):
    """Parse subscription-status output in English, Chinese or Persian.

    Ported from the previous Bale bridge. It is line-aware so an
    additional/extra-usage line is not mistaken for the weekly line,
    and a remaining-token figure on a following line is still read.
    Returns None when no weekly percentage can be found."""
    raw = text or ""
    norm = raw.translate(_FA_DIGITS)
    snap = {"ts": int(time.time())}
    lines = norm.splitlines()
    extra_re = r"additional|extra|额外|اضافه|اعتبار"
    for line in lines:
        if re.search(extra_re, line, re.I):
            continue
        if (re.search(r"daily|روزانه|每日|每天", line, re.I)
                and not re.search(r"weekly|هفتگی|每周", line, re.I)):
            continue
        m = re.search(
            r"(?:weekly(?: usage)?|مصرف هفتگی|每周[^:：\n]*?|usage)"
            r"\s*[:：]?\s*(\d+(?:\.\d+)?)\s*%", line, re.I)
        if m:
            snap["weekly_used_pct"] = float(m.group(1))
            break
    m = re.search(r"resets\s+(\w{3})\s+(\d+)\s+at\s+"
                  r"([0-9:]+\s*[AP]M)\s*(\S+)?", norm, re.I)
    if m:
        snap["reset_text"] = (
            f"{m.group(2)} {_MONTHS_FA.get(m.group(1).title(), m.group(1))} "
            f"ساعت {m.group(3)}" + (f" {m.group(4)}" if m.group(4) else ""))
    else:
        m = re.search(r"(?:بازنشانی|ریست)[^:\n]*[:：]\s*([^\n]+)", raw)
        if m:
            snap["reset_text"] = m.group(1).strip()
    seg = ""
    for i, line in enumerate(lines):
        if re.search(extra_re, line, re.I):
            seg = line
            for nxt in lines[i + 1:i + 6]:
                if (re.search(r"remaining|left|tokens?|剩余|词元|مانده|باقی|توکن",
                              nxt, re.I)
                        and not re.search(r"weekly|每周|هفتگی", nxt, re.I)):
                    seg += "\n" + nxt
            break
    if not seg:
        m = re.search(
            r"[^\n]*(?:已使用|tokens?\s+(?:left|remaining)|"
            r"توکن[^\n]*(?:مانده|باقی))[^\n]*", norm, re.I)
        seg = m.group(0) if m else ""
    if seg:
        pm = re.search(
            r"(\d+(?:\.\d+)?)\s*%\s*(?:used|已使用|استفاده|مصرف)?|"
            r"(?:used|已使用|استفاده(?: شده)?|مصرف(?: شده)?)\s*[:：]?\s*"
            r"(\d+(?:\.\d+)?)\s*%", seg, re.I)
        if pm:
            snap["extra_used_pct"] = float(pm.group(1) or pm.group(2))
        rm = re.search(
            r"(?:剩余|remaining|left|مانده|باقی(?: مانده)?)\s*[:：]?\s*"
            r"([\d,]+(?:\.\d+)?)\s*"
            r"(十亿|亿|百万|千|billion|billions|million|millions|"
            r"thousand|thousands|میلیارد|میلیون|هزار|B|M|K)?", seg, re.I)
        if not rm:
            rm = re.search(
                r"([\d,]+(?:\.\d+)?)\s*"
                r"(十亿|亿|百万|千|billion|billions|million|millions|"
                r"thousand|thousands|میلیارد|میلیون|هزار|B|M|K)?\s*(?:个)?\s*"
                r"(?:tokens?|词元|توکن)?\s*"
                r"(?:left|remaining|مانده|باقی(?: مانده)?)", seg, re.I)
        if rm:
            snap["extra_remaining_billions"] = round(
                _remaining_billions(_usage_num(rm.group(1)), rm.group(2)), 6)
    return snap if "weekly_used_pct" in snap else None


def fetch_usage():
    """Live Muse usage via subscription-status (script only, no model)."""
    try:
        out = subprocess.run(["subscription-status", "status"],
                             capture_output=True, text=True, timeout=15)
        return parse_usage_text(out.stdout or "")
    except Exception:
        return None


def _age_fa(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 90:
        return "همین الان"
    if seconds < 3600:
        return f"{max(1, seconds // 60)} دقیقه پیش"
    if seconds < 86400:
        return f"{max(1, seconds // 3600)} ساعت پیش"
    return f"{max(1, seconds // 86400)} روز پیش"


def usage_reply(snap, *, last: bool = False, now: float | None = None) -> str:
    lines = ["🪙 مصرف میوز"]
    if snap and snap.get("weekly_used_pct") is not None:
        used = snap["weekly_used_pct"]
        used = int(used) if used == int(used) else used
        lines.append(f"مصرف هفتگی رایگان: {used}٪ (مانده: {100 - used}٪)")
    if snap and snap.get("reset_text"):
        lines.append(f"بازنشانی سقف هفتگی: {snap['reset_text']}")
    if snap and snap.get("extra_used_pct") is not None:
        eu = snap["extra_used_pct"]
        eu = int(eu) if eu == int(eu) else eu
        rem = snap.get("extra_remaining_billions")
        rem_text = f"، {rem:g} میلیارد توکن مانده" if rem is not None else ""
        lines.append(f"مصرف اضافه: {eu}٪ استفاده شده{rem_text}")
    if last:
        ts = snap.get("ts") if snap else None
        when = _age_fa((now or time.time()) - ts) if isinstance(
            ts, (int, float)) and not isinstance(ts, bool) else "نامشخص"
        lines.append(f"آخرین ثبت: {when} (وقتی بیدار بودم)؛ "
                     "عدد زنده نیست. مدل بیدار نشد.")
    else:
        lines.append("زنده خوانده شد؛ مدل بیدار نشد.")
    return "\n".join(lines)


class Daemon:
    def __init__(self, cfg: Config, client: BaleClient | None = None):
        self.cfg = cfg
        self.queue = FileQueue(cfg.queue_path)
        self.voice_prefs = VoicePrefs(cfg.queue_path.parent / "voice_prefs.json")
        self.base = cfg.base_dir
        self.log_path = self.base / "daemon.log"
        self.heartbeat_path = self.base / "heartbeat"
        self._log_lock = threading.Lock()
        self._stop = threading.Event()
        # Relay mode: RelayClient (Worker only, no bot token, no
        # direct tapi.bale.ai). Direct mode: BaleClient long-poll.
        self.client = client or make_client(cfg, log=self.log)
        # Thinking placeholders persist across restarts (thinking.json,
        # atomic 0600) so an orphan bubble is swept, never left hanging.
        self._thinking_path = self.base / "thinking.json"
        self._thinking_lock = threading.RLock()  # helpers re-enter
        # Bubbles whose delete has not been confirmed yet. Persisted
        # BEFORE the first delete attempt (status_cleanup.json,
        # atomic 0600) so a network cut or restart can never lose
        # the message_id and leave the bubble hanging forever; the
        # status loop retries with backoff until Bale confirms the
        # delete (or says the message is already gone).
        self._status_cleanup_path = self.base / "status_cleanup.json"
        _cleanup = load_json(self._status_cleanup_path, [])
        self._status_cleanup: list[dict] = [
            e for e in _cleanup
            if isinstance(e, dict)
            and isinstance(e.get("chat_id"), int)
            and not isinstance(e.get("chat_id"), bool)
            and isinstance(e.get("message_id"), int)
            and not isinstance(e.get("message_id"), bool)
        ] if isinstance(_cleanup, list) else []
        # Requests whose bubble lifecycle has ended (delivered,
        # cancelled, parked, failed). A late status edit/refresh
        # racing the delete must never resurrect a fresh bubble for
        # a finished request. Tombstones persist on disk
        # (status_finished.json, atomic 0600) for STATUS_TOMBSTONE_TTL
        # so the guard also holds across restarts.
        self._status_finished_path = self.base / "status_finished.json"
        _finished = load_json(self._status_finished_path, {})
        _now = time.time()
        self._status_finished: dict[str, float] = {
            str(r): float(ts) for r, ts in _finished.items()
            if isinstance(ts, (int, float))
            and not isinstance(ts, bool)
            and _now - float(ts) <= STATUS_TOMBSTONE_TTL
        } if isinstance(_finished, dict) else {}
        # Requests in explicit DELIVERING state: bubble creation /
        # replacement / edit is closed while the reply is being
        # sent; a failed delivery returns to ACTIVE, full success
        # moves to CLOSING via clear_thinking's tombstone.
        self._status_delivering: set[str] = set()
        # One in-flight bubble creation per request: Worker receipt
        # adoption and daemon stage creation must not race into two.
        self._status_creating: set[str] = set()
        # One shared visible bubble per chat: a per-chat re-entrant
        # lock serializes creation/adoption/edit/clear so concurrent
        # requests join the same bubble instead of racing into two.
        self._status_chat_locks: dict[int, threading.RLock] = {}
        self._status_chat_locks_guard = threading.Lock()
        self._status_shared_path = self.base / "status_shared.json"
        _shared = load_json(self._status_shared_path, {})
        self._status_shared: dict[str, dict] = _shared \
            if isinstance(_shared, dict) else {}
        self._last_status_sweep = 0.0
        # Terminal parked records already seen, keyed by path +
        # (mtime_ns, size): sweep scans past them without re-reading,
        # so >50 old notified files can never starve newer notices.
        self._park_terminal_cache: dict[str, tuple[int, int]] = {}
        loaded = load_json(self._thinking_path, {})
        self._thinking: dict[str, dict] = loaded if isinstance(loaded, dict) else {}
        # Legacy bubbles (older daemon) may lack base_text/text/
        # updated_at/custom; normalize so auto-refresh never treats
        # them as frozen/unknown.
        for _info in self._thinking.values():
            if isinstance(_info, dict):
                self._normalize_thinking(_info)
                if _info.get("state") == "delivering":
                    _info["state"] = "active"  # crash mid-delivery
        # Last token-usage snapshot actually seen, persisted so the
        # sleep worker can show it (with its age) while asleep.
        self._usage_path = self.base / "usage_last.json"
        _usage = load_json(self._usage_path, None)
        self._last_usage: dict | None = _usage if isinstance(
            _usage, dict) and _usage.get("weekly_used_pct") is not None else None
        self._usage_lock = threading.Lock()
        # Conversation history, local only (history.jsonl next to queue/).
        self._history_path = cfg.queue_path.parent / "history.jsonl"
        self._history_lock = threading.Lock()
        # Consecutive-message batching buffers, keyed by (chat, user).
        self._batch_lock = threading.Lock()
        self._batches: dict[tuple, dict] = {}
        # Bounded pool: media downloads/transcription never spawn
        # unbounded threads, however many voice/photo updates arrive.
        self._media_pool = ThreadPoolExecutor(max_workers=2,
                                              thread_name_prefix="media")
        self._inflight_update_id: int | None = None
        # Status bubble the sleep worker already sent for the update
        # being handled (adopted instead of sending a second bubble).
        self._inflight_status_message_id: int | None = None
        self._inflight_status_consumed = False
        # /tokens single-flight state: concurrent presses coalesce into
        # one subscription-status run and one reply per waiting chat.
        self._tokens_lock = threading.Lock()
        self._tokens_waiters: dict[tuple, None] = {}
        self._tokens_running = False
        self._tokens_thread: threading.Thread | None = None
        self.started_at = time.time()
        self._last_poll_ok: float | None = None
        # Sleep wake-up path (off unless sleep_wake_enabled): cloud
        # queue drained ids + heartbeat/drain thread, started in run().
        self._sleep_drained = DrainedIds(cfg.queue_path) \
            if cfg.sleep_wake_enabled else None
        self._sleep_thread: SleepSyncThread | None = None
        self._relay_thread: RelaySyncThread | None = None
        self._relay_failures: dict[int, int] = {}

    # -- logging / heartbeat ---------------------------------------------
    def log(self, msg: str) -> None:
        line = f"{now_iso()} {scrub(msg, self.cfg.bot_token)}"
        print(line, flush=True)
        try:
            with self._log_lock:
                fd = os.open(self.log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                with os.fdopen(fd, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
                if self.log_path.stat().st_size > 2 * 1024 * 1024:
                    tail = self.log_path.read_bytes()[-512 * 1024:]
                    fd = os.open(self.log_path, os.O_WRONLY | os.O_TRUNC, 0o600)
                    with os.fdopen(fd, "wb") as f:
                        f.write(tail[tail.find(b"\n") + 1:])
        except Exception:
            pass

    def heartbeat(self) -> None:
        try:
            self.heartbeat_path.write_text(str(int(time.time())), encoding="utf-8")
        except OSError:
            pass

    # -- sending -----------------------------------------------------------
    def send_text(self, chat_id: int, text: str, thread=None, reply_to=None,
                  reply_markup=None, rich: bool = False,
                  start_chunk: int = 0, on_chunk=None,
                  idempotency_key=None) -> int | None:
        """Send (split if long); reply_markup rides the LAST chunk,
        quote-reply the first. Returns the last message_id, None on
        failure (truthy/falsy like the old bool)."""
        if self.cfg.rich_rtl:
            text = rtl_wrap(text)
        chunks = split_text(text)
        last_id = None
        for i, chunk in enumerate(chunks):
            if i < start_chunk:
                continue  # already delivered on a previous attempt
            kwargs = {}
            if reply_markup is not None and i == len(chunks) - 1:
                kwargs["reply_markup"] = reply_markup
            if idempotency_key:
                kwargs["idempotency_key"] = f"{idempotency_key}-chunk-{i}"
            try:
                r = self.client.send_message(
                    chat_id, chunk, thread=thread, rich=rich,
                    reply_to=reply_to if i == 0 else None, **kwargs)
            except TypeError:
                kwargs.pop("idempotency_key", None)
                r = self.client.send_message(
                    chat_id, chunk, thread=thread, rich=rich,
                    reply_to=reply_to if i == 0 else None, **kwargs)
            if not r.get("ok"):
                self.log(f"sendMessage failed chat={chat_id}: {r.get('description')}")
                return None
            last_id = (r.get("result") or {}).get("message_id") or last_id
            if on_chunk is not None:
                on_chunk(i + 1)
        return last_id or True  # sent, even if a client omitted the id

    def validate_attachment(self, file_path) -> tuple[Path | None, str | None]:
        """Attachments may only come from attachment_root; config/log/queue
        files are hard-denied even inside it; symlinks cannot escape.
        Every candidate is fully checked (containment, protected name,
        size) before selection, so a protected/oversize first candidate
        never shadows a valid second one."""
        if not file_path or not isinstance(file_path, str):
            return None, "missing file_path"
        if re.match(r"^[A-Za-z][A-Za-z0-9+.-]*://", file_path) \
                or re.match(r"^[A-Za-z]:[\\\\/]", file_path) \
                or "\\" in file_path:
            return None, "unsupported path form"
        root = self.cfg.attachment_path.resolve()
        try:
            raw = Path(file_path).expanduser()
            candidates = [raw] if raw.is_absolute() else \
                [self.cfg.base_dir / raw, root / raw]
        except Exception as e:
            return None, str(e)
        errors = []
        for idx, cand in enumerate(candidates):
            try:
                p = cand.resolve()
            except Exception as e:
                errors.append(str(e)); continue
            if root not in p.parents and p != root:
                errors.append("outside attachment_root"); continue
            name = p.name.lower()
            if (name in ("config.json", "daemon.log", "state.json",
                         "cancelled.json", "history.jsonl", "thinking.json",
                         "status_cleanup.json", "status_finished.json",
                         "usage_last.json", "secrets.local.json",
                         "voice_prefs.json", "sleep-drained.json")
                    or name.startswith((".env", "config.json.bak"))
                    or name.startswith(".")
                    or p.suffix.lower() in (".claim", ".pem", ".key",
                                            ".p12", ".pfx")
                    or "secret" in name or "credential" in name
                    or name.startswith(("id_rsa", "id_ed25519"))):
                errors.append("protected file"); continue
            try:
                if not p.is_file():
                    errors.append("transient: not a file (yet)"); continue
                size = p.stat().st_size
            except OSError:
                errors.append("transient: file vanished while checking")
                continue
            if size > self.cfg.max_upload_mb * 1024 * 1024:
                errors.append("file too large"); continue
            try:
                rel = p.relative_to(root)
            except ValueError:
                rel = Path(p.name)
            self.log(f"attachment resolved candidate={idx} rel={rel}")
            return p, None
        # Prefer a deterministic error over transient only when no
        # candidate could still appear; a missing file may be late.
        for e in errors:
            if e.startswith("transient:"):
                return None, e
        return None, errors[0] if errors else "not a file"

    # -- thinking / typing ---------------------------------------------------
    def _save_thinking(self) -> bool:
        try:
            atomic_write(self._thinking_path, self._thinking)
            return True
        except OSError as e:
            self.log(f"thinking persist failed: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            return False

    def _normalize_thinking(self, info: dict) -> dict:
        created = info.get("created_at")
        if not isinstance(created, (int, float)) or isinstance(created, bool):
            created = time.time()
            info["created_at"] = created
        if not isinstance(info.get("updated_at"), (int, float)) \
                or isinstance(info.get("updated_at"), bool):
            info["updated_at"] = created
        base = info.get("base_text") or info.get("text") \
            or self.cfg.thinking_text or "⏳ پیامت رسید، دارم جواب می‌دم…"
        info["base_text"] = base
        if not info.get("text"):
            info["text"] = base
        info.setdefault("custom", False)
        return info

    # -- status bubble cleanup (persistent, idempotent) -------------------
    def _save_status_finished(self) -> bool:
        try:
            atomic_write(self._status_finished_path,
                         self._status_finished)
            return True
        except OSError as e:
            self.log(f"status tombstone persist failed: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            return False

    def _mark_status_finished(self, rid: str) -> None:
        now = time.time()
        with self._thinking_lock:
            self._status_delivering.discard(rid)
            self._status_finished[rid] = now
            stale = [r for r, ts in self._status_finished.items()
                     if now - ts > STATUS_TOMBSTONE_TTL]
            for r in stale:
                self._status_finished.pop(r, None)
            if len(self._status_finished) > 10000:
                for r in sorted(self._status_finished,
                                key=self._status_finished.get)[:-10000]:
                    self._status_finished.pop(r, None)
            self._save_status_finished()

    def _status_is_finished(self, rid: str) -> bool:
        with self._thinking_lock:
            ts = self._status_finished.get(rid)
            if ts is None:
                return False
            if time.time() - ts > STATUS_TOMBSTONE_TTL:
                self._status_finished.pop(rid, None)
                self._save_status_finished()
                return False
            return True

    # -- explicit DELIVERING state -------------------------------------
    def _begin_status_delivery(self, rid: str) -> None:
        with self._thinking_lock:
            self._status_delivering.add(rid)
            info = self._thinking.get(rid)
            if isinstance(info, dict):
                info["state"] = "delivering"
                self._save_thinking()

    def _end_status_delivery(self, rid: str) -> None:
        """Delivery failed and will retry: back to ACTIVE."""
        with self._thinking_lock:
            self._status_delivering.discard(rid)
            info = self._thinking.get(rid)
            if isinstance(info, dict) and rid not in self._status_finished:
                info["state"] = "active"
                self._save_thinking()

    def _status_is_delivering(self, rid: str) -> bool:
        with self._thinking_lock:
            return rid in self._status_delivering

    def _status_is_live(self, rid: str, message_id=None) -> bool:
        """True only while this request still owns a live bubble:
        not finished/cancelled and still the tracked bubble."""
        if self._status_is_finished(rid) or self.queue.is_cancelled(rid) \
                or self._status_is_delivering(rid):
            return False
        with self._thinking_lock:
            info = self._thinking.get(rid) or {}
        if not info.get("message_id"):
            return False
        return message_id is None or info.get("message_id") == message_id

    def _status_chat_lock(self, chat_id) -> threading.RLock:
        key = chat_id if isinstance(chat_id, int) else -1
        with self._status_chat_locks_guard:
            return self._status_chat_locks.setdefault(
                key, threading.RLock())

    def _shared_status_info(self, chat_id, exclude_rid=None):
        """Live bubble already visible in this chat, if any."""
        with self._thinking_lock:
            for other_rid, info in self._thinking.items():
                if other_rid == exclude_rid or not isinstance(info, dict):
                    continue
                if info.get("chat_id") == chat_id \
                        and info.get("message_id") \
                        and other_rid not in self._status_finished:
                    return other_rid, dict(info)
        return None, None

    def _sync_shared_status(self, chat_id, old_mid, new_mid, **fields):
        """Retarget/sync every rid sharing one chat bubble."""
        with self._thinking_lock:
            changed = False
            for info in self._thinking.values():
                if isinstance(info, dict) \
                        and info.get("chat_id") == chat_id \
                        and info.get("message_id") in (old_mid, new_mid):
                    info["message_id"] = new_mid
                    info.update(fields)
                    changed = True
            if changed:
                self._save_thinking()
            return changed

    def _save_status_shared(self):
        try:
            atomic_write(self._status_shared_path, self._status_shared)
        except OSError:
            pass

    def _shared_generation(self, chat_id) -> int:
        st = self._status_shared.get(str(chat_id)) or {}
        gen = int(st.get("generation") or 0)
        return gen + 1 if st.get("state") in ("closing", "closed") else max(gen, 1)

    def _record_shared(self, chat_id, state, message_id=None, seq=None):
        key = str(chat_id)
        st = dict(self._status_shared.get(key) or {})
        if state == "active" and st.get("state") in ("closing", "closed"):
            st["generation"] = int(st.get("generation") or 0) + 1
        st.setdefault("generation", 1)
        st["state"] = state
        if message_id is not None:
            st["message_id"] = message_id
        if seq is not None:
            st["seq"] = seq
        st["updated_at"] = time.time()
        self._status_shared[key] = st
        self._save_status_shared()
        return int(st["generation"])

    def shared_bubbles_payload(self):
        groups = {}
        with self._thinking_lock:
            for rid, info in self._thinking.items():
                if not isinstance(info, dict) or not info.get("message_id"):
                    continue
                key = (info.get("chat_id"), info.get("message_id"))
                g = groups.setdefault(key, {
                    "chat_id": info.get("chat_id"),
                    "message_id": info.get("message_id"),
                    "generation": int(info.get("generation") or 1),
                    "seq": int(info.get("seq") or 0), "active": []})
                g["active"].append(rid)
                g["seq"] = max(g["seq"], int(info.get("seq") or 0))
        return list(groups.values())

    def _coalesce_shared_bubbles(self) -> int:
        """Restart reconciler: one bubble per chat; extras cleaned."""
        by_chat = {}
        with self._thinking_lock:
            for rid, info in self._thinking.items():
                if isinstance(info, dict) and info.get("message_id"):
                    by_chat.setdefault(info.get("chat_id"), []).append((rid, info))
        extras = 0
        for chat_id, rows in by_chat.items():
            mids = {info["message_id"] for _, info in rows}
            if len(mids) <= 1:
                continue
            keep = max(rows, key=lambda x: x[1].get("updated_at") or 0)[1]
            for rid, info in rows:
                if info["message_id"] != keep["message_id"]:
                    self.enqueue_status_cleanup(chat_id, info["message_id"], rid)
                    extras += 1
            self._sync_shared_status(chat_id, keep["message_id"],
                                     keep["message_id"])
            with self._thinking_lock:
                for _, info in rows:
                    info["message_id"] = keep["message_id"]
                self._save_thinking()
        return extras

    def _save_status_cleanup(self) -> bool:
        try:
            atomic_write(self._status_cleanup_path, self._status_cleanup)
            return True
        except OSError as e:
            self.log(f"status cleanup persist failed: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            return False

    def _delete_status_once(self, chat_id, message_id) -> bool:
        """One delete attempt (the client itself retries transient
        network/429/5xx). True when Bale confirms the delete OR the
        message is already gone — both end the bubble lifecycle."""
        kwargs = {}
        if getattr(self.cfg, "relay_enabled", False):
            # Stable per bubble: every cleanup retry of the same
            # bubble reuses one key (the Worker releases the key on
            # a failed delete, since delete itself is idempotent).
            kwargs["idempotency_key"] = \
                f"status-delete-{chat_id}-{message_id}"
        try:
            r = self.client.call(
                "deleteMessage",
                {"chat_id": chat_id, "message_id": message_id},
                timeout=10, retries=4, **kwargs)
        except Exception as e:
            self.log("status delete failed "
                     f"chat={chat_id} msg={message_id}: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            return False
        if r.get("ok"):
            return True
        desc = str(r.get("description", "")).lower()
        if "message not found" in desc or "message to delete not found" in desc \
                or "chat not found" in desc:
            return True  # already gone: idempotent success
        self.log("status delete failed "
                 f"chat={chat_id} msg={message_id}: "
                 f"{scrub(str(r.get('description', r)), self.cfg.bot_token)[:160]}")
        return False

    def enqueue_status_cleanup(self, chat_id, message_id,
                               rid: str | None = None) -> bool:
        """Persist (chat_id, message_id) for deletion, then try now.
        Returns True when the bubble is confirmed gone. On failure
        the entry stays on disk and the status loop retries with
        backoff — across restarts too — so no bubble is orphaned."""
        if not isinstance(chat_id, int) or isinstance(chat_id, bool) \
                or not isinstance(message_id, int) \
                or isinstance(message_id, bool):
            return False
        with self._thinking_lock:
            if not any(e["chat_id"] == chat_id
                       and e["message_id"] == message_id
                       for e in self._status_cleanup):
                self._status_cleanup.append({
                    "chat_id": chat_id, "message_id": message_id,
                    "rid": rid, "attempts": 0, "next_try": 0,
                    "queued_at": time.time()})
                if not self._save_status_cleanup():
                    # Entry stays in memory and the status loop keeps
                    # retrying the save+delete; never silent.
                    self.log("status cleanup kept in memory only "
                             f"chat={chat_id} msg={message_id}")
        return self.process_status_cleanup(
            only=(chat_id, message_id)) > 0

    def process_status_cleanup(self, now: float | None = None,
                               only: tuple | None = None,
                               force: bool = False) -> int:
        """Retry due bubble deletions; returns how many were
        confirmed gone. Backoff caps at 5 minutes; entries never
        expire silently while the bubble may still exist."""
        now = time.time() if now is None else now
        with self._thinking_lock:
            due = [dict(e) for e in self._status_cleanup
                   if (only is None
                       or (e["chat_id"], e["message_id"]) == only)
                   and (force or only is not None
                        or now >= float(e.get("next_try") or 0))]
        done = 0
        for entry in due:
            _rid, _active = self._shared_status_info(
                entry["chat_id"], entry.get("rid"))
            if _active is not None \
                    and _active.get("message_id") == entry["message_id"]:
                continue  # ABA fence: bubble reused by live request
            if self._delete_status_once(entry["chat_id"],
                                        entry["message_id"]):
                with self._thinking_lock:
                    self._status_cleanup = [
                        e for e in self._status_cleanup
                        if (e["chat_id"], e["message_id"])
                        != (entry["chat_id"], entry["message_id"])]
                    self._save_status_cleanup()
                done += 1
            else:
                attempts = int(entry.get("attempts") or 0) + 1
                with self._thinking_lock:
                    for e in self._status_cleanup:
                        if (e["chat_id"], e["message_id"]) == \
                                (entry["chat_id"], entry["message_id"]):
                            e["attempts"] = attempts
                            if attempts >= 20:
                                e["next_try"] = now + 86400
                                if not e.get("alerted"):
                                    e["alerted"] = True
                                    self.log(
                                        "status delete capped after 20 "
                                        f"attempts chat={entry['chat_id']} "
                                        f"msg={entry['message_id']}; "
                                        "daily retry, bubble may remain")
                            else:
                                e["next_try"] = now + min(
                                    5 * (2 ** min(attempts, 6)), 300)
                    self._save_status_cleanup()
        return done

    def _send_status_message(self, rid: str, chat_id, text: str,
                             thread=None, replace_of=None) -> dict:
        """Send one status bubble with a stable relay key per request
        (or per replaced bubble), so a lost relay response returns
        the first bubble id instead of creating a second bubble."""
        _gen = self._shared_generation(chat_id)
        key = (f"status-bubble-chat-{chat_id}-g{_gen}"
               if replace_of is None else
               f"status-bubble-chat-{chat_id}-g{_gen}-replace-{replace_of}")
        kwargs = {"thread": thread, "reply_markup": STATUS_CANCEL}
        try:
            params = inspect.signature(
                self.client.send_message).parameters
        except (TypeError, ValueError):
            params = {}
        if "idempotency_key" in params or any(
                v.kind == inspect.Parameter.VAR_KEYWORD
                for v in params.values()):
            kwargs["idempotency_key"] = key
        return self.client.send_message(chat_id, text, **kwargs)

    def _edit_or_replace_status(self, rid: str, info: dict,
                                text: str) -> int | None:
        """Edit bubble; on failure retry without markup, then
        delete+resend. Returns live message_id or None. Failures are
        logged (never silent) so a frozen bubble is diagnosable."""
        chat_id, mid = info.get("chat_id"), info.get("message_id")
        r = self._edit_status_message(chat_id, mid, text)
        if r.get("ok") or "not modified" in str(
                r.get("description", "")).lower():
            return mid
        self.log(f"status edit failed {rid}: "
                 f"{scrub(str(r.get('description', r)), self.cfg.bot_token)[:160]}")
        # Markup may be what Bale rejects (e.g. bubble sent by the
        # sleep worker / an older daemon): retry plain.
        edit = getattr(self.client, "edit_message_text", None)
        r2 = edit(chat_id, mid, text) if edit is not None else self.client.call(
            "editMessageText",
            {"chat_id": chat_id, "message_id": mid, "text": text},
            timeout=20, retries=0)
        if r2.get("ok") or "not modified" in str(
                r2.get("description", "")).lower():
            return mid
        self.log(f"status plain edit failed {rid}: "
                 f"{scrub(str(r2.get('description', r2)), self.cfg.bot_token)[:160]}")
        # The edit raced delivery/cancel: the bubble was deleted on
        # purpose ("message not found"). Resending here is exactly
        # how an orphan "still working" bubble used to hang in the
        # chat after the answer. Only a still-live request gets a
        # replacement bubble.
        if not self._status_is_live(rid, mid):
            return None
        if not self.enqueue_status_cleanup(chat_id, mid, rid):
            # Old bubble may still be visible (relay disconnect /
            # uncertain delete): keeping it is one bubble; sending a
            # replacement now would make two. Stage text retries on
            # the next refresh after cleanup confirms deletion.
            self.log(f"status replacement deferred {rid}: old bubble "
                     "delete unconfirmed")
            return mid
        if not self._status_is_live(rid, mid):
            return None
        sent = self._send_status_message(rid, chat_id, text,
                                         replace_of=mid)
        if not sent.get("ok"):
            self.log(f"status resend failed {rid}: "
                     f"{scrub(str(sent.get('description', sent)), self.cfg.bot_token)[:160]}")
            return None
        return (sent.get("result") or {}).get("message_id")

    def _edit_status_message(self, chat_id, message_id, text) -> dict:
        """Edit a status bubble in place, keeping its cancel button."""
        edit = getattr(self.client, "edit_message_text", None)
        if edit is not None:
            return edit(chat_id, message_id, text,
                        reply_markup=STATUS_CANCEL)
        return self.client.call(
            "editMessageText",
            {"chat_id": chat_id, "message_id": message_id, "text": text,
             "reply_markup": STATUS_CANCEL}, timeout=20, retries=0)

    def send_thinking(self, rid: str, chat_id: int, thread=None,
                      text: str | None = None,
                      status_message_id: int | None = None) -> None:
        with self._status_chat_lock(chat_id):
            self._send_thinking_locked(
                rid, chat_id, thread=thread, text=text,
                status_message_id=status_message_id)

    def _send_thinking_locked(self, rid: str, chat_id: int, thread=None,
                              text: str | None = None,
                              status_message_id: int | None = None) -> None:
        """Send (or adopt the sleep worker's) live status bubble.

        One shared bubble per chat across concurrent requests.
        ``text`` overrides the initial text (worker progress creating a
        bubble on demand); ``status_message_id`` adopts a bubble the
        sleep worker already sent while asleep, so the user sees
        exactly one status message from arrival to final reply."""
        with self._thinking_lock:
            if rid in self._thinking or rid in self._status_creating:
                return  # batch/race: one bubble per request
        if self.cfg.typing_indicator:
            self.client.send_chat_action(chat_id, "typing", thread)
        initial = (text or self.cfg.thinking_text or "").strip()
        if status_message_id is None \
                and self._inflight_status_message_id is not None:
            status_message_id = self._inflight_status_message_id
        _shared_rid, _shared = self._shared_status_info(chat_id, rid)
        if _shared is not None:
            if self._status_is_finished(rid) \
                    or self.queue.is_cancelled(rid) \
                    or self._status_is_delivering(rid):
                if status_message_id is not None \
                        and status_message_id != _shared["message_id"]:
                    self.enqueue_status_cleanup(
                        chat_id, status_message_id, rid)
                return
            if status_message_id is not None:
                self._inflight_status_consumed = True
                if status_message_id != _shared["message_id"]:
                    # Worker created a second receipt before seeing
                    # the shared bubble: remove only that extra.
                    self.enqueue_status_cleanup(
                        chat_id, status_message_id, rid)
            now = time.time()
            with self._thinking_lock:
                self._thinking[rid] = {
                    "chat_id": chat_id,
                    "message_id": _shared["message_id"],
                    "created_at": _shared.get("created_at", now),
                    "updated_at": _shared.get("updated_at", now),
                    "base_text": _shared.get("base_text")
                        or initial or self.cfg.thinking_text,
                    "text": _shared.get("text")
                        or initial or self.cfg.thinking_text,
                    "custom": bool(_shared.get("custom")),
                    "generation": int(_shared.get("generation") or 1),
                    "seq": int(_shared.get("seq") or 0)}
                self._save_thinking()
            if text:
                self.update_status(rid, text)
            return
        if status_message_id is not None:
            self._inflight_status_consumed = True
            if self._status_is_finished(rid) \
                    or self.queue.is_cancelled(rid) \
                    or self._status_is_delivering(rid):
                self.enqueue_status_cleanup(chat_id, status_message_id, rid)
                return
            now = time.time()
            with self._thinking_lock:
                self._thinking[rid] = {
                    "chat_id": chat_id, "message_id": status_message_id,
                    "created_at": now, "updated_at": now,
                    "base_text": initial or self.cfg.thinking_text,
                    "text": initial or self.cfg.thinking_text,
                    "custom": bool(text),
                    "generation": self._shared_generation(chat_id),
                    "seq": 0}
                self._save_thinking()
            self._record_shared(chat_id, "active", status_message_id, 0)
            if text:
                self.update_status(rid, text)
            return
        if not initial or self._status_is_finished(rid) \
                or self.queue.is_cancelled(rid) \
                or self._status_is_delivering(rid):
            return  # closed lifecycle: never create a bubble
        # No reply keyboard here: deleting a keyboard-bearing
        # placeholder can drop the persistent 2x2 in Bale clients.
        # The inline cancel button is safe (glass, not reply).
        with self._thinking_lock:
            if rid in self._thinking or rid in self._status_creating:
                return
            self._status_creating.add(rid)
        try:
            r = self._send_status_message(rid, chat_id, initial,
                                          thread=thread)
        finally:
            with self._thinking_lock:
                self._status_creating.discard(rid)
        if r.get("ok"):
            now = time.time()
            new_mid = (r.get("result") or {}).get("message_id")
            orphan = None
            with self._thinking_lock:
                if self._status_is_finished(rid) \
                        or self.queue.is_cancelled(rid) \
                        or self._status_is_delivering(rid) \
                        or rid in self._thinking:
                    # Finished/cancelled (or a duplicate bubble won)
                    # while the send was in flight: this bubble must
                    # not hang — hand it to persistent cleanup.
                    orphan = new_mid
                else:
                    self._thinking[rid] = {
                        "chat_id": chat_id,
                        "message_id": new_mid,
                        "created_at": now, "updated_at": now,
                        "base_text": initial, "text": initial,
                        "custom": bool(text),
                        "generation": self._shared_generation(chat_id),
                        "seq": 0}
                    self._save_thinking()
                    self._record_shared(chat_id, "active", new_mid, 0)
            if orphan is not None:
                self.enqueue_status_cleanup(chat_id, orphan, rid)

    def update_status(self, rid: str, text: str) -> bool:
        with self._thinking_lock:
            _chat = (self._thinking.get(rid) or {}).get("chat_id")
        if not isinstance(_chat, int):
            _req = load_json(self.queue.request_path(rid), {})
            _chat = _req.get("chat_id") if isinstance(_req, dict) else None
        with self._status_chat_lock(_chat):
            return self._update_status_locked(rid, text)

    def _update_status_locked(self, rid: str, text: str) -> bool:
        """Worker progress: edit the live bubble to the current stage.

        Creates the bubble if none is live (e.g. thinking_text empty
        or the first send failed). Same-text updates just refresh the
        timestamp/typing, never a pointless edit. A failed edit falls
        back to delete + fresh bubble so progress stays visible."""
        text = " ".join(str(text or "").split())[:STATUS_TEXT_CAP].strip()
        if not text or self.queue.is_cancelled(rid) \
                or self._status_is_finished(rid) \
                or self._status_is_delivering(rid):
            return False
        with self._thinking_lock:
            info = dict(self._thinking.get(rid) or {})
        if not info.get("message_id"):
            req = load_json(self.queue.request_path(rid), {})
            chat_id = req.get("chat_id") if isinstance(req, dict) else None
            if not isinstance(chat_id, int) or isinstance(chat_id, bool):
                return False
            self.send_thinking(rid, chat_id, text=text)
            with self._thinking_lock:
                return rid in self._thinking
        if self.cfg.typing_indicator:
            self.client.send_chat_action(info["chat_id"], "typing")
        if info.get("text") == text and info.get("custom"):
            with self._thinking_lock:
                if rid in self._thinking:
                    self._thinking[rid]["updated_at"] = time.time()
                    self._save_thinking()
            return True
        old_mid = info.get("message_id")
        new_mid = self._edit_or_replace_status(rid, info, text)
        if new_mid is None:
            return False
        info["message_id"] = new_mid
        now = time.time()
        with self._thinking_lock:
            live = rid in self._thinking \
                and rid not in self._status_finished \
                and rid not in self._status_delivering
            if live:
                self._thinking[rid].update(
                    message_id=info["message_id"], base_text=text, text=text,
                    custom=True, updated_at=now)
                self._save_thinking()
        if live:
            _seq = int(info.get("seq") or 0) + 1
            self._sync_shared_status(
                info["chat_id"], old_mid, info["message_id"],
                base_text=text, text=text, custom=True, updated_at=now,
                seq=_seq)
            self._record_shared(info["chat_id"], "active",
                                info["message_id"], _seq)
        if not live:
            # Delivered/cancelled while editing: a replacement
            # bubble created in that window is an orphan — delete
            # it persistently instead of losing its id.
            if new_mid != old_mid:
                self.enqueue_status_cleanup(info["chat_id"], new_mid, rid)
            return False
        return True

    def process_status_updates(self) -> int:
        """Consume queue/status/<rid>.json progress files (worker ->
        bubble). Invalid/orphan files are dropped, never wedging."""
        n = 0
        _paths = self.queue.pending_status()
        _last_by_chat = {}
        for _path in _paths:
            _info = self._thinking.get(_path.stem) or {}
            _chat = _info.get("chat_id")
            if not isinstance(_chat, int):
                _req = load_json(self.queue.request_path(_path.stem), {})
                _chat = _req.get("chat_id") if isinstance(_req, dict) else None
            if isinstance(_chat, int):
                _last_by_chat[_chat] = _path  # coalesce: latest stage wins
        for path in _paths:
            _info = self._thinking.get(path.stem) or {}
            _chat = _info.get("chat_id")
            if isinstance(_chat, int) and _last_by_chat.get(_chat) != path:
                try:
                    path.unlink()
                except OSError:
                    pass
                continue
            rid = path.stem
            if self._status_is_delivering(rid):
                continue  # keep the file; ACTIVE again if delivery fails
            data = load_json(path, {})
            text = data.get("text") if isinstance(data, dict) else None
            try:
                if isinstance(text, str) and text.strip() \
                        and not self.queue.is_cancelled(rid) \
                        and not self._status_is_finished(rid) \
                        and (rid in self._thinking
                             or self.queue.request_path(rid).exists()):
                    if self.update_status(rid, text):
                        n += 1
                path.unlink()
            except OSError:
                pass
            except Exception as e:
                self.log(f"status update failed {rid}: "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")
                try:
                    path.unlink()
                except OSError:
                    pass
        return n

    @staticmethod
    def _elapsed_fa(seconds: float) -> str:
        minutes = max(1, int(seconds // 60))
        return f"{minutes} دقیقه"

    def refresh_stale_status(self, now: float | None = None) -> int:
        """Auto-refresh: a bubble untouched for the configured
        interval gets an elapsed-time line, so long work never looks
        stuck even when the worker forgets to report a stage. The
        worker's own stage text is preserved as the first line."""
        interval = self.cfg.thinking_auto_update_seconds
        if not interval:
            return 0
        now = time.time() if now is None else now
        n = 0
        with self._thinking_lock:
            items = [(rid, dict(info)) for rid, info
                     in self._thinking.items()]
        _seen_bubbles = set()
        for rid, info in items:
            if not info.get("message_id"):
                continue
            _bubble = (info.get("chat_id"), info.get("message_id"))
            if _bubble in _seen_bubbles:
                continue  # shared bubble: refresh once per chat
            _seen_bubbles.add(_bubble)
            info = self._normalize_thinking(info)
            created = info["created_at"]
            updated = info["updated_at"]
            # Generic (non-stage) bubbles refresh sooner (30s) so a
            # long wait shows elapsed time quickly; stage bubbles
            # keep the configured interval.
            due = interval if info.get("custom") else min(interval, 30)
            if now - created < due or now - updated < due:
                continue
            if self.queue.is_cancelled(rid) \
                    or self._status_is_finished(rid) \
                    or self._status_is_delivering(rid):
                continue
            base = (info.get("base_text") or info.get("text")
                    or self.cfg.thinking_text or "").strip()
            if "هنوز دارم کار می‌کنم" in base:
                base = (self.cfg.thinking_text or "").strip()
            elapsed = self._elapsed_fa(now - created)
            if info.get("custom") and base:
                shown = f"{base}\n⏳ {elapsed} گذشته، هنوز در حال انجامم…"
            else:
                shown = (f"⏳ هنوز دارم کار می‌کنم… "
                         f"({elapsed} گذشته)")
            if shown == info.get("text") and now - updated < interval:
                continue
            old_mid = info.get("message_id")
            new_mid = self._edit_or_replace_status(rid, info, shown)
            if new_mid is not None:
                with self._thinking_lock:
                    live = rid in self._thinking \
                        and rid not in self._status_finished \
                        and rid not in self._status_delivering
                    if live:
                        self._thinking[rid].update(
                            message_id=new_mid, text=shown,
                            base_text=info["base_text"],
                            custom=bool(info.get("custom")),
                            created_at=created, updated_at=now)
                        self._save_thinking()
                if live:
                    self._sync_shared_status(
                        info["chat_id"], old_mid, new_mid,
                        text=shown, updated_at=now)
                    n += 1
                elif new_mid != old_mid:
                    self.enqueue_status_cleanup(
                        info["chat_id"], new_mid, rid)
        return n

    def _status_loop(self) -> None:
        """1s loop: worker progress files -> bubble edits, plus the
        elapsed-time auto-refresh. Never dies."""
        while not self._stop.wait(1):
            try:
                self.process_status_updates()
                self.refresh_stale_status()
                self.process_status_cleanup()
                if time.time() - self._last_status_sweep \
                        >= STATUS_SWEEP_INTERVAL:
                    self._last_status_sweep = time.time()
                    self.sweep_thinking()
            except Exception as e:
                self.log(f"status loop error: "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")

    def _drop_status_file(self, rid: str) -> None:
        try:
            self.queue.status_path(rid).unlink()
        except OSError:
            pass

    def clear_thinking(self, rid: str) -> None:
        # Mark finished FIRST: any status edit/refresh still in
        # flight must not resurrect a bubble after this delete.
        self._mark_status_finished(rid)
        self._drop_status_file(rid)
        with self._thinking_lock:
            info = self._thinking.pop(rid, None)
            if info is not None:
                self._save_thinking()
        if info and info.get("message_id"):
            _other_rid, _other = self._shared_status_info(
                info["chat_id"], rid)
            if _other is not None \
                    and _other.get("message_id") == info["message_id"]:
                return  # shared bubble stays for remaining requests
            self._record_shared(info["chat_id"], "closing",
                                info["message_id"],
                                int(info.get("seq") or 0))
            # Persistent + retried until confirmed gone; a failed
            # delete no longer loses the bubble id.
            self.enqueue_status_cleanup(
                info["chat_id"], info["message_id"], rid)

    def fail_thinking(self, rid: str, text: str) -> None:
        """Turn the thinking bubble into a clear failure reason."""
        self._mark_status_finished(rid)
        self._drop_status_file(rid)
        with self._thinking_lock:
            info = self._thinking.pop(rid, None)
            if info is not None:
                self._save_thinking()
        if info and info.get("message_id"):
            _other_rid, _other = self._shared_status_info(
                info["chat_id"], rid)
            if _other is not None \
                    and _other.get("message_id") == info["message_id"]:
                # Remaining requests still own the shared bubble;
                # report this failure separately, never overwrite it.
                self.send_text(info["chat_id"], text,
                               reply_markup=REPLY_BUTTONS)
                return
            edit = getattr(self.client, "edit_message_text", None)
            r = edit(info["chat_id"], info["message_id"], text) \
                if edit is not None else self.client.call(
                    "editMessageText",
                    {"chat_id": info["chat_id"],
                     "message_id": info["message_id"], "text": text},
                    timeout=20, retries=0)
            if not r.get("ok"):
                self.enqueue_status_cleanup(
                    info["chat_id"], info["message_id"], rid)
                self.send_text(info["chat_id"], text,
                               reply_markup=REPLY_BUTTONS)

    def sweep_thinking(self) -> int:
        """Startup/periodic sweep: bubbles whose request is gone,
        cancelled or parked are removed or turned into the reason;
        bubbles for live requests are kept."""
        self._coalesce_shared_bubbles()
        self.process_status_cleanup(force=True)
        n = 0
        with self._thinking_lock:
            rids = list(self._thinking)
        with self._batch_lock:
            batch_rids = {b.get("rid") for b in self._batches.values()}
        for rid in rids:
            if self._status_is_delivering(rid):
                continue  # delivery in flight owns the bubble
            if rid in batch_rids \
                    or (self._batch_dir / f"{rid}.json").exists():
                continue  # batch bubble: request file not written yet
            if self.queue.request_path(rid).exists() \
                    and not self.queue.is_cancelled(rid):
                continue  # live request: never delete early
            failed = load_json(self.queue.dir / "failed" / f"{rid}.json", {})
            if isinstance(failed, dict) and failed.get("_parked_reason"):
                self.fail_thinking(
                    rid, "⚠️ این درخواست بعد از چند تلاش بی‌نتیجه کنار "
                         "گذاشته شد؛ لطفاً دوباره بفرست.")
            else:
                self.clear_thinking(rid)
            n += 1
        return n

    def _quarantine_failed(self, path: Path, why: str) -> None:
        qdir = self.queue.dir / "failed" / "quarantine"
        try:
            qdir.mkdir(parents=True, exist_ok=True)
            dest = qdir / path.name
            if dest.exists():
                dest = qdir / f"{path.stem}-{int(time.time())}.json"
            path.replace(dest)
            self.log(f"parked record quarantined {path.stem}: {why}")
            # Tell the owner (never the record's own chat, which may
            # be corrupt/non-allowlisted) exactly once via a durable
            # notice record keyed by the quarantined rid.
            notice_path = self.queue.dir / "failed" / \
                f"{path.stem}.quarantine-notice.json"
            if not notice_path.exists() and self.cfg.owner_id is not None:
                try:
                    atomic_write(notice_path, {
                        "chat_id": self.cfg.owner_id,
                        "_parked_reason": "quarantined",
                        "_park_notice": {
                            "state": "pending",
                            "chat_id": self.cfg.owner_id,
                            "partial": False, "attempts": 0,
                            "next_try": 0}})
                except OSError as e:
                    self.log(f"quarantine notice persist failed "
                             f"{path.stem}: {e}")
        except OSError as e:
            self.log(f"parked record quarantine failed {path.stem}: {e}")

    @staticmethod
    def _normalize_notice(notice, notified: bool = False) -> dict | None:
        if not isinstance(notice, dict):
            return None
        state = notice.get("state")
        if state not in ("pending", "sending", "notified", "failed"):
            # A durable _park_notified flag wins over a corrupt state:
            # never resend a notice already recorded as delivered.
            state = "notified" if notified else "pending"
        attempts = notice.get("attempts", 0)
        if isinstance(attempts, bool) or not isinstance(attempts, (int, float)) \
                or not math.isfinite(attempts) or attempts < 0:
            attempts = 0
        attempts = int(attempts)  # 2.0/2.9 from JSON -> 2
        next_try = notice.get("next_try", 0)
        if isinstance(next_try, bool) \
                or not isinstance(next_try, (int, float)) \
                or not math.isfinite(next_try) or next_try < 0:
            next_try = 0  # inf/nan must not park the notice forever
        notice.update({"state": state, "attempts": attempts,
                       "next_try": float(next_try),
                       "partial": bool(notice.get("partial"))})
        return notice

    @staticmethod
    def _park_rid(path: Path) -> str:
        name = path.name
        for suffix in (".park-notice.json", ".quarantine-notice.json"):
            if name.endswith(suffix):
                return name[:-len(suffix)]
        return path.stem

    def sweep_parked(self) -> None:
        """Deliver durable parked notices; one corrupt record can
        never wedge the rest. Exactly-once is guaranteed only in
        relay mode (stable idempotency key + stored result). In
        direct mode Bale has no idempotency key, so the policy is
        at-most-once: a notice left in `sending` by a crash is
        marked UNKNOWN/notified and never auto-resent.

        The batch cap counts only actionable records (a send attempt
        or quarantine), never terminal/not-due ones, and unchanged
        terminal records are skipped from an in-memory signature
        cache — so any number of old notified files ahead in name
        order cannot starve a newer pending notice."""
        failed_dir = self.queue.dir / "failed"
        try:
            paths = sorted(failed_dir.glob("*.json"))
        except OSError as e:
            self.log(f"park sweep list failed: {e}")
            return
        # A sidecar notice and its main record are ONE park: the
        # sidecar (written when the main record could not persist)
        # owns the notice and the main file is skipped, so the owner
        # is never told twice for the same rid.
        sidecar_rids = {self._park_rid(p) for p in paths
                        if p.name.endswith(".park-notice.json")}
        seen = set()
        acted = 0
        for path in paths:
            if acted >= PARK_SWEEP_BATCH:
                break
            if path.name.endswith(".json") and not path.name.endswith(
                    (".park-notice.json", ".quarantine-notice.json")) \
                    and path.stem in sidecar_rids:
                continue
            seen.add(path.name)
            try:
                st = path.stat()
                sig = (st.st_mtime_ns, st.st_size)
            except OSError:
                continue
            if self._park_terminal_cache.get(path.name) == sig:
                continue
            try:
                counted = self._sweep_one_parked(path)
            except Exception as e:
                counted = True
                self.log(f"park sweep error {path.stem}: "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            if counted:
                acted += 1
            # Cache terminal records by signature so later sweeps
            # scan past them without re-reading the file.
            try:
                data = load_json(path, None)
                notice = data.get("_park_notice") if isinstance(data, dict) else None
                if isinstance(data, dict) and (
                        data.get("_park_notified")
                        or (isinstance(notice, dict)
                            and notice.get("state") in ("notified", "failed"))):
                    st = path.stat()
                    self._park_terminal_cache[path.name] = (
                        st.st_mtime_ns, st.st_size)
            except OSError:
                pass
        # Bound the cache to files that still exist.
        if len(self._park_terminal_cache) > 5000:
            names = {p.name for p in paths}
            self._park_terminal_cache = {
                k: v for k, v in self._park_terminal_cache.items()
                if k in names}

    def _sweep_one_parked(self, path: Path) -> bool:
        """Process one record. Returns True when it consumed a batch
        slot (send attempt / quarantine / legacy bubble notice);
        terminal, suppressed and not-due records return False so
        they never starve actionable ones behind them."""
        rid = self._park_rid(path)
        data = load_json(path, None)
        if not isinstance(data, dict):
            self._quarantine_failed(path, "non-object record")
            return True
        if data.get("_parked_reason") == "non-allowlisted" \
                and not data.get("_park_notified"):
            # Pre-fix records parked without an allowlisted
            # destination (missing chat_id included) must never
            # produce a user-facing warning: suppress, log only.
            notice0 = data.get("_park_notice")
            if not isinstance(notice0, dict):
                notice0 = {}
            notice0.update({"state": "notified",
                            "suppressed": "non-allowlisted"})
            data["_park_notice"] = notice0
            data["_park_notified"] = True
            try:
                atomic_write(path, data)
            except OSError as e:
                self.log(f"park notice suppress persist failed {rid}: {e}")
            self.log(f"park notice suppressed {rid} "
                     f"reason=non-allowlisted")
            return False
        notice = self._normalize_notice(
            data.get("_park_notice"), bool(data.get("_park_notified")))
        if notice is None:
            if data.get("_park_notified"):
                return False
            # Legacy failed files (pre-notice) and parks whose record
            # write failed: synthesize a notice once, visibly. A
            # legacy reply without chat_id belongs to the owner —
            # notify the owner's chat, never suppress it silently.
            chat_id = data.get("chat_id")
            if chat_id is None:
                chat_id = self.cfg.owner_id
            if data.get("_parked_reason") == "worker_attempts_exhausted":
                self.fail_thinking(
                    rid,
                    "⚠️ این درخواست بعد از چند تلاش بی‌نتیجه کنار "
                    "گذاشته شد؛ لطفاً دوباره بفرست.")
                data["_park_notified"] = True
                data["_park_notice"] = {
                    "state": "notified", "chat_id": chat_id,
                    "partial": False, "attempts": 0, "next_try": 0,
                    "legacy": True}
                try:
                    atomic_write(path, data)
                except OSError as e:
                    self.log(f"park notice mark failed {rid}: {e}")
                self.log(f"legacy parked request notified {rid}")
                return True
            notice = {"state": "pending", "chat_id": chat_id,
                      "partial": False, "attempts": 0, "next_try": 0,
                      "legacy": True}
            data["_park_notice"] = notice
            try:
                atomic_write(path, data)
            except OSError as e:
                self.log(f"legacy park notice persist failed {rid}: {e}")
                return True
            self.log(f"legacy parked record migrated {rid} "
                     f"reason={data.get('_parked_reason')}")
        else:
            data["_park_notice"] = notice
            if data.get("_park_notified") and notice["state"] in (
                    "pending", "sending"):
                notice["state"] = "notified"
        if notice["state"] in ("notified", "failed"):
            if data.get("_park_notified"):
                try:
                    atomic_write(path, data)  # persist normalization
                except OSError:
                    pass
            return False
        if notice["attempts"] >= MAX_PARK_NOTICE_ATTEMPTS:
            notice["state"] = "failed"
            self.log(f"park notice gave up {rid} after "
                     f"{notice['attempts']} attempts")
            try:
                atomic_write(path, data)
            except OSError as e:
                self.log(f"park notice persist failed {rid}: {e}")
            return False
        chat_id = notice.get("chat_id")
        if chat_id is None:
            chat_id = self.cfg.owner_id
            notice["chat_id"] = chat_id
        if not self.cfg.chat_allowed(chat_id):
            notice["state"] = "notified"
            notice["suppressed"] = "non-allowlisted"
            self.log(f"park notice suppressed {rid} "
                     f"reason=non-allowlisted")
            try:
                atomic_write(path, data)
            except OSError as e:
                self.log(f"park notice persist failed {rid}: {e}")
            return False
        if notice["state"] == "sending" and not self.cfg.relay_enabled:
            # Direct mode, crash mid-send: outcome UNKNOWN.
            # At-most-once: never auto-resend.
            notice["state"] = "notified"
            notice["unknown"] = True
            data["_park_notified"] = True
            self.log(f"park notice UNKNOWN (direct mode) {rid}; "
                     f"not resent")
            try:
                atomic_write(path, data)
            except OSError as e:
                self.log(f"park notice persist failed {rid}: {e}")
            return False
        if time.time() < notice["next_try"]:
            return False
        notice["state"] = "sending"
        try:
            atomic_write(path, data)
        except OSError as e:
            self.log(f"park notice persist failed {rid}: {e}")
            return True
        partial = bool(notice.get("partial"))
        text = ("⚠️ بخشی از جوابم رسید ولی بقیه‌اش ارسال نشد و "
                "کنار گذاشته شد؛ لطفاً پیامت رو دوباره بفرست."
                if partial else
                "⚠️ جوابم آماده شد ولی ارسالش انجام نشد و کنار "
                "گذاشته شد؛ لطفاً پیامت رو دوباره بفرست تا "
                "دوباره تلاش کنم.")
        sent = None
        try:
            sent = self.send_text(
                chat_id, text, reply_markup=REPLY_BUTTONS,
                idempotency_key=f"park-notice-{rid}")
        except Exception as e:
            self.log(f"park notice failed {rid}: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
        if sent:
            notice["state"] = "notified"
            data["_park_notified"] = True
            self.log(f"parked delivery notified {rid} partial={partial}")
        else:
            notice["attempts"] += 1
            if notice["attempts"] >= MAX_PARK_NOTICE_ATTEMPTS:
                notice["state"] = "failed"
                self.log(f"park notice gave up {rid} after "
                         f"{notice['attempts']} attempts")
            else:
                notice["state"] = "pending"
                notice["next_try"] = time.time() + min(
                    2 ** notice["attempts"], 300)
                self.log(f"park notice retry {rid} "
                         f"attempt {notice['attempts']}")
        try:
            atomic_write(path, data)
        except OSError as e:
            self.log(f"park notice persist failed {rid}: {e}")
        return True

    # -- conversation history (local only) --------------------------------
    def _history_entries(self) -> list[dict]:
        try:
            lines = self._history_path.read_text(
                encoding="utf-8").splitlines()[-500:]
        except OSError:
            return []
        out = []
        for line in lines:
            try:
                e = json.loads(line)
            except Exception:
                continue
            if isinstance(e, dict):
                out.append(e)
        return out

    def history_for(self, chat_id, user_id) -> list[dict]:
        """Previous messages of the SAME user/chat, newest last,
        capped by count and total chars. Forwarded text and local
        commands are never recorded, so they never appear here."""
        if self.cfg.history_limit <= 0 or self.cfg.history_char_cap <= 0:
            return []
        entries = [e for e in self._history_entries()
                   if e.get("chat_id") == chat_id
                   and e.get("user_id") == user_id and e.get("text")]
        entries = entries[-self.cfg.history_limit:]
        total, kept = 0, []
        for e in reversed(entries):
            t = str(e["text"])
            if total + len(t) > self.cfg.history_char_cap:
                t = t[:max(0, self.cfg.history_char_cap - total)]
                if not t:
                    break
            kept.append({"role": e.get("role", "user"), "text": t,
                         "message_id": e.get("message_id"),
                         "created_at": e.get("created_at")})
            total += len(t)
            if total >= self.cfg.history_char_cap:
                break
        return list(reversed(kept))

    def record_history(self, chat_id, user_id, role: str, text: str,
                       message_id=None) -> None:
        text = (text or "").strip()
        if not text or self.cfg.history_limit <= 0:
            return
        entry = {"chat_id": chat_id, "user_id": user_id, "role": role,
                 "text": text[:4000], "message_id": message_id,
                 "created_at": now_iso()}
        with self._history_lock:
            try:
                self._history_path.parent.mkdir(parents=True, exist_ok=True)
                fd = os.open(self._history_path,
                             os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                with os.fdopen(fd, "a", encoding="utf-8") as f:
                    f.write(json.dumps(
                        entry, ensure_ascii=False) + "\n")
                # Keep the file bounded.
                lines = self._history_path.read_text(
                    encoding="utf-8").splitlines()
                if len(lines) > 1000:
                    tmp = self._history_path.with_name(".history.tmp")
                    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                                 0o600)
                    with os.fdopen(fd, "w", encoding="utf-8") as f:
                        f.write("\n".join(lines[-500:]) + "\n")
                    os.replace(tmp, self._history_path)
            except OSError:
                pass

    def _typing_loop(self) -> None:
        """Refresh typing every 4s for chats with pending requests.
        The thread must never die: any error is logged and retried."""
        while not self._stop.wait(4):
            try:
                if not self.cfg.typing_indicator:
                    continue
                pending_chats = set()
                for path in self.queue.pending_requests():
                    req = load_json(path, {})
                    if isinstance(req, dict) and isinstance(req.get("chat_id"), int):
                        pending_chats.add(req["chat_id"])
                for chat_id in pending_chats:
                    self.client.send_chat_action(chat_id, "typing")
            except Exception as e:
                self.log(f"typing loop error: "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")

    # -- inbound -------------------------------------------------------------
    def _deterministic_rid(self) -> str:
        """Request id derived from update_id, so a redelivery after a
        handler failure re-queues onto the SAME request file instead
        of creating a duplicate. Direct calls (tests) get a uuid4."""
        uid = self._inflight_update_id
        if isinstance(uid, int) and not isinstance(uid, bool):
            return str(uuid.uuid5(uuid.NAMESPACE_URL, f"bale-update:{uid}"))
        return str(uuid.uuid4())

    def handle_update(self, upd: dict,
                      status_message_id: int | None = None) -> None:
        uid = upd.get("update_id")
        self._inflight_update_id = uid if isinstance(uid, int) \
            and not isinstance(uid, bool) else None
        self._inflight_status_message_id = (
            status_message_id
            if isinstance(status_message_id, int)
            and not isinstance(status_message_id, bool) else None)
        self._inflight_status_consumed = False
        try:
            self._handle_update_inner(upd)
        finally:
            # A sleep-worker bubble that no request adopted (local
            # command, edit, redelivery, merged batch member) must
            # not hang in the chat forever.
            if self._inflight_status_message_id is not None \
                    and not self._inflight_status_consumed:
                msg = upd.get("message") or upd.get("edited_message") \
                    or (upd.get("callback_query") or {}).get("message") \
                    or {}
                chat_id = (msg.get("chat") or {}).get("id")
                if isinstance(chat_id, int):
                    self.enqueue_status_cleanup(
                        chat_id, self._inflight_status_message_id)
            self._inflight_update_id = None
            self._inflight_status_message_id = None
            self._inflight_status_consumed = False

    def _handle_update_inner(self, upd: dict) -> None:
        if upd.get("message"):
            self.handle_message(upd["message"])
        elif upd.get("edited_message"):
            self.handle_edited_message(upd["edited_message"])
        elif upd.get("callback_query"):
            self.handle_callback(upd["callback_query"])
        elif upd.get("pre_checkout_query"):
            self.log("ignored pre_checkout_query (payments not handled)")
        else:
            # Includes any legacy message_reaction shape: Bale has none.
            self.log(f"ignored update keys={sorted(upd.keys())}")

    def _chat_gate(self, user_id, chat_id) -> bool:
        """Allowlisted user in their PRIVATE chat only (chat_id == user_id).
        chat_id None (inline callback) passes on user alone; group/channel
        chats are never served."""
        if not self.cfg.user_allowed(user_id):
            return False
        return chat_id is None or chat_id == user_id

    def handle_callback(self, cq: dict) -> None:
        """Inline-button tap: ack immediately (stops the spinner; the
        worker's real answer follows as a normal reply/edit), then queue
        an enriched request. Strangers get a silent ack, never work."""
        sender = cq.get("from") or {}
        m = cq.get("message") or {}
        chat_id = (m.get("chat") or {}).get("id")
        if chat_id is None:
            # Inline-mode callback: no chat to answer in. Ack and drop
            # instead of queueing work that can never be delivered.
            self.log("ignored inline callback (no message/chat)")
            self._answer_callback(cq.get("id"))
            return
        if not self._chat_gate(sender.get("id"), chat_id):
            self.log(f"ignored callback from non-allowlisted user "
                     f"id={sender.get('id')} username=@{sender.get('username')}")
            self._answer_callback(cq.get("id"))
            return
        data = cq.get("data") or ""
        if data == "__cancel__":
            # Glass cancel under the live status bubble: local, like
            # /cancel — never queues work or wakes the model.
            scope = None if self.cfg.is_owner(sender.get("id")) \
                else sender.get("id")
            rids = self.queue.cancel_all(chat_id, user_id=scope)
            rids = rids + ["batch"] * self._discard_batch(
                chat_id, sender.get("id"))
            for rid in rids:
                self.clear_thinking(rid)
            self._answer_callback(
                cq.get("id"),
                "🛑 لغو شد." if rids else "صف خالیه.")
            if rids:
                self.send_text(chat_id, "🛑 درخواست در صف لغو شد.",
                               m.get("message_thread_id"),
                               reply_markup=REPLY_BUTTONS)
            else:
                # Stale bubble with nothing pending: remove it
                # (persistent cleanup, retried until confirmed).
                if m.get("message_id"):
                    self.enqueue_status_cleanup(
                        chat_id, m["message_id"])
            return
        if data.startswith("voice:"):
            preset = data.split(":", 1)[1]
            if self.voice_prefs.set(sender.get("id"), preset):
                label = VOICE_PRESETS[preset][0]
                self._answer_callback(cq.get("id"), f"صدا: {label} ✅")
                if chat_id is not None:
                    self.send_text(chat_id, f"صدای جواب ویس شد: {label} 🎙️",
                                   m.get("message_thread_id"),
                                   reply_markup=REPLY_BUTTONS)
                    sample = {"id": "voice-sample", "user_id": sender.get("id")}
                    self._deliver_voice(chat_id, "سلام، این صدای جدید منه",
                                        m.get("message_thread_id"), sample, None)
            else:
                self._answer_callback(cq.get("id"))
            return
        self._answer_callback(cq.get("id"), self.cfg.callback_ack_text)
        callback = {"id": cq.get("id"), "data": data,
                    "inline_message_id": cq.get("inline_message_id"),
                    "message_id": m.get("message_id"),
                    "message_text": (m.get("text") or m.get("caption")
                                     or "")[:600]}
        self._queue_generic(
            "callback_query", sender.get("id"), chat_id,
            m.get("message_thread_id"), data, cq, m.get("message_id"),
            extra={"callback": callback, "username": sender.get("username"),
                   "context_note": f"Inline button pressed: "
                                  f"callback_data={data!r} on message "
                                  f"{m.get('message_id')}."})

    def _answer_callback(self, callback_id, text: str = "") -> None:
        if not callback_id:
            return
        answer = getattr(self.client, "answer_callback_query", None)
        if answer is not None:
            answer(callback_id, text=text or None)
        else:  # minimal custom client
            payload = {"callback_query_id": callback_id}
            if text:
                payload["text"] = text[:200]
            self.client.call("answerCallbackQuery", payload,
                             timeout=10, retries=0)

    def handle_message(self, msg: dict) -> None:
        chat = msg.get("chat") or {}
        sender = msg.get("from") or {}
        chat_id, user_id = chat.get("id"), sender.get("id")
        if not self.cfg.user_allowed(user_id):
            self.log(f"ignored message from non-allowlisted user "
                     f"id={user_id} username=@{sender.get('username')}")
            return
        if chat_id != user_id:
            return  # private chat only; groups/channels ignored silently
        thread = msg.get("message_thread_id")
        text = (msg.get("text") or msg.get("caption") or "").strip()
        # A forwarded "/status" is someone else's text, not a command:
        # it queues as a normal (forward-labelled) message instead.
        # The same applies to forwarded reply-button labels.
        forwarded = extract_forward_context(msg) is not None
        raw_text = (msg.get("text") or "").strip()
        if not forwarded and raw_text in BUTTON_CMDS:
            cmd = BUTTON_CMDS[raw_text]
        else:
            cmd = (text.split()[0].split("@")[0].lower()
                   if text.startswith("/") and not forwarded else "")
        if cmd in ("/cancel", "/start", "/help", "/voice", "/ping",
                   "/status", "/tokens"):
            # Local commands stay immediate. A pending batch is flushed
            # first (order preserved), except /cancel which discards it.
            if cmd == "/cancel":
                self._cancelled_batch = self._discard_batch(chat_id, user_id)
            else:
                self.flush_batch(chat_id, user_id)
            # A failed reply send must NOT be acked silently — raise so
            # the poll loop redelivers the update (poison-acked after
            # 3 failures like any handler error).
            if not self._handle_command(cmd, msg, chat_id, user_id, thread):
                raise RuntimeError(f"local command {cmd} reply send failed")
            return
        if self.cfg.batch_quiet_seconds > 0:
            self._buffer_message(msg)
            return
        self._queue_single(msg)

    def _queue_single(self, msg, rid=None) -> None:
        rid = rid or self._deterministic_rid()
        has_media = any(k in msg for k in MEDIA_KINDS)
        if has_media:
            # Durable placeholder first (offset acked only after this),
            # bounded download thread fills it in; hook skips pending.
            if self._queue_request(msg, rid, {"kind": "pending", "downloading": True},
                                   extra={"media_pending": True}):
                self._media_pool.submit(self._fill_media, msg, rid)
            return
        self._queue_request(msg, rid, None)

    # -- consecutive-message batching --------------------------------------
    @property
    def _batch_dir(self) -> Path:
        return self.queue.dir / "batches"

    def _persist_batch(self, batch: dict) -> None:
        """Durable batch file (atomic, 0600). Written on every append
        BEFORE handle_message returns, i.e. before the poll offset /
        sleep cloud ack can move past this update."""
        self._batch_dir.mkdir(parents=True, exist_ok=True)
        atomic_write(self._batch_dir / f"{batch['rid']}.json", {
            "rid": batch["rid"], "chat_id": batch["chat_id"],
            "user_id": batch["user_id"], "chars": batch["chars"],
            "messages": batch["messages"], "created_at": now_iso()})

    def _drop_batch_file(self, rid: str) -> None:
        try:
            (self._batch_dir / f"{rid}.json").unlink(missing_ok=True)
        except OSError:
            pass

    def recover_batches(self) -> int:
        """Startup recovery: batches persisted before a crash/restart
        inside the quiet window are flushed into the request queue
        immediately (never lost, never double-queued: the request id
        is the batch rid and queueing dedupes on it)."""
        n = 0
        if not self._batch_dir.is_dir():
            return 0
        for path in sorted(self._batch_dir.glob("*.json")):
            data = load_json(path, {})
            if not isinstance(data, dict) \
                    or not isinstance(data.get("messages"), list) \
                    or not data["messages"] \
                    or not isinstance(data.get("rid"), str):
                # Never silently delete: park the corrupt batch in
                # queue/failed/ so it stays inspectable/recoverable.
                failed_dir = self.queue.dir / "failed"
                try:
                    failed_dir.mkdir(parents=True, exist_ok=True)
                    dest = failed_dir / path.name
                    n_suffix = 1
                    while dest.exists():
                        dest = failed_dir / f"{path.stem}.{n_suffix}{path.suffix}"
                        n_suffix += 1
                    path.replace(dest)
                    self.log("parked malformed persisted batch "
                             f"{path.name} in queue/failed/")
                except OSError as e:
                    self.log(f"could not park malformed batch {path.name}: {e}")
                continue
            batch = {"rid": data["rid"], "messages": data["messages"],
                     "chars": data.get("chars") or 0,
                     "chat_id": data.get("chat_id"),
                     "user_id": data.get("user_id"), "timer": None}
            if self.queue.is_cancelled(batch["rid"]):
                self._drop_batch_file(batch["rid"])
                continue
            self._flush_batch_data(batch)
            n += 1
        if n:
            self.log(f"recovered {n} persisted batch(es) after restart")
        return n

    def _buffer_message(self, msg: dict) -> None:
        """Hold messages for a short quiet window so a burst becomes
        ONE request and ONE reply. Caps flush early; media order and
        captions are preserved in the merged request."""
        chat_id = (msg.get("chat") or {}).get("id")
        user_id = (msg.get("from") or {}).get("id")
        key = (chat_id, user_id)
        text = (msg.get("text") or msg.get("caption") or "").strip()
        with self._batch_lock:
            batch = self._batches.get(key)
            if batch is not None and (
                    len(batch["messages"]) >= self.cfg.batch_max_messages
                    or batch["chars"] + len(text) > self.cfg.batch_max_chars):
                # Cap reached: flush the old batch, start a new one.
                old = self._batches.pop(key)
                timer = old.pop("timer", None)
                if timer:
                    timer.cancel()
                threading.Thread(target=self._flush_batch_data,
                                 args=(old,), daemon=True).start()
                batch = None
            if batch is None:
                batch = {"rid": self._deterministic_rid(),
                         "messages": [], "chars": 0, "timer": None,
                         "chat_id": chat_id, "user_id": user_id}
                self._batches[key] = batch
                # One thinking bubble for the whole burst, right away.
                self.send_thinking(batch["rid"], chat_id,
                                   msg.get("message_thread_id"))
            batch["messages"].append(msg)
            batch["chars"] += len(text)
            try:
                self._persist_batch(batch)
            except Exception:
                # Not durable -> do not ack: roll back so the poll
                # loop / cloud drain redelivers this update cleanly.
                batch["messages"].pop()
                batch["chars"] -= len(text)
                if not batch["messages"]:
                    self._batches.pop(key, None)
                raise
            if batch["timer"]:
                batch["timer"].cancel()
            timer = threading.Timer(self.cfg.batch_quiet_seconds,
                                    self.flush_batch, args=key)
            timer.daemon = True
            batch["timer"] = timer
            timer.start()

    def _discard_batch(self, chat_id, user_id) -> int:
        with self._batch_lock:
            batch = self._batches.pop((chat_id, user_id), None)
        if not batch:
            return 0
        if batch.get("timer"):
            batch["timer"].cancel()
        self.queue.add_cancelled([batch["rid"]])
        self._drop_batch_file(batch["rid"])
        self.clear_thinking(batch["rid"])
        return 1

    def flush_batch(self, chat_id, user_id) -> bool:
        with self._batch_lock:
            batch = self._batches.pop((chat_id, user_id), None)
        if not batch:
            return False
        if batch.get("timer"):
            batch["timer"].cancel()
        self._flush_batch_data(batch)
        return True

    def _flush_batch_data(self, batch: dict) -> None:
        msgs = batch["messages"]
        if len(msgs) == 1:
            self._queue_single(msgs[0], rid=batch["rid"])
            self._drop_batch_file(batch["rid"])
            return
        first = msgs[0]
        has_media = any(any(k in m for k in MEDIA_KINDS) for m in msgs)
        extra = {"batch": True,
                 "message_ids": [m.get("message_id") for m in msgs],
                 "messages": [{"message_id": m.get("message_id"),
                               "text": (m.get("text") or m.get("caption")
                                        or "").strip(),
                               "input_kinds": [k for k in MEDIA_KINDS
                                               if k in m]}
                              for m in msgs],
                 "raw_messages": msgs}
        if has_media:
            extra["media_pending"] = True
            if self._queue_request(first, batch["rid"],
                                   {"kind": "pending", "downloading": True},
                                   extra=extra):
                self._media_pool.submit(self._fill_media, first,
                                        batch["rid"])
        else:
            self._queue_request(first, batch["rid"], None, extra=extra)
        # Request file is durable (or deduped/cancelled): the batch
        # file has done its job.
        self._drop_batch_file(batch["rid"])

    # -- edited messages -----------------------------------------------------
    def handle_edited_message(self, msg: dict) -> None:
        """Bale has no reactions, so an edit gets no reaction ack; the
        thinking bubble stays the receipt signal. Queued request: text
        replaced in place. Claimed request: correction recorded in
        queue/edits/<rid>.json for the worker to re-read before
        replying. Already answered: ignored, no duplicate reply."""
        chat_id = (msg.get("chat") or {}).get("id")
        user_id = (msg.get("from") or {}).get("id")
        if not self._chat_gate(user_id, chat_id):
            return
        mid = msg.get("message_id")
        new_text = (msg.get("text") or msg.get("caption") or "").strip()
        # Still in the batch buffer?
        with self._batch_lock:
            batch = self._batches.get((chat_id, user_id))
            if batch:
                for m in batch["messages"]:
                    if m.get("message_id") == mid:
                        if "text" in m or not any(k in m for k in MEDIA_KINDS):
                            m["text"] = new_text
                        else:
                            m["caption"] = new_text
                        self._persist_batch(batch)
                        self.log(f"edited buffered message {mid}")
                        return
        for path in self.queue.pending_requests():
            req = load_json(path, {})
            if not isinstance(req, dict):
                continue
            ids = req.get("message_ids") or [req.get("message_id")]
            if mid not in ids or req.get("chat_id") != chat_id \
                    or req.get("user_id") != user_id:
                continue
            rid = path.stem
            claim = self.queue.dir / "claims" / f"{rid}.claim"
            claimed = claim.exists() and \
                time.time() - claim.stat().st_mtime <= \
                self.cfg.claim_lease_seconds
            edits = req.get("edits") or []
            edits.append({"message_id": mid, "text": new_text,
                          "edited_at": now_iso()})
            req["edits"] = edits
            if not claimed:
                # Replace the queued text (batch: rebuild joined text).
                if req.get("messages"):
                    for entry in req["messages"]:
                        if entry.get("message_id") == mid:
                            entry["text"] = new_text
                    req["text"] = "\n".join(
                        e["text"] for e in req["messages"] if e.get("text"))
                else:
                    req["text"] = new_text
                atomic_write(path, req)
                self.log(f"edited queued message {mid} in {rid}")
            else:
                req["edited_text"] = new_text
                atomic_write(path, req)
                atomic_write(self.queue.dir / "edits" / f"{rid}.json",
                             {"request_id": rid, "edits": edits})
                self.log(f"edit recorded for claimed {rid} message {mid}")
            return
        self.log(f"ignored edit of answered/unknown message {mid}")

    def _handle_command(self, cmd, msg, chat_id, user_id, thread) -> bool:
        """Local commands; returns False when the reply send failed."""
        if cmd == "/cancel":
            # Owner cancels the whole chat; anyone else only their own
            # requests (multi-user chats: no cancelling each other).
            scope = None if self.cfg.is_owner(user_id) else user_id
            rids = self.queue.cancel_all(chat_id, user_id=scope)
            if getattr(self, "_cancelled_batch", 0):
                rids = rids + ["batch"] * self._cancelled_batch
                self._cancelled_batch = 0
            for rid in rids:
                self.clear_thinking(rid)
            return bool(self.send_text(
                chat_id, f"{len(rids)} درخواست در صف لغو شد." if rids
                else "صف خالیه.", thread, msg.get("message_id"),
                reply_markup=REPLY_BUTTONS))
        if cmd in ("/start", "/help"):
            return bool(self.send_text(
                chat_id,
                "سلام 👋 پیام، عکس، ویس، ویدیو یا فایل بفرست.\n"
                "/status وضعیت پل\n/ping تست پل\n"
                "/tokens مصرف توکن میوز\n/voice انتخاب صدا\n"
                "/cancel لغو صف", thread, reply_markup=REPLY_BUTTONS))
        if cmd == "/voice":
            return self.send_voice_menu(chat_id, user_id, thread)
        if cmd == "/ping":
            return bool(self.send_text(chat_id, self.ping_text(), thread,
                                       msg.get("message_id"),
                                       reply_markup=REPLY_BUTTONS))
        if cmd == "/status":
            if not self.cfg.is_owner(user_id):
                return bool(self.send_text(
                    chat_id, "وضعیت پل فقط برای مالکه.", thread,
                    msg.get("message_id"), reply_markup=REPLY_BUTTONS))
            return bool(self.send_text(chat_id, self.status_text(), thread,
                                       reply_markup=REPLY_BUTTONS))
        if cmd == "/tokens":
            if not self.cfg.is_owner(user_id):
                return bool(self.send_text(
                    chat_id, "مصرف توکن فقط برای مالکه.", thread,
                    msg.get("message_id"), reply_markup=REPLY_BUTTONS))
            self.request_tokens_reply(chat_id, thread)
            return True
        return True  # unknown /command: queue it as a normal message

    def send_voice_menu(self, chat_id, user_id, thread=None) -> bool:
        current = self.voice_prefs.get(user_id)
        rows, row = [], []
        for key, (fa, en, *_rest) in VOICE_PRESETS.items():
            mark = "✅ " if key == current else ""
            row.append({"text": f"{mark}{fa} · {en}",
                        "callback_data": f"voice:{key}"})
            if len(row) == 2:
                rows.append(row); row = []
        if row:
            rows.append(row)
        return bool(self.send_text(chat_id, "صدای جواب ویس رو انتخاب کن 🎙️",
                                   thread,
                                   reply_markup={"inline_keyboard": rows}))

    def ping_text(self) -> str:
        """Same reply as the first bridge: awake state + heartbeat age.
        In relay mode the age is the WebSocket connection age."""
        if self.cfg.relay_enabled:
            connected_at = (self._relay_thread.last_connected_at
                            if self._relay_thread is not None
                            and self._relay_thread.connected else None)
            age = (int(time.time() - connected_at)
                   if connected_at else None)
            age_text = "نامشخص" if age is None else f"{age} ثانیه"
            return (f"🏓 pong — {'بیدارم' if age is not None else 'خوابم'} "
                    f"(واسطه Cloudflare، سن اتصال: {age_text})")
        age = (int(time.time() - self._last_poll_ok)
               if self._last_poll_ok else None)
        awake = age is not None and age < 45
        age_text = "نامشخص" if age is None else f"{age} ثانیه"
        return f"🏓 pong — {'بیدارم' if awake else 'خوابم'} (سن ضربان: {age_text})"

    def status_text(self) -> str:
        q = len(self.queue.pending_requests())
        r = len(self.queue.pending_replies())
        up = int(time.time() - self.started_at)
        mode = (f"multi-user ({len(self.cfg.allowed_user_ids)} users)"
                if self.cfg.multi_user else "single-user")
        if self.cfg.relay_enabled:
            ws = ("متصل" if self._relay_thread is not None
                  and self._relay_thread.connected else "قطع")
            mode += f"، واسطه Cloudflare (WebSocket: {ws})"
        return (f"پل بله OK ({mode}). در صف: {q}، جواب‌های منتظر: {r}، "
                f"ادعاهای فعال: {self.queue.active_claims(self.cfg.claim_lease_seconds)}، "
                f"آپ‌تایم: {up // 3600} ساعت و {(up % 3600) // 60} دقیقه.")

    def record_usage(self, snap) -> None:
        if not snap or snap.get("weekly_used_pct") is None:
            return
        with self._usage_lock:
            self._last_usage = dict(snap)
            try:
                atomic_write(self._usage_path, self._last_usage)
            except OSError:
                pass

    def last_usage_payload(self) -> dict | None:
        """For sleep heartbeat: preformatted last-seen usage + ts."""
        with self._usage_lock:
            snap = dict(self._last_usage) if self._last_usage else None
        if not snap:
            return None
        # No age line here: the worker appends the age at display
        # time, so it stays truthful however long the sleep lasts.
        text = usage_reply(snap).rsplit("\n", 1)[0]
        return {"text": text,
                "ts": int(snap.get("ts") or time.time())}

    def refresh_usage_once(self) -> bool:
        try:
            snap = fetch_usage()
        except Exception:
            snap = None
        if snap:
            self.record_usage(snap)
            return True
        return False

    def _usage_loop(self) -> None:
        # Keep a fresh last-seen figure while awake so the sleep
        # worker can answer /tokens with it (never a live claim).
        self.refresh_usage_once()
        interval = max(60, self.cfg.usage_refresh_seconds)
        while not self._stop.wait(interval):
            self.refresh_usage_once()

    def request_tokens_reply(self, chat_id: int, thread=None):
        """Async /tokens: never block the poll loop on subscription-status.

        Concurrent presses coalesce: one worker thread, one fetch per
        batch, one reply per waiting chat. Presses that arrive while a
        batch is being sent form the next batch on the same thread, so
        threads never accumulate per press."""
        with self._tokens_lock:
            self._tokens_waiters[(chat_id, thread)] = None
            if self._tokens_running:
                return self._tokens_thread
            self._tokens_running = True
            worker = threading.Thread(target=self._tokens_worker,
                                      daemon=True)
            self._tokens_thread = worker
        worker.start()
        return worker

    def _tokens_worker(self) -> None:
        batch_taken = True
        try:
            while True:
                batch_taken = False
                try:
                    snap = fetch_usage()
                except Exception:
                    snap = None
                if snap:
                    self.record_usage(snap)
                    reply = usage_reply(snap)
                elif self._last_usage:
                    reply = usage_reply(self._last_usage, last=True)
                else:
                    reply = ("🪙 مصرف میوز\n"
                             "الان نتوانستم مقدار مصرف را بخوانم و "
                             "ثبت قبلی هم ندارم؛ مدل بیدار نشد.")
                # Take waiters after the fetch so presses during it
                # coalesce into this batch (one fetch, one reply).
                with self._tokens_lock:
                    waiters = list(self._tokens_waiters)
                    self._tokens_waiters.clear()
                    batch_taken = True
                for chat_id, thread in waiters:
                    try:
                        self.send_text(chat_id, reply, thread,
                                       reply_markup=REPLY_BUTTONS)
                    except Exception as e:
                        self.log(f"tokens reply failed chat={chat_id}: "
                                 f"{scrub(str(e), self.cfg.bot_token)[:160]}")
                with self._tokens_lock:
                    if not self._tokens_waiters:
                        return
        finally:
            # Never leave the single-flight flag stuck on, even if the
            # batch above raised: reset, and if presses queued up in
            # the meantime hand them to a fresh worker.
            with self._tokens_lock:
                if not batch_taken:
                    # Raised before taking the batch: drop it rather
                    # than respawning a worker that retries it forever.
                    self._tokens_waiters.clear()
                if self._tokens_thread is threading.current_thread():
                    self._tokens_running = False
                    self._tokens_thread = None
                    if self._tokens_waiters and not self._stop.is_set():
                        worker = threading.Thread(
                            target=self._tokens_worker, daemon=True)
                        self._tokens_running = True
                        self._tokens_thread = worker
                        worker.start()

    def _queue_generic(self, kind, user_id, chat_id, thread, text, raw,
                       message_id=None, extra=None, thinking=True) -> bool:
        if not self.cfg.user_allowed(user_id):
            return False
        if chat_id is not None and not self.cfg.chat_allowed(chat_id):
            self.log(f"ignored {kind} from non-allowlisted chat {chat_id}")
            return False
        rid = self._deterministic_rid()
        if self.queue.is_cancelled(rid) \
                or self.queue.request_path(rid).exists():
            return False  # redelivery of an already-queued update
        req = {"id": rid, "kind": kind, "chat_id": chat_id, "user_id": user_id,
               "is_owner": self.cfg.is_owner(user_id),
               "message_id": message_id, "message_thread_id": thread,
               "text": text or "",
               "history": self.history_for(chat_id, user_id),
               "context_note": "",
               "media": None, "input_kinds": [kind], "raw": raw,
               "created_at": now_iso(), **(extra or {})}
        self.queue.put_request(req)
        if thinking and chat_id is not None:
            self.send_thinking(rid, chat_id, thread)
        self.log(f"queued {kind} {rid}")
        return True

    def _queue_request(self, msg, rid, media, extra=None) -> bool:
        if self.queue.is_cancelled(rid) \
                or self.queue.request_path(rid).exists():
            return False  # cancelled, or redelivery already queued
        chat = msg.get("chat") or {}
        sender = msg.get("from") or {}
        reply_ctx = extract_reply_context(msg)
        forward_ctx = extract_forward_context(msg)
        extra = dict(extra or {})
        raw_messages = extra.get("raw_messages") or [msg]
        kinds = []
        for m in raw_messages:
            for k in MEDIA_KINDS + ("location", "contact", "poll", "dice"):
                if k in m and k not in kinds:
                    kinds.append(k)
        if extra.get("batch"):
            batch_text = "\n".join(
                (m.get("text") or m.get("caption") or "").strip()
                for m in raw_messages
                if (m.get("text") or m.get("caption") or "").strip())
        else:
            batch_text = (msg.get("text") or msg.get("caption") or "").strip()
        history = self.history_for(chat.get("id"), sender.get("id"))
        req = {"id": rid, "kind": "message", "chat_id": chat.get("id"),
               "chat_type": chat.get("type"),
               "user_id": sender.get("id"),
               "username": sender.get("username"),
               "from_user": user_brief(sender),
               "is_owner": self.cfg.is_owner(sender.get("id")),
               "message_id": msg.get("message_id"),
               "message_thread_id": msg.get("message_thread_id"),
               "text": batch_text,
               "history": history,
               "context_note": context_note(forward_ctx, reply_ctx),
               "media": media,
               "reply_to": reply_ctx, "forward": forward_ctx,
               "is_forwarded": forward_ctx is not None,
               "via_bot": user_brief(msg.get("via_bot")),
               "input_kinds": kinds,
               "media_group_id": msg.get("media_group_id"),
               "location": msg.get("location"), "contact": msg.get("contact"),
               "poll": msg.get("poll"), "raw": msg,
               "created_at": now_iso(), **extra}
        self.queue.put_request(req)
        # Record AFTER taking the history snapshot, so the current
        # message is not its own context. Forwarded text is someone
        # else's words and is never recorded.
        for m in raw_messages:
            if extract_forward_context(m) is None:
                self.record_history(
                    chat.get("id"), sender.get("id"), "user",
                    (m.get("text") or m.get("caption") or "").strip(),
                    m.get("message_id"))
        self.send_thinking(rid, chat.get("id"), msg.get("message_thread_id"))
        self.log(f"queued {rid} chat={chat.get('id')}")
        return True

    def _resume_media(self) -> int:
        """Startup recovery: re-spawn downloads for requests left
        media_pending by a previous daemon (crash/restart wedge).
        The stored raw update carries the file_id to re-download."""
        n = 0
        for path in self.queue.pending_requests():
            req = load_json(path)
            if not isinstance(req, dict) or not req.get("media_pending"):
                continue
            raw = req.get("raw")
            if isinstance(raw, dict) and not self.queue.is_cancelled(path.stem):
                self._media_pool.submit(self._fill_media, raw, path.stem)
                n += 1
        if n:
            self.log(f"resumed {n} media-pending request(s)")
        return n

    def _fill_media(self, msg, rid) -> None:
        path = self.queue.request_path(rid)
        try:
            if self.queue.is_cancelled(rid):
                return
            media = self.download_media(msg, rid)
        except Exception as e:
            kind = next((k for k in MEDIA_KINDS if k in msg), "media")
            media = {"kind": kind,
                     "error": f"download failed: {type(e).__name__}"}
            self.log(f"media download error {rid}: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
        # Re-check immediately before writing: a cancel that landed
        # during the download must not be resurrected.
        if self.queue.is_cancelled(rid) or not path.exists():
            self.log(f"media update dropped (cancelled/gone) {rid}")
            return
        req = load_json(path)
        if not isinstance(req, dict):
            return
        req["media"] = media
        req["media_pending"] = False
        # Batch: download every media message in order; media_items
        # keeps all of them, media stays the first for compatibility.
        raw_messages = req.get("raw_messages") or []
        if len(raw_messages) > 1:
            items = []
            for idx, m in enumerate(raw_messages):
                if not any(k in m for k in MEDIA_KINDS):
                    continue
                try:
                    item = self.download_media(
                        m, f"{rid}-{idx}", status_rid=rid)
                except Exception as e:
                    item = {"kind": "media",
                            "error": f"download failed: {type(e).__name__}"}
                item["message_id"] = m.get("message_id")
                item["caption"] = (m.get("caption") or "").strip()
                items.append(item)
            req["media_items"] = items
            if items:
                req["media"] = items[0]
        # Transcribe voice/audio before the request becomes claimable.
        # External API transcription stays explicit-opt-in only:
        # enrich_request's auto backend never picks the API backend.
        try:
            enrich_request(req, media_root=self.queue.dir / "media")
        except Exception as e:
            self.log(f"transcription error {rid}: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
        if self.queue.is_cancelled(rid) or not path.exists():
            self.log(f"media update dropped (cancelled/gone) {rid}")
            return
        try:
            atomic_write(path, req)
        except Exception as e:
            self.log(f"media write error {rid}: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            return
        if self.queue.is_cancelled(rid):
            # Cancel raced the write itself: remove the resurrection.
            path.unlink(missing_ok=True)
            self.queue.release_claim(rid)
            self.log(f"media update dropped (cancelled) {rid}")
            return
        self.log(f"media ready {rid}: {media.get('kind')}")

    def download_media(self, msg, rid, status_rid=None) -> dict:
        """Download the largest/best variant of photo/voice/video/file.

        Large/cut downloads retry in this daemon for up to
        ``download_retry_seconds`` (no worker/token); the status
        bubble shows the attempt so a long download never looks
        stuck, and the owner's cancel stops the retry loop."""
        kind = next((k for k in MEDIA_KINDS if k in msg), None)
        if not kind:
            return {"kind": "none"}
        obj = msg[kind]
        if kind == "photo" and isinstance(obj, list) and obj:
            obj = max(obj, key=lambda p: p.get("file_size") or 0)
        if not isinstance(obj, dict) or not obj.get("file_id"):
            return {"kind": kind, "error": "no file_id"}
        ext = EXT_BY_KIND.get(kind, "")
        if kind == "document" and obj.get("file_name"):
            ext = Path(obj["file_name"]).suffix[:10] or ext
        dest = self.queue.dir / "media" / f"{rid}-{kind}{ext}"
        srid = status_rid or rid
        fa = lambda n: str(n).translate(  # noqa: E731
            str.maketrans("0123456789", "۰۱۲۳۴۵۶۷۸۹"))

        def progress(attempt, wait):
            self.update_status(
                srid, f"⏳ دارم فایل رو می‌گیرم… تلاش {fa(attempt)}"
                      f" (مسیر قطع شد، خودم دوباره تلاش می‌کنم)")

        size = obj.get("file_size") or 0
        if isinstance(size, int) and size >= 5 * 1024 * 1024:
            mb = fa(max(1, round(size / (1024 * 1024))))
            self.update_status(
                srid, f"⏳ دارم فایل {mb} مگابایتی رو می‌گیرم…")
        import inspect
        kwargs = {}
        if "progress" in inspect.signature(
                self.client.download_file).parameters:
            kwargs = {
                "progress": progress,
                "should_continue":
                    lambda: not self.queue.is_cancelled(srid)}
        r = self.client.download_file(
            obj["file_id"], dest,
            self.cfg.max_download_mb * 1024 * 1024, **kwargs)
        if not r.get("ok"):
            return {"kind": kind, "error": r.get("description", "download failed"),
                    "file_id": obj["file_id"]}
        return {"kind": kind, "path": r["path"], "bytes": r["bytes"],
                "file_id": obj["file_id"],
                "mime_type": obj.get("mime_type"),
                "duration": obj.get("duration"),
                "file_name": obj.get("file_name")}

    # -- outbound delivery ---------------------------------------------------
    def _park_delivery(self, path: Path, rid: str, is_reply: bool,
                       chat_id=None, reason: str = "parked",
                       partial: bool = False,
                       notify: bool = True) -> None:
        """Park an undeliverable file AND clean up its request/claim/
        thinking placeholder, so it can never be re-claimed in a loop.
        A durable notice record is persisted in the parked file
        first, so sweep_parked tells the owner exactly once — even
        across restarts — instead of parking silently. Notices go
        only to allowlisted chats. With notify=False (a delivery
        that never had an allowlisted destination, e.g. an outbound
        record without chat_id) the park is recorded internally
        only: it must never turn into a user-facing "your reply
        could not be sent" warning, because no user reply failed."""
        data = load_json(path)
        if not isinstance(data, dict):
            data = {"_parked_payload": "non-object"}
        data["_parked_reason"] = reason
        data["_park_notice"] = {
            "state": "pending" if notify else "notified",
            "chat_id": chat_id,
            "partial": bool(partial), "attempts": 0, "next_try": 0}
        if not notify:
            data["_park_notice"]["suppressed"] = reason
            data["_park_notified"] = True
        try:
            atomic_write(path, data)
        except OSError as e:
            self.log(f"park persist failed {rid}: {e}")
            # Fallback: a sidecar notice record in failed/ so the
            # park is never record-less/silent; sweep migrates it.
            try:
                sidecar = self.queue.dir / "failed" / \
                    f"{rid}.park-notice.json"
                atomic_write(sidecar, {
                    "chat_id": chat_id, "_parked_reason": reason,
                    "_park_notified": bool(data.get("_park_notified")),
                    "_park_notice": data["_park_notice"]})
                self.log(f"park notice sidecar written {rid}")
            except OSError as e2:
                self.log(f"park notice sidecar failed {rid}: {e2}")
        self.queue.park_failed(path)
        if is_reply:
            self.clear_thinking(rid)
            self.queue.request_path(rid).unlink(missing_ok=True)
            self.queue.release_claim(rid)
        self.sweep_parked()

    def deliver_file(self, path: Path, *, is_reply: bool) -> None:
        data = load_json(path)
        rid = path.stem
        if not isinstance(data, dict):
            req0 = load_json(self.queue.request_path(rid), {}) \
                if is_reply else {}
            self._park_delivery(
                path, rid, is_reply,
                chat_id=(req0.get("chat_id")
                         if isinstance(req0, dict)
                         and req0.get("chat_id") is not None
                         else self.cfg.owner_id if is_reply else None),
                reason="non-object", notify=is_reply)
            self.log(f"parked non-object {'reply' if is_reply else 'outbound'} {rid}")
            return
        if is_reply and self.queue.is_cancelled(rid):
            path.unlink(missing_ok=True)
            self.clear_thinking(rid)
            self.queue.request_path(rid).unlink(missing_ok=True)
            self.queue.release_claim(rid)
            self.log(f"cancelled reply suppressed {rid}")
            return
        req = load_json(self.queue.request_path(rid), {}) if is_reply else {}
        if not isinstance(req, dict):
            req = {}
        chat_id = data.get("chat_id")
        if chat_id is None and is_reply:
            chat_id = req.get("chat_id")
        if not self.cfg.chat_allowed(chat_id):
            # No allowlisted destination (missing chat_id included):
            # park silently. Defaulting the notice to the owner here
            # sent a bogus "your reply could not be sent" warning
            # for an internal outbound record (live incident,
            # 2027-01-02) even though the real reply had arrived.
            self._park_delivery(path, rid, is_reply, chat_id=chat_id,
                                reason="non-allowlisted", notify=False)
            self.log(f"parked delivery to non-allowlisted chat {chat_id} ({rid})")
            return
        st = data.setdefault("_delivery", {"attempts": 0, "next_try": 0})
        if not isinstance(st, dict):
            st = data["_delivery"] = {"attempts": 0, "next_try": 0}
        if time.time() < st.get("next_try", 0):
            return

        def persist() -> None:
            # Per-part progress, persisted as each part lands so a
            # retry never re-sends a completed part.
            try:
                atomic_write(path, data)
            except OSError as e:
                self.log(f"delivery progress persist failed {rid}: {e}")

        if is_reply:
            self._begin_status_delivery(rid)
        try:
            self._deliver_payload(chat_id, data, req, state=st,
                                  persist=persist, rid=rid)
        except ValueError as e:
            partial = bool(st.get("sent_text") or st.get("sent_voice")
                           or st.get("sent_edit")
                           or st.get("sent_text_chunks")
                           or st.get("sent_attachments"))
            if str(e).startswith("attachment transient:") \
                    and st.get("transient_attempts", 0) \
                    < MAX_TRANSIENT_ATTACHMENT_ATTEMPTS:
                # File still being written / briefly missing: its own
                # bounded window (10 tries, backoff capped at 60s),
                # separate from delivery attempts.
                st["transient_attempts"] = \
                    st.get("transient_attempts", 0) + 1
                st["next_try"] = time.time() + min(
                    2 ** st["transient_attempts"], 60)
                if is_reply:
                    self._end_status_delivery(rid)
                persist()
                self.log(f"delivery retry {rid} transient attachment "
                         f"attempt {st['transient_attempts']}/"
                         f"{MAX_TRANSIENT_ATTACHMENT_ATTEMPTS}")
                return
            # Deterministic payload problem: park with a durable
            # exactly-once notice (never silent).
            persist()
            self._park_delivery(path, rid, is_reply, chat_id=chat_id,
                                reason="invalid-payload",
                                partial=partial)
            self.log(f"parked {rid} invalid payload: "
                     f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            return
        except Exception as e:
            st["attempts"] = st.get("attempts", 0) + 1
            if st["attempts"] >= MAX_DELIVERY_ATTEMPTS:
                persist()
                self._park_delivery(
                    path, rid, is_reply, chat_id=chat_id,
                    reason="attempts-exhausted",
                    partial=bool(st.get("sent_text")
                                 or st.get("sent_voice")
                                 or st.get("sent_edit")
                                 or st.get("sent_text_chunks")
                                 or st.get("sent_attachments")))
                self.log(f"parked {rid} after {st['attempts']} attempts: "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            else:
                if is_reply:
                    self._end_status_delivery(rid)  # back to ACTIVE
                st["next_try"] = time.time() + min(2 ** st["attempts"], 300)
                atomic_write(path, data)
                self.log(f"delivery retry {rid} attempt {st['attempts']}: "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            return
        path.unlink(missing_ok=True)
        if is_reply:
            if data.get("text") and req.get("user_id") is not None:
                self.record_history(chat_id, req.get("user_id"),
                                    "assistant", data["text"])
            (self.queue.dir / "edits" / f"{rid}.json").unlink(
                missing_ok=True)
            self.queue.request_path(rid).unlink(missing_ok=True)
            self.queue.release_claim(rid)
            self.clear_thinking(rid)
        self.log(f"delivered {'reply' if is_reply else 'outbound'} {rid}")

    def _deliver_payload(self, chat_id: int, data: dict,
                         req: dict | None = None, state: dict | None = None,
                         persist=None, rid: str = "outbound") -> None:
        """Reply/outbound payload (all fields optional, at least one
        action required):
          text, attachments/file_path   as before
          inline_keyboard | buttons     inline buttons on the text (last
                                        chunk) or first attachment; when
                                        absent, the persistent 2x2 reply
                                        keyboard rides that message instead
                                        (a message cannot carry both)
          reaction                      IGNORED on Bale (no reactions);
                                        text/attachments still deliver
          rich: true                    send text as Bale Markdown as-is;
                                        default plain (Markdown-neutralised)
          edit_message_id               edit that message instead of
                                        sending (text and/or keyboard;
                                        [] keyboard removes buttons)
          reply_to_message_id           quote-reply target
          quote_reply: true             quote-reply the request message
        Invalid specs raise ValueError (parked, never retried)."""
        req = req or {}
        state = state if state is not None else {}
        persist = persist or (lambda: None)
        thread = data.get("message_thread_id") or req.get("message_thread_id")
        text = data.get("text")
        if text is not None and not isinstance(text, str):
            raise ValueError("text must be a string")
        markup = normalize_inline_keyboard(
            data.get("inline_keyboard", data.get("buttons")))
        if "reaction" in data:
            self.log("reaction field ignored (Bale has no reactions)")
        rich = data.get("rich") is True
        edit_id = data.get("edit_message_id")
        if edit_id is not None and (not isinstance(edit_id, int)
                                    or isinstance(edit_id, bool)):
            raise ValueError("edit_message_id must be an integer")
        attachments = data.get("attachments") or []
        if not isinstance(attachments, list) or len(attachments) > 10:
            raise ValueError("attachments must be a list of at most 10")
        if data.get("file_path"):
            attachments = [{"type": data.get("type", "document"),
                            "file_path": data["file_path"]}] + list(attachments)
        if edit_id is not None and attachments:
            raise ValueError("edit_message_id cannot combine with attachments")
        if markup is not None and not text and not attachments \
                and edit_id is None:
            raise ValueError("inline_keyboard needs text, an attachment, "
                             "or edit_message_id")
        if not text and not attachments and edit_id is None:
            if "reaction" in data:
                return  # reaction-only reply: inert success on Bale
            raise ValueError("empty delivery (no text, attachments or edit)")
        # Pre-validate EVERY attachment before sending anything, so a
        # bad attachment never leaves a half-delivered reply behind.
        validated: dict[int, Path | None] = {}
        already_sent = state.get("sent_attachments", 0)
        if already_sent:
            markup = None  # consumed by an earlier attachment
        for i, att in enumerate(attachments):
            if i < already_sent:
                continue  # already delivered on a previous attempt
            if not isinstance(att, dict):
                raise ValueError("attachment must be an object")
            if att.get("file_id"):
                # file_id re-sends a file already on Bale's servers:
                # no local file is read, so outbox/size checks cannot
                # apply (Bale enforces its own limits). Still bound
                # the shape: known type, sane id, capped caption.
                fid = att["file_id"]
                if not isinstance(fid, str) or not 1 <= len(fid) <= 512 \
                        or any(c.isspace() for c in fid):
                    raise ValueError("attachment blocked: bad file_id")
                if att.get("type", "document") not in (
                        "photo", "voice", "video", "audio", "document",
                        "animation", "sticker"):
                    raise ValueError("attachment blocked: bad file_id type")
                validated[i] = None
            else:
                p, err = self.validate_attachment(
                    att.get("file_path") or att.get("path"))
                if err:
                    raise ValueError(f"attachment {err}" if err.startswith("transient:") else f"attachment blocked: {err}")
                validated[i] = p
        if edit_id is None and markup is None:
            # Final reply with no worker inline keyboard: restore/keep
            # the persistent reply buttons on the text (last chunk),
            # voice note, or first attachment, whichever sends first.
            markup = REPLY_BUTTONS

        def send_reply_text() -> None:
            reply_to = data.get("reply_to_message_id") or (
                req.get("message_id") if data.get("quote_reply") else None)

            def on_chunk(n):
                state["sent_text_chunks"] = n
                persist()

            # Logical delivery ledger: one stable key per reply.
            # The Worker claim is the one-winner ledger; definitive
            # not-sent (4xx/429) releases it, ambiguous outcomes stay
            # locked under the same key and are never resent with a
            # fresh key (that could duplicate an accepted reply).
            _ledger = state.setdefault("delivery_ledger", {})
            _ledger["text"] = {"state": "sending",
                               "key": f"deliver-{rid}-text",
                               "updated_at": time.time()}
            persist()
            if not self.send_text(
                    chat_id, text, thread, reply_to,
                    reply_markup=markup or None, rich=rich,
                    start_chunk=state.get("sent_text_chunks", 0),
                    on_chunk=on_chunk,
                    idempotency_key=f"deliver-{rid}-text"):
                raise RuntimeError("sendMessage failed")
            state["sent_text"] = True
            state.setdefault("delivery_ledger", {})["text"] = {
                "state": "sent", "key": f"deliver-{rid}-text",
                "updated_at": time.time()}
            persist()

        if edit_id is not None:
            if not state.get("sent_edit"):
                self._deliver_edit(chat_id, edit_id, text, markup, rich=rich)
                state["sent_edit"] = True
                persist()
        elif text and (state.get("sent_text") or state.get("sent_voice")):
            markup = None  # consumed on a previous attempt
        elif text and wants_voice_reply(req, data,
                                        self.cfg.voice_reply_to_voice) \
                and not any(a.get("type") == "voice"
                            for a in attachments if isinstance(a, dict)):
            if len(text) > VOICE_TEXT_CAP:
                # Long reply: short spoken intro, then the full text.
                intro = voice_intro(text)
                if self._deliver_voice(chat_id, intro, thread, req, None, rid=rid):
                    state["sent_voice"] = True
                    persist()
                send_reply_text()
                markup = None
            elif self._deliver_voice(chat_id, text, thread, req, markup, rid=rid):
                state["sent_voice"] = True
                persist()
                markup = None  # consumed by the voice message
            else:  # TTS/send failed: honest text fallback
                send_reply_text()
                markup = None
        elif text:
            send_reply_text()
            markup = None  # consumed by the text message
        for i, att in enumerate(attachments):
            if i < already_sent:
                continue  # delivered on a previous attempt; never resend
            if att.get("file_id"):
                method = {"photo": "sendPhoto", "voice": "sendVoice",
                          "video": "sendVideo", "audio": "sendAudio"}.get(
                              att.get("type"), "sendDocument")
                field = att.get("type") if att.get("type") in (
                    "photo", "voice", "video", "audio") else "document"
                payload = {"chat_id": chat_id, field: att["file_id"]}
                if att.get("caption"):
                    cap = truncate_caption(att["caption"])
                    payload["caption"] = cap if rich else escape_bale_markdown(cap)
                if markup is not None:
                    payload["reply_markup"] = markup
                    markup = None
                try:
                    r = self.client.call(
                        method, payload, timeout=30,
                        idempotency_key=f"deliver-{rid}-att-{i}")
                except TypeError:
                    r = self.client.call(method, payload, timeout=30)
            else:
                p = validated[i]
                kwargs = {"idempotency_key": f"deliver-{rid}-att-{i}"}
                if markup is not None:
                    kwargs["reply_markup"] = markup
                    markup = None
                try:
                    r = self.client.send_file(
                        chat_id, att.get("type", "document"), p,
                        caption=truncate_caption(att.get("caption")),
                        thread=thread, rich=rich, **kwargs)
                except TypeError:
                    kwargs.pop("idempotency_key", None)
                    r = self.client.send_file(
                        chat_id, att.get("type", "document"), p,
                        caption=truncate_caption(att.get("caption")),
                        thread=thread, rich=rich, **kwargs)
            if not r.get("ok"):
                raise RuntimeError(f"attachment send failed: {r.get('description')}")
            state["sent_attachments"] = i + 1
            persist()

    def _deliver_voice(self, chat_id, text, thread, req, markup, rid=None) -> bool:
        """Speak the reply as a voice note. False -> caller sends text."""
        rid = rid or req.get("id") or "outbound"
        dest = self.cfg.attachment_path / f"voice-{rid}.ogg"
        res = synthesize(text, dest, preset=self.voice_prefs.get(req.get("user_id")))
        if not res.ok:
            self.log(f"voice reply TTS unavailable ({res.backend}: "
                     f"{res.detail}); sending text")
            return False
        # Inline markup wins when present; otherwise the voice note
        # carries the persistent reply keyboard (also for /voice samples).
        kwargs = {"reply_markup": markup if markup is not None
                  else REPLY_BUTTONS,
                  "idempotency_key": f"deliver-{rid}-voice"}
        try:
            r = self.client.send_file(chat_id, "voice", res.path,
                                      thread=thread, **kwargs)
        except TypeError:
            kwargs.pop("idempotency_key", None)
            r = self.client.send_file(chat_id, "voice", res.path,
                                      thread=thread, **kwargs)
        dest.unlink(missing_ok=True)
        if not r.get("ok"):
            self.log(f"sendVoice failed: {r.get('description')}; "
                     "sending text")
            return False
        self.log(f"voice reply sent via {res.backend}")
        return True

    def _deliver_edit(self, chat_id: int, edit_id: int, text, markup,
                      rich: bool = False) -> None:
        if text:
            if self.cfg.rich_rtl:
                text = rtl_wrap(text)
            r = self.client.edit_message_text(chat_id, edit_id, text,
                                              reply_markup=markup, rich=rich)
        elif markup is not None:
            r = self.client.edit_message_reply_markup(chat_id, edit_id, markup)
        else:
            raise ValueError("edit_message_id needs text or inline_keyboard")
        if not r.get("ok") and "not modified" not in \
                str(r.get("description", "")).lower():
            raise RuntimeError(f"edit failed: {r.get('description')}")

    # -- relay inbound -----------------------------------------------------
    def handle_relay_row(self, row: dict) -> bool:
        """One pushed cloud row. True = ack (payload deleted in D1);
        False = leave pending for redelivery. Ack only after
        handle_update returns, i.e. after durable local queueing /
        command answer, mirroring the sleep drain contract. Dedupe
        is the persisted seen set + drained ids + deterministic
        request ids, so at-least-once push never double-answers."""
        update = row.get("update")
        uid = update.get("update_id") if isinstance(update, dict) else None
        if not isinstance(update, dict) or not isinstance(uid, int) \
                or isinstance(uid, bool):
            self.log(f"relay: dropping malformed row id={row.get('id')}")
            return True  # can never be handled; do not wedge the queue
        state = self.queue.load_state()
        seen = [u for u in state["seen_update_ids"]
                if isinstance(u, int) and not isinstance(u, bool)]
        if uid in seen or (self._sleep_drained is not None
                           and uid in self._sleep_drained):
            return True  # redelivery: already handled, ack away
        try:
            self.handle_update(
                update, status_message_id=row.get("status_message_id"))
        except Exception as e:
            n = self._relay_failures.get(uid, 0) + 1
            self._relay_failures[uid] = n
            self.log(f"relay handle error update={uid} failure {n}: "
                     f"{scrub(str(e), self.cfg.bot_token)[:200]}")
            if n < 3:
                return False  # redelivered on reconnect/pull
            self.log(f"relay poison update {uid} acked after 3 failures")
        self._relay_failures.pop(uid, None)
        seen.append(uid)
        offset = state["offset"] if isinstance(
            state["offset"], int) else 0
        self.queue.save_state(max(offset, uid + 1), seen[-2000:])
        if self._sleep_drained is not None:
            self._sleep_drained.add_many([uid])
        self._last_poll_ok = time.time()
        return True

    def _start_background_threads(self) -> None:
        threading.Thread(target=self._reply_loop, daemon=True).start()
        threading.Thread(target=self._typing_loop, daemon=True).start()
        threading.Thread(target=self._status_loop, daemon=True).start()
        if self.cfg.usage_refresh_seconds:
            threading.Thread(target=self._usage_loop, daemon=True).start()

    def _flush_batches_on_stop(self) -> None:
        with self._batch_lock:
            pending_batches = list(self._batches.values())
            self._batches.clear()
        for batch in pending_batches:
            if batch.get("timer"):
                batch["timer"].cancel()
            try:
                self._flush_batch_data(batch)
            except Exception as e:
                self.log(f"batch flush on stop failed (kept on disk): "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")

    def _run_relay(self) -> int:
        """Relay main loop: no getUpdates, no direct Bale connection.
        The WebSocket thread pushes rows; this loop only keeps the
        local heartbeat file fresh and waits for the stop signal."""
        self.recover_batches()
        self.sweep_thinking()
        self.sweep_parked()
        self._resume_media()
        self._start_background_threads()
        if self._sleep_thread is not None:
            # Heartbeat only (awake lease + usage sync); delivery is
            # the WebSocket push, never queue polling.
            self._sleep_thread.start()
        self._relay_thread = RelaySyncThread(
            self.cfg, self.handle_relay_row, log=self.log)
        self._relay_thread.start()
        self.log("daemon start relay mode "
                 f"(worker {self.cfg.sleep_worker_url})")
        while not self._stop.is_set():
            self.heartbeat()
            self._stop.wait(5)
        self._flush_batches_on_stop()
        if self._relay_thread is not None:
            self._relay_thread.stop()
        if self._sleep_thread is not None:
            self._sleep_thread.stop()
        self.log("daemon stopping (signal)")
        return 0

    def _reply_loop(self) -> None:
        # The thread must never die: guard the whole iteration, not
        # just each file (pending_* scans race deletions).
        while not self._stop.wait(0.5):
            try:
                self.sweep_parked()
                for path in self.queue.pending_replies():
                    try:
                        self.deliver_file(path, is_reply=True)
                    except Exception as e:
                        self.log(f"reply loop error {path.name}: "
                                 f"{scrub(str(e), self.cfg.bot_token)[:160]}")
                for path in self.queue.pending_outbound():
                    try:
                        self.deliver_file(path, is_reply=False)
                    except Exception as e:
                        self.log(f"outbound loop error {path.name}: "
                                 f"{scrub(str(e), self.cfg.bot_token)[:160]}")
            except Exception as e:
                self.log(f"reply loop error: "
                         f"{scrub(str(e), self.cfg.bot_token)[:160]}")

    # -- main loop -------------------------------------------------------------
    def run(self) -> int:
        lock_f = open(self.base / "daemon.instance.lock", "w")
        try:
            fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.log("another daemon instance running in this directory; exiting")
            return 0
        (self.base / "daemon.pid").write_text(str(os.getpid()), encoding="utf-8")
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, lambda *_: self._stop.set())

        if self.cfg.sleep_wake_enabled:
            # Reclaim polling BEFORE the first getUpdates: while the
            # sleep webhook is armed Bale will not serve getUpdates,
            # so the heartbeat (worker deletes the webhook) must land
            # first. The sync thread itself starts later, after the
            # startup sweeps, and its first tick drains the cloud queue.
            self._sleep_thread = SleepSyncThread(
                self.cfg, self.handle_update, log=self.log,
                unanswered_claimed=lambda: self.queue.active_claims(
                    self.cfg.claim_lease_seconds),
                last_usage=self.last_usage_payload,
                shared_bubbles=self.shared_bubbles_payload,
                drained=self._sleep_drained,
                relay=self.cfg.relay_enabled,
                drain_enabled=not self.cfg.relay_enabled)
            self._startup_hb = {}
            for attempt in range(3):
                try:
                    hb = self._sleep_thread.client.heartbeat(
                        self.queue.active_claims(
                            self.cfg.claim_lease_seconds),
                        last_usage=self.last_usage_payload(),
                        shared_bubbles=self.shared_bubbles_payload(),
                        relay=self.cfg.relay_enabled,
                        arm_webhook=self.cfg.relay_enabled)
                    self._startup_hb = hb if isinstance(hb, dict) else {}
                    self.log("sleep heartbeat on startup: "
                             f"reclaim={hb.get('reclaim')} "
                             f"arm={hb.get('arm')} "
                             f"relay={hb.get('relay')} "
                             f"pending={hb.get('pending')}")
                    break
                except Exception as e:
                    if attempt == 2:
                        self.log("sleep startup heartbeat failed (webhook "
                                 f"may still be armed): {scrub(str(e))[:160]}")
                    else:
                        self._stop.wait(2)

        me = self.client.call("getMe", {}, timeout=15, retries=1)
        if me.get("ok"):
            self.log(f"bot identity ok: @{(me.get('result') or {}).get('username')}")
        elif me.get("error_code") in (401, 404):
            where = ("the BOT_TOKEN Cloudflare Secret"
                     if self.cfg.relay_enabled
                     else "the vault marker/config")
            raise SystemExit("FATAL: Bale rejected the bot token (getMe "
                             f"{me.get('error_code')}). Check {where}.")
        else:
            self.log(f"getMe inconclusive: {me.get('description')}; continuing")
        if self.cfg.bot_commands:
            self.client.call("setMyCommands",
                             {"commands": self.cfg.bot_commands},
                             timeout=15, retries=0)

        if self.cfg.relay_enabled:
            return self._run_relay()

        state = self.queue.load_state()
        offset = state["offset"]
        seen_ids = [u for u in state["seen_update_ids"]
                    if isinstance(u, int) and not isinstance(u, bool)]
        seen_deque: deque[int] = deque(seen_ids[-2000:], maxlen=2000)
        seen: set[int] = set(seen_deque)
        if not isinstance(offset, int) or isinstance(offset, bool):
            # First run: skip backlog. A failed probe must NEVER fall
            # back to offset 0 (that would replay up to 2000 old
            # updates); retry, then exit loudly.
            offset = None
            for attempt in range(3):
                r = self.client.call("getUpdates",
                                     {"offset": -1, "timeout": 0},
                                     timeout=15, retries=0)
                result = r.get("result") if isinstance(r, dict) else None
                if r.get("ok") and isinstance(result, list):
                    last = result[-1].get("update_id") if result else None
                    if not result:
                        offset = 0
                    elif isinstance(last, int) \
                            and not isinstance(last, bool):
                        offset = last + 1
                    if offset is not None:
                        break
                self.log(f"initial offset probe failed "
                         f"(attempt {attempt + 1}/3): "
                         f"{r.get('description') if isinstance(r, dict) else r}")
                if attempt < 2:
                    self._stop.wait(2)
            if offset is None:
                raise SystemExit(
                    "FATAL: initial getUpdates offset probe failed; "
                    "refusing to start at offset 0 and replay backlog.")
            self.queue.save_state(offset, list(seen_deque))
            self.log(f"new state, backlog skipped offset={offset}")
        # Updates the sleep webhook already handled (queued or local
        # commands like /ping) can be redelivered to getUpdates after
        # wake-up, because polling offset never acked them. Advance
        # past them so nothing is answered twice.
        last_handled = (getattr(self, "_startup_hb", {}) or {}).get(
            "last_handled_update_id")
        if (isinstance(last_handled, int)
                and not isinstance(last_handled, bool)
                and offset <= last_handled):
            offset = last_handled + 1
            self.queue.save_state(offset, list(seen_deque))
            self.log(f"offset advanced past sleep-webhook updates: {offset}")

        self.recover_batches()
        self.sweep_thinking()
        self.sweep_parked()
        self._resume_media()
        self._start_background_threads()
        if self.cfg.sleep_wake_enabled and self._sleep_thread is not None:
            # First tick drains the sleep queue into the local queue.
            self._sleep_thread.start()
            self.log("sleep wake-up sync enabled "
                     f"(worker {self.cfg.sleep_worker_url})")
        self.log(f"daemon start offset={offset}")
        failures: dict[int, int] = {}
        while not self._stop.is_set():
            self.heartbeat()
            r = self.client.call(
                "getUpdates",
                {"offset": offset, "limit": 100,
                 "timeout": self.cfg.poll_timeout_seconds},
                timeout=self.cfg.poll_timeout_seconds + 10, retries=0)
            if not isinstance(r, dict) or not r.get("ok"):
                desc = r.get("description") if isinstance(r, dict) else r
                code = r.get("error_code") if isinstance(r, dict) else None
                if code == 409:
                    self.log("getUpdates 409 Conflict: another process polls "
                             "with the SAME bot token, or the sleep webhook "
                             "is still armed. Retrying in 30s.")
                    if self._sleep_thread is not None:
                        # Webhook-vs-polling transition: ask the worker
                        # to delete the webhook, then keep polling.
                        try:
                            self._sleep_thread.client.webhook_off()
                            self.log("sleep webhook deleted after 409; "
                                     "polling reclaimed")
                        except Exception as e:
                            self.log("sleep webhook-off after 409 failed: "
                                     f"{scrub(str(e))[:160]}")
                    self._stop.wait(30)
                    continue
                params = r.get("parameters") if isinstance(r, dict) else None
                retry_after = params.get("retry_after") \
                    if isinstance(params, dict) else None
                if not isinstance(retry_after, (int, float)) \
                        or isinstance(retry_after, bool):
                    retry_after = 0
                wait = min(max(2, retry_after + 1), 60)
                self.log(f"getUpdates error {desc}; wait {wait}s")
                self._stop.wait(wait)
                continue
            result = r.get("result")
            if not isinstance(result, list):
                self.log(f"getUpdates malformed result "
                         f"{type(result).__name__}; wait 2s")
                self._stop.wait(2)
                continue
            offset_before = offset
            for upd in result:
                if not isinstance(upd, dict):
                    self.log("ignored non-object update")
                    continue
                uid = upd.get("update_id")
                if not isinstance(uid, int) or isinstance(uid, bool):
                    # Cannot ack what we cannot identify; later updates
                    # in the batch still advance the offset past it.
                    self.log(f"ignored update with non-int "
                             f"update_id={uid!r}")
                    continue
                if uid in seen or (self._sleep_drained is not None
                                   and uid in self._sleep_drained):
                    offset = max(offset, uid + 1)
                    continue  # redelivery: already handled, never twice
                try:
                    self.handle_update(upd)
                except Exception as e:
                    n = failures.get(uid, 0) + 1
                    failures[uid] = n
                    self.log(f"handle error update={uid} failure {n}: "
                             f"{scrub(str(e), self.cfg.bot_token)[:200]}")
                    if n < 3:
                        self._stop.wait(1)
                        break  # do not ack; Bale redelivers
                    self.log(f"poison update {uid} acked after 3 failures")
                failures.pop(uid, None)
                if len(seen_deque) == seen_deque.maxlen:
                    seen.discard(seen_deque[0])
                seen_deque.append(uid)
                seen.add(uid)
                offset = max(offset, uid + 1)
                self.queue.save_state(offset, list(seen_deque))
            # Heartbeat age for /ping is measured from the PREVIOUS
            # poll completion: only stamp after this batch is handled,
            # so a ping inside the batch never reports age ~0.
            self._last_poll_ok = time.time()
            if result and offset == offset_before:
                # Nothing ackable (e.g. only malformed updates): back
                # off instead of busy-looping on the same batch.
                self._stop.wait(5)
        # Graceful stop: flush any buffered batch now instead of
        # leaving it for startup recovery.
        self._flush_batches_on_stop()
        if self._sleep_thread is not None:
            self._sleep_thread.stop()
        self.log("daemon stopping (signal)")
        return 0


def main() -> int:
    cfg = load_config()
    try:
        cfg_path = cfg.base_dir / "config.json"
        if cfg_path.exists():
            os.chmod(cfg_path, 0o600)  # may contain the bot token
    except OSError:
        pass
    return Daemon(cfg).run()


if __name__ == "__main__":
    raise SystemExit(main())
