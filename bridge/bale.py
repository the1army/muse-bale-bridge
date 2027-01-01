"""Bale Bot API client with first-class credential-surrogate support.

The token slot may hold a raw bot token or a Muse credential surrogate
(``hsurr:...``). The runtime substitutes the surrogate when the request
leaves the machine, but only if it appears as one clean URL path segment:
quote it, build the URL, then unquote the whole URL so the surrogate is
not percent-escaped. That is the exact method the live v1 bridge proved
out; here it is the only code path, not a patch.

Retries: exponential backoff with jitter on network errors, 5xx and 429
(honouring ``retry_after``). 409 Conflict (another poller) is returned to
the caller immediately so the daemon can log and wait, not hammer.
"""
from __future__ import annotations

import json
import mimetypes
import random
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from .textutil import (escape_bale_markdown, split_text, truncate_caption,
                       utf16_len)

API_BASE = "https://tapi.bale.ai"
MAX_RESPONSE_BYTES = 10 * 1024 * 1024


def build_url(token: str, method: str) -> str:
    """Bot API URL with the token as a single path segment.

    Works identically for raw tokens and hsurr: surrogates."""
    # Raw segment on purpose: percent-encoding breaks Secure Vault
    # surrogate substitution. Reject anything that could escape the
    # single path segment instead.
    if not token or any(c in token for c in "/?# \t\r\n"):
        raise ValueError("invalid bot token segment")
    return f"{API_BASE}/bot{token}/{method}"


def build_file_url(token: str, file_path: str) -> str:
    """Download URL: token segment raw (surrogate substitution), file
    path segments quoted; traversal/absolute paths rejected."""
    if not isinstance(file_path, str) or not file_path.strip():
        raise ValueError("empty file_path")
    if file_path.startswith(("/", "\\")) or "\\" in file_path:
        raise ValueError("file_path must be a relative Bale path")
    segments = file_path.split("/")
    if any(seg in ("", ".", "..") for seg in segments):
        raise ValueError("file_path contains an unsafe segment")
    quoted = "/".join(urllib.parse.quote(seg, safe="-._~") for seg in segments)
    return f"{API_BASE}/file/bot{token}/{quoted}"


def scrub(text, token: str = "") -> str:
    """Remove token/secret-shaped strings from anything loggable."""
    t = str(text)
    if token:
        t = t.replace(token, "<redacted>").replace(f"bot{token}", "bot<redacted>")
    t = re.sub(r"bot\d{5,}:[\w-]{20,}", "bot<redacted>", t)
    t = re.sub(r"hsurr:[\w:.-]+", "<redacted>", t)
    t = re.sub(r"(?i)(authorization\s*[:=]\s*bearer\s+)\S+", r"\1<redacted>", t)
    t = re.sub(r"(?i)\b(token|api[_-]?key|password|passwd|secret)\b(\s*[:=]\s*|\s+)\S+",
               r"\1\2<redacted>", t)
    t = re.sub(r"(https?://)[^/@\s:]+:[^/@\s]+@", r"\1<redacted>@", t)
    # Sleep-worker webhook URL carries its secret as the last path
    # segment (Bale setWebhook has no secret header): never log it.
    t = re.sub(r"(/webhook/)[^/\s\"']+", r"\1<redacted>", t)
    return t



class BaleClient:
    def __init__(self, token: str, *, max_retries: int = 4,
                 backoff_base: float = 1.0, sleep=time.sleep,
                 opener=None, log=lambda msg: None,
                 max_upload_bytes: int = 20 * 1024 * 1024,
                 download_retry_seconds: int = 1800):
        self.token = token
        self._surrogate_cache: tuple[float, str] | None = None
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self._sleep = sleep
        self._opener = opener or urllib.request.urlopen
        self._log = log
        self.max_upload_bytes = max_upload_bytes
        self.download_retry_seconds = int(download_retry_seconds or 0)

    def _current_token(self) -> str:
        """Resolve a fresh Muse surrogate per call (60s cache).

        Local install adaptation: config holds the marker
        ``hsurr:custom.bale-bridge``; the real surrogate is short-lived, so
        it is fetched from authd through dynamic_credentials instead of
        being stored. Raw tokens and plain surrogates pass through."""
        if not self.token.startswith("hsurr:custom."):
            return self.token
        now = time.time()
        if self._surrogate_cache and now - self._surrogate_cache[0] < 60:
            return self._surrogate_cache[1]
        import sys
        _bin = "/opt/muse/skills/custom-connector-setup/bin"
        if _bin not in sys.path:
            sys.path.insert(0, _bin)
        from dynamic_credentials import dynamic_credential_entry
        surrogate = dynamic_credential_entry(self.token[len("hsurr:"):])["surrogate"]
        self._surrogate_cache = (now, surrogate)
        return surrogate

    # -- transport ------------------------------------------------------
    def _once(self, method: str, payload: dict | None, timeout: float,
              multipart: tuple[bytes, str] | None) -> dict:
        try:
            url = build_url(self._current_token(), method)
        except Exception as e:
            return {"ok": False, "network_error": True,
                    "description": scrub(f"credential: {e}", self.token)[:200]}
        if multipart:
            data, ctype = multipart
            req = urllib.request.Request(url, data=data,
                                         headers={"Content-Type": ctype})
        else:
            req = urllib.request.Request(
                url, data=json.dumps(payload or {}).encode(),
                headers={"Content-Type": "application/json"})
        try:
            with self._opener(req, timeout=timeout) as r:
                body = r.read(MAX_RESPONSE_BYTES + 1)
            if len(body) > MAX_RESPONSE_BYTES:
                return {"ok": False, "description": "bale response too large",
                        "network_error": True}
            out = json.loads(body.decode())
            if not isinstance(out, dict):
                return {"ok": False, "network_error": True,
                        "description": "invalid bale response (not an object)"}
            return out
        except urllib.error.HTTPError as e:
            try:
                out = json.loads(e.read(MAX_RESPONSE_BYTES + 1).decode())
                if isinstance(out, dict):
                    out.setdefault("error_code", e.code)
                    if out.get("description"):
                        out["description"] = scrub(out["description"], self.token)[:300]
                    return out
            except Exception:
                pass
            return {"ok": False, "description": f"HTTP {e.code}", "error_code": e.code}
        except Exception as e:  # network, timeout, bad JSON...
            return {"ok": False, "description": scrub(str(e), self.token)[:200],
                    "network_error": True}

    def call(self, method: str, payload: dict | None = None, *,
             timeout: float = 35, multipart=None, retries: int | None = None,
             retry_only_429: bool = False) -> dict:
        """Call the Bot API with bounded retries. Never raises for API or
        network failures; returns the Bale-shaped dict."""
        attempts = self.max_retries if retries is None else retries
        result: dict = {"ok": False, "description": "not attempted"}
        for i in range(attempts + 1):
            try:
                result = self._once(method, payload, timeout, multipart)
            except Exception as e:  # contract: never raises
                result = {"ok": False, "network_error": True,
                          "description": scrub(str(e), self.token)[:200]}
            if not isinstance(result, dict):
                result = {"ok": False, "network_error": True,
                          "description": "invalid bale response"}
            if result.get("ok"):
                return result
            code = result.get("error_code")
            if code == 409:
                return result  # another poller: caller decides the wait
            if retry_only_429:
                # Non-idempotent send: only a definitive 429 rejection
                # (nothing was delivered) may be retried.
                retryable = code == 429
            else:
                retryable = (result.get("network_error") or code == 429
                             or (isinstance(code, int) and code >= 500))
            if not retryable or i >= attempts:
                return result
            retry_after = (result.get("parameters") or {}).get("retry_after")
            if isinstance(retry_after, (int, float)) and retry_after > 0:
                wait = min(float(retry_after) + 0.5, 120.0)
            else:
                wait = min(self.backoff_base * (2 ** i), 60.0)
                wait += random.uniform(0, wait * 0.25)  # jitter
            self._log(f"api {method} retry {i + 1}/{attempts} in {wait:.1f}s: "
                      f"{result.get('description')}")
            self._sleep(wait)
        return result

    # -- convenience ----------------------------------------------------
    def send_message(self, chat_id: int, text: str, *, thread=None,
                     reply_to=None, reply_markup=None,
                     rich: bool = False, idempotency_key=None) -> dict:
        """Bale sendMessage: chat_id/text/reply_to_message_id/reply_markup.
        No parse_mode is documented; plain text is Markdown-neutralised
        unless rich=True (worker explicitly wants Bale Markdown).
        ``thread`` is accepted for contract compatibility and not sent:
        Bale documents no message_thread_id on send."""
        chunks = split_text(text, limit=4096)
        result: dict = {"ok": False, "description": "not attempted"}
        for i, chunk in enumerate(chunks):
            payload: dict = {"chat_id": chat_id,
                             "text": chunk if rich
                             else escape_bale_markdown(chunk)}
            if reply_to and i == 0:
                payload["reply_to_message_id"] = reply_to
            if reply_markup is not None and i == len(chunks) - 1:
                payload["reply_markup"] = reply_markup
            result = self.call("sendMessage", payload, timeout=20,
                               retry_only_429=True)
            if not result.get("ok"):
                if i:
                    result = {**result, "partial": True,
                              "chunks_sent": i}
                return result
        return result

    def answer_callback_query(self, callback_query_id: str, *,
                              text: str | None = None,
                              show_alert: bool = False) -> dict:
        payload: dict = {"callback_query_id": callback_query_id}
        if text:
            payload["text"] = text[:200]
            payload["show_alert"] = bool(show_alert)
        elif show_alert:
            # Alert with no text is meaningless to Bale; send a blank
            # alert text rather than silently dropping the flag.
            payload["text"] = " "
            payload["show_alert"] = True
        return self.call("answerCallbackQuery", payload, timeout=10, retries=0)

    def set_message_reaction(self, chat_id: int, message_id: int,
                             reaction: list, *, is_big: bool = False) -> dict:
        """Bale has no setMessageReaction: inert no-op, never calls API."""
        return {"ok": True, "result": True, "inert": "bale-no-reactions"}

    def edit_message_text(self, chat_id: int, message_id: int, text: str,
                          *, reply_markup=None, rich: bool = False) -> dict:
        body = text if rich else escape_bale_markdown(text)
        if utf16_len(body) > 4096:
            body = split_text(body, limit=4096)[0]
        payload: dict = {"chat_id": chat_id, "message_id": message_id,
                         "text": body}
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        return self.call("editMessageText", payload, timeout=20)

    def edit_message_reply_markup(self, chat_id: int, message_id: int,
                                  reply_markup=None) -> dict:
        """reply_markup=None/empty removes the inline keyboard."""
        return self.call("editMessageReplyMarkup",
                         {"chat_id": chat_id, "message_id": message_id,
                          "reply_markup": reply_markup
                          or {"inline_keyboard": []}},
                         timeout=10, retries=0)

    def send_chat_action(self, chat_id: int, action: str = "typing",
                         thread=None) -> dict:
        payload: dict = {"chat_id": chat_id, "action": action}
        return self.call("sendChatAction", payload, timeout=10, retries=0)

    def send_file(self, chat_id: int, kind: str, path: Path, *,
                  caption: str | None = None, thread=None,
                  reply_markup=None, rich: bool = False,
                  idempotency_key=None) -> dict:
        """kind: photo | voice | audio | video | document | animation."""
        method = {"photo": "sendPhoto", "voice": "sendVoice",
                  "audio": "sendAudio", "video": "sendVideo",
                  "animation": "sendAnimation"}.get(kind, "sendDocument")
        field = kind if kind in ("photo", "voice", "audio", "video",
                                 "animation") else "document"
        try:
            size = path.stat().st_size
        except OSError as e:
            return {"ok": False, "error_code": 400,
                    "description": f"cannot read file: {e}"}
        if size > self.max_upload_bytes:
            return {"ok": False, "error_code": 413,
                    "description": f"file too large ({size} bytes, "
                                   f"max {self.max_upload_bytes})"}
        boundary = "----bridge" + uuid.uuid4().hex
        parts: list[bytes] = []

        def add(name: str, value) -> None:
            parts.append(f"--{boundary}\r\nContent-Disposition: form-data; "
                         f'name="{name}"\r\n\r\n{value}\r\n'.encode())

        add("chat_id", chat_id)
        if caption:
            cap = truncate_caption(caption)
            add("caption", cap if rich else escape_bale_markdown(cap))
        if reply_markup is not None:
            add("reply_markup", json.dumps(reply_markup))
        mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        safe_name = re.sub(r'["\r\n\\/\x00-\x1f]', "_", path.name) or "file"
        parts.append(
            f"--{boundary}\r\nContent-Disposition: form-data; "
            f'name="{field}"; filename="{safe_name}"\r\n'
            f"Content-Type: {mime}\r\n\r\n".encode()
            + path.read_bytes() + b"\r\n")
        parts.append(f"--{boundary}--\r\n".encode())
        return self.call(method, None, timeout=120, retry_only_429=True,
                         multipart=(b"".join(parts),
                                    f"multipart/form-data; boundary={boundary}"))

    def set_profile_photo(self, path: Path) -> dict:
        """setMyProfilePhoto (Bale docs): multipart with a photo
        field {"type":"static","photo":"attach://avatar"} and the
        JPEG uploaded under the name "avatar"."""
        try:
            size = path.stat().st_size
        except OSError as e:
            return {"ok": False, "error_code": 400,
                    "description": f"cannot read file: {e}"}
        if size > self.max_upload_bytes:
            return {"ok": False, "error_code": 413,
                    "description": f"file too large ({size} bytes, "
                                   f"max {self.max_upload_bytes})"}
        boundary = "----bridge" + uuid.uuid4().hex
        mime = mimetypes.guess_type(path.name)[0] or "image/jpeg"
        safe_name = re.sub(r'["\r\n\\/\x00-\x1f]', "_", path.name) \
            or "avatar.jpg"
        photo = json.dumps({"type": "static",
                            "photo": "attach://avatar"})
        body = (
            f"--{boundary}\r\nContent-Disposition: form-data; "
            f'name="photo"\r\n\r\n{photo}\r\n'.encode()
            + f"--{boundary}\r\nContent-Disposition: form-data; "
              f'name="avatar"; filename="{safe_name}"\r\n'
              f"Content-Type: {mime}\r\n\r\n".encode()
            + path.read_bytes() + b"\r\n"
            + f"--{boundary}--\r\n".encode())
        return self.call("setMyProfilePhoto", None, timeout=120,
                         retry_only_429=True,
                         multipart=(body, "multipart/form-data; "
                                    f"boundary={boundary}"))

    def download_file(self, file_id: str, dest: Path, max_bytes: int,
                      progress=None, should_continue=None) -> dict:
        """getFile + bounded download, streamed to disk.

        A cut/truncated transfer is retried whole with backoff for
        up to ``download_retry_seconds`` (default 30 minutes) in the
        daemon -- no worker/token involved. ``progress(attempt,
        wait_seconds)`` reports retries; ``should_continue()``
        returning False (owner cancel) stops between attempts. The
        received size must match getFile's file_size (or the
        Content-Length when file_size is absent); a partial file
        never lands. Returns {ok, path|description}."""
        window = max(0, int(getattr(self, "download_retry_seconds", 0)
                            or 0))
        deadline = time.monotonic() + window
        attempt = 0
        last: dict = {"ok": False, "description": "not attempted"}
        while True:
            attempt += 1
            last, retryable = self._download_file_once(
                file_id, dest, max_bytes)
            if last.get("ok") or not retryable:
                return last
            if should_continue is not None and not should_continue():
                return {**last, "cancelled": True}
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return last
            wait = min(5.0 * (2 ** min(attempt - 1, 4)), 60.0)
            wait += random.uniform(0, wait * 0.25)
            wait = min(wait, remaining)
            self._log(f"download attempt {attempt} failed "
                      f"({last.get('description')}); "
                      f"retrying in {wait:.0f}s")
            if progress is not None:
                try:
                    progress(attempt + 1, wait)
                except Exception:
                    pass
            self._sleep(wait)
            if should_continue is not None and not should_continue():
                return {**last, "cancelled": True}

    def _download_file_once(self, file_id: str, dest: Path,
                            max_bytes: int):
        """One attempt. Returns (result, retryable)."""
        info = self.call("getFile", {"file_id": file_id}, timeout=20)
        if not info.get("ok"):
            desc = info.get("description", "getFile failed")
            code = info.get("error_code")
            retryable = bool(info.get("network_error")) or code == 429 \
                or (isinstance(code, int) and code >= 500)
            return {"ok": False, "description": desc}, retryable
        result = info.get("result") or {}
        size = result.get("file_size") or 0
        if size and size > max_bytes:
            return {"ok": False,
                    "description": f"file too large ({size} bytes)"}, False
        file_path = result.get("file_path")
        if not isinstance(file_path, str) or not file_path.strip():
            return {"ok": False,
                    "description": "getFile returned no file_path"}, False
        try:
            url = build_file_url(self._current_token(), file_path)
        except Exception as e:
            return {"ok": False,
                    "description": scrub(str(e), self.token)[:200]}, False
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.{uuid.uuid4().hex[:8]}.tmp")
        try:
            written = 0
            with self._opener(urllib.request.Request(url),
                              timeout=180) as r:
                declared = None
                headers = getattr(r, "headers", None)
                if headers is not None:
                    raw_len = headers.get("Content-Length")
                    if raw_len and str(raw_len).isdigit():
                        declared = int(raw_len)
                expected = size or declared
                with open(tmp, "wb") as f:
                    while True:
                        chunk = r.read(256 * 1024)
                        if not chunk:
                            break
                        written += len(chunk)
                        if written > max_bytes:
                            return {"ok": False,
                                    "description": "file too large "
                                                   "(downloaded)"}, False
                        f.write(chunk)
                    f.flush()
                    import os as _os
                    _os.fsync(f.fileno())
            if expected and written != expected:
                return {"ok": False,
                        "description": "download truncated "
                                       f"({written}/{expected} bytes)"}, True
            tmp.replace(dest)
            return {"ok": True, "path": str(dest),
                    "bytes": written}, False
        except Exception as e:
            return {"ok": False,
                    "description": scrub(
                        f"download: {type(e).__name__}",
                        self.token)[:200]}, True
        finally:
            tmp.unlink(missing_ok=True)
