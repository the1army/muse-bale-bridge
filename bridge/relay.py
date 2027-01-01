"""Full-relay transport: all Bale traffic through the Cloudflare Worker.

In relay mode (``relay_enabled`` in config.json) the daemon never
connects to tapi.bale.ai and never holds the bot token. Inbound
updates arrive over a WebSocket to the Worker's Durable Object
(pushed the moment the permanent Bale webhook queues them in D1);
outbound calls go to the Worker's authenticated, method-allowlisted
``/relay/api`` with an idempotency key per logical call, and media
streams through ``/relay/upload`` / ``/relay/file`` (20 MB cap,
nothing stored at Cloudflare).

RelayClient mirrors BaleClient's interface, so the daemon code is
identical in both modes. The only credential here is the relay
secret (daemon -> worker, separate from the sleep queue secret when
generated), read from secrets.local.json exactly like the sleep
path; every request is HMAC-signed with a timestamp + single-use
nonce. The webhook secret and bot token stay at Cloudflare.

The WebSocket client is stdlib-only (TLS socket + RFC 6455 frames):
no new dependency for one socket. Egress goes through the standard
``https_proxy`` HTTP CONNECT tunnel when one is configured (the Muse
environment allows no direct TCP), exactly like urllib does for the
plain HTTPS calls.
"""
from __future__ import annotations

import base64
import hashlib
import http.client
import json
import mimetypes
import os
import random
import re
import socket
import ssl
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

from .bale import BaleClient, scrub
from .textutil import escape_bale_markdown, split_text, truncate_caption, utf16_len

USER_AGENT = "muse-bale-bridge/1.5"
MAX_RESPONSE_BYTES = 10 * 1024 * 1024
MAX_WS_MESSAGE_BYTES = 4 * 1024 * 1024


def make_client(cfg, log=lambda msg: None):
    """RelayClient in relay mode, direct BaleClient otherwise."""
    if getattr(cfg, "relay_enabled", False):
        return RelayClient(cfg, log=log)
    return BaleClient(
        cfg.bot_token, log=log,
        max_upload_bytes=cfg.max_upload_mb * 1024 * 1024,
        download_retry_seconds=int(
            getattr(cfg, "download_retry_seconds", 1800) or 0))


def connect_tunnel(host: str, port: int, timeout: float,
                   secure: bool = True) -> socket.socket:
    """TCP connection to host:port, via the https_proxy CONNECT
    tunnel when configured (and not bypassed), TLS-wrapped when
    secure. Proxy credentials come from the environment and are
    never logged."""
    proxies = urllib.request.getproxies()
    proxy_url = proxies.get("https") or proxies.get("http") or ""
    if proxy_url and not urllib.request.proxy_bypass(host):
        parts = urllib.parse.urlsplit(proxy_url)
        proxy_host = parts.hostname
        proxy_port = parts.port or 3128
        sock = socket.create_connection((proxy_host, proxy_port),
                                        timeout=timeout)
        try:
            lines = [f"CONNECT {host}:{port} HTTP/1.1",
                     f"Host: {host}:{port}"]
            if parts.username:
                cred = urllib.parse.unquote(parts.username)
                if parts.password:
                    cred += ":" + urllib.parse.unquote(parts.password)
                token = base64.b64encode(cred.encode()).decode()
                lines.append(f"Proxy-Authorization: Basic {token}")
            sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
            sock.settimeout(timeout)
            response = b""
            while b"\r\n\r\n" not in response:
                chunk = sock.recv(4096)
                if not chunk:
                    raise ConnectionError("proxy CONNECT closed")
                response += chunk
                if len(response) > 65536:
                    raise ConnectionError("proxy CONNECT response too large")
            status = response.split(b"\r\n", 1)[0].decode("latin1")
            if " 200" not in status:
                raise ConnectionError(
                    f"proxy CONNECT refused: {status[:80]}")
        except Exception:
            sock.close()
            raise
    else:
        sock = socket.create_connection((host, port), timeout=timeout)
    if secure:
        sock = ssl.create_default_context().wrap_socket(
            sock, server_hostname=host)
    return sock


class RelayClient:
    """BaleClient-shaped client talking only to the relay Worker."""

    def __init__(self, cfg, *, log=lambda msg: None, transport=None,
                 sleep=time.sleep, max_retries: int = 4,
                 backoff_base: float = 1.0):
        from .sleep_sync import load_relay_secret
        self.cfg = cfg
        self.base = cfg.sleep_worker_url.rstrip("/")
        self.secret = load_relay_secret(cfg)
        self._log = log
        self._sleep = sleep
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.max_upload_bytes = cfg.max_upload_mb * 1024 * 1024
        self.download_retry_seconds = int(
            getattr(cfg, "download_retry_seconds", 1800) or 0)
        # transport(method, url, headers, body_bytes|None, timeout)
        #   -> (status, raw_bytes); injectable for offline tests.
        self._transport = transport or self._urllib_transport

    # -- transport ------------------------------------------------------
    def _headers(self, method, path, body=None, body_sha256=None,
                 extra=None):
        from .sleep_sync import sign_headers
        headers = {**sign_headers(self.secret, method, path, body,
                                  body_sha256=body_sha256),
                   "Accept": "application/json",
                   "User-Agent": USER_AGENT}
        if extra:
            headers.update(extra)
        return headers

    def _urllib_transport(self, method, url, headers, body, timeout):
        req = urllib.request.Request(url, data=body, headers=headers,
                                     method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.read(MAX_RESPONSE_BYTES + 1)
        except urllib.error.HTTPError as e:
            return e.code, e.read(MAX_RESPONSE_BYTES + 1)

    def _once(self, method: str, payload: dict | None, timeout: float,
              idempotency_key: str) -> dict:
        if not self.base or not self.secret:
            return {"ok": False, "network_error": True,
                    "description": "relay not configured "
                                   "(worker url / queue secret missing)"}
        body = json.dumps({
            "method": method, "params": payload or {},
            "idempotency_key": idempotency_key}).encode()
        try:
            status, raw = self._transport(
                "POST", self.base + "/relay/api",
                self._headers("POST", "/relay/api", body,
                              extra={"Content-Type": "application/json"}),
                body, timeout)
        except Exception as e:
            return {"ok": False, "network_error": True,
                    "description": scrub(
                        f"relay unreachable: {type(e).__name__}",
                        self.secret)[:200]}
        if len(raw) > MAX_RESPONSE_BYTES:
            return {"ok": False, "network_error": True,
                    "description": "relay response too large"}
        try:
            out = json.loads(raw.decode()) if raw else {}
        except Exception:
            out = {}
        if not isinstance(out, dict) or "ok" not in out:
            return {"ok": False, "network_error": True,
                    "description": f"relay HTTP {status} (bad response)"}
        if status >= 500 and out.get("ok"):
            out = {"ok": False, "network_error": True,
                   "description": f"relay HTTP {status}"}
        return out

    def call(self, method: str, payload: dict | None = None, *,
             timeout: float = 35, multipart=None, retries: int | None = None,
             retry_only_429: bool = False,
             idempotency_key: str | None = None) -> dict:
        """Same contract as BaleClient.call. One idempotency key per
        logical call, reused across retries, so a retry after a lost
        response returns the Worker's stored first result instead of
        sending twice."""
        if multipart is not None:
            return {"ok": False, "error_code": 400,
                    "description": "relay call() takes no multipart; "
                                   "use send_file"}
        key = idempotency_key or uuid.uuid4().hex
        attempts = self.max_retries if retries is None else retries
        result: dict = {"ok": False, "description": "not attempted"}
        in_progress_waits = 0
        i = 0
        while True:
            try:
                result = self._once(method, payload, timeout, key)
            except Exception as e:  # contract: never raises
                result = {"ok": False, "network_error": True,
                          "description": scrub(str(e), self.secret)[:200]}
            if result.get("ok"):
                return result
            code = result.get("error_code")
            desc = str(result.get("description") or "")
            if code == 409 and desc == "in-progress" \
                    and in_progress_waits < 30:
                # First attempt still running at the Worker; wait for
                # its stored result under the same key.
                in_progress_waits += 1
                self._sleep(1.0)
                continue
            if code == 409:
                return result  # uncertain/mismatch: never resend blind
            if retry_only_429:
                # Unlike the direct client, a lost relay response is
                # safe to retry: the same idempotency key returns the
                # Worker's stored first result (or in-progress), never
                # a second send. Without this, one transient
                # RemoteDisconnected lost a live /ping reply.
                retryable = bool(result.get("network_error")) or code == 429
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
                wait += random.uniform(0, wait * 0.25)
            self._log(f"relay api {method} retry {i + 1}/{attempts} "
                      f"in {wait:.1f}s: {desc}")
            self._sleep(wait)
            i += 1

    # -- convenience (payloads identical to BaleClient) ------------------
    def send_message(self, chat_id: int, text: str, *, thread=None,
                     reply_to=None, reply_markup=None,
                     rich: bool = False, idempotency_key=None) -> dict:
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
            result = self.call(
                "sendMessage", payload, timeout=20, retry_only_429=True,
                idempotency_key=(f"{idempotency_key}-chunk-{i}"
                                 if idempotency_key else None))
            if not result.get("ok"):
                if i:
                    result = {**result, "partial": True, "chunks_sent": i}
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
            payload["text"] = " "
            payload["show_alert"] = True
        return self.call("answerCallbackQuery", payload, timeout=10,
                         retries=0)

    def set_message_reaction(self, chat_id: int, message_id: int,
                             reaction: list, *, is_big: bool = False) -> dict:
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
        return self.call("editMessageReplyMarkup",
                         {"chat_id": chat_id, "message_id": message_id,
                          "reply_markup": reply_markup
                          or {"inline_keyboard": []}},
                         timeout=10, retries=0)

    def send_chat_action(self, chat_id: int, action: str = "typing",
                         thread=None) -> dict:
        return self.call("sendChatAction",
                         {"chat_id": chat_id, "action": action},
                         timeout=10, retries=0)

    # -- streaming file transfer -----------------------------------------
    def _connection(self, timeout: float):
        parts = urllib.parse.urlsplit(self.base)
        secure = parts.scheme == "https"
        port = parts.port or (443 if secure else 80)
        # http.client ignores proxy env vars, so tunnel explicitly
        # (the Muse environment has no direct TCP egress).
        sock = connect_tunnel(parts.hostname, port, timeout,
                              secure=secure)
        if secure:
            conn = http.client.HTTPSConnection(
                parts.hostname, port, timeout=timeout,
                context=ssl.create_default_context())
        else:
            conn = http.client.HTTPConnection(
                parts.hostname, port, timeout=timeout)
        conn.sock = sock
        return conn, parts

    def send_file(self, chat_id: int, kind: str, path: Path, *,
                  caption: str | None = None, thread=None,
                  reply_markup=None, rich: bool = False,
                  idempotency_key=None) -> dict:
        method = {"photo": "sendPhoto", "voice": "sendVoice",
                  "audio": "sendAudio", "video": "sendVideo",
                  "animation": "sendAnimation"}.get(kind, "sendDocument")
        try:
            size = path.stat().st_size
        except OSError as e:
            return {"ok": False, "error_code": 400,
                    "description": f"cannot read file: {e}"}
        if size > self.max_upload_bytes:
            return {"ok": False, "error_code": 413,
                    "description": f"file too large ({size} bytes, "
                                   f"max {self.max_upload_bytes})"}
        if not self.base or not self.secret:
            return {"ok": False, "network_error": True,
                    "description": "relay not configured"}
        # Streaming hash: signed into the request and verified by
        # the worker as the bytes pass; the file is never buffered.
        hasher = hashlib.sha256()
        try:
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(256 * 1024)
                    if not chunk:
                        break
                    hasher.update(chunk)
        except OSError as e:
            return {"ok": False, "error_code": 400,
                    "description": f"cannot read file: {e}"}
        file_sha256 = hasher.hexdigest()
        cap = truncate_caption(caption) if caption else None
        query = {"method": method, "chat_id": chat_id,
                 "filename": re.sub(r'["\r\n\\/]', "_", path.name) or "file",
                 "idempotency_key": idempotency_key or uuid.uuid4().hex}
        if cap:
            query["caption"] = cap if rich else escape_bale_markdown(cap)
        if reply_markup is not None:
            query["reply_markup"] = json.dumps(reply_markup)
        mime = mimetypes.guess_type(path.name)[0] \
            or "application/octet-stream"
        # Retry only a definitive 429 (nothing delivered); an ambiguous
        # failure keeps the same idempotency key, so the Worker returns
        # the stored first result instead of a duplicate file.
        result: dict = {"ok": False, "description": "not attempted"}
        for attempt in range(3):
            result = self._upload_once(query, path, size, mime,
                                       file_sha256)
            if result.get("ok") or result.get("error_code") != 429:
                # 409 in-progress: poll the stored result via a fresh
                # upload attempt under the same key (Worker drains it).
                if result.get("error_code") == 409 \
                        and result.get("description") == "in-progress" \
                        and attempt < 2:
                    self._sleep(2.0)
                    continue
                return result
            retry_after = (result.get("parameters") or {}).get(
                "retry_after") or 2
            self._sleep(min(float(retry_after) + 0.5, 120.0))
        return result

    def set_profile_photo(self, path: Path, *,
                          idempotency_key=None) -> dict:
        """setMyProfilePhoto via the relay upload path. The owner
        chat_id rides the query only as the Worker's gate; it is
        not forwarded to Bale."""
        owner = getattr(self.cfg, "owner_id", None)
        try:
            size = path.stat().st_size
        except OSError as e:
            return {"ok": False, "error_code": 400,
                    "description": f"cannot read file: {e}"}
        if size > self.max_upload_bytes:
            return {"ok": False, "error_code": 413,
                    "description": f"file too large ({size} bytes, "
                                   f"max {self.max_upload_bytes})"}
        if not self.base or not self.secret or not owner:
            return {"ok": False, "network_error": True,
                    "description": "relay not configured"}
        hasher = hashlib.sha256()
        try:
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(256 * 1024)
                    if not chunk:
                        break
                    hasher.update(chunk)
        except OSError as e:
            return {"ok": False, "error_code": 400,
                    "description": f"cannot read file: {e}"}
        query = {"method": "setMyProfilePhoto", "chat_id": owner,
                 "filename": re.sub(r'["\r\n\\/]', "_", path.name)
                 or "avatar.jpg",
                 "idempotency_key": idempotency_key or uuid.uuid4().hex}
        mime = mimetypes.guess_type(path.name)[0] or "image/jpeg"
        return self._upload_once(query, path, size, mime,
                                 hasher.hexdigest())

    def _upload_once(self, query: dict, path: Path, size: int,
                     mime: str, file_sha256: str = "") -> dict:
        conn, parts = self._connection(timeout=180)
        target = (parts.path.rstrip("/") + "/relay/upload?"
                  + urllib.parse.urlencode(query))
        # The signature covers path+query and the file hash; the
        # worker verifies the hash while streaming to Bale.
        sign_path = "/relay/upload?" + urllib.parse.urlencode(query)
        try:
            conn.putrequest("POST", target)
            for k, v in self._headers(
                    "POST", sign_path,
                    body_sha256=file_sha256 or None).items():
                conn.putheader(k, v)
            if file_sha256:
                conn.putheader("X-Bridge-Content-Sha256", file_sha256)
            conn.putheader("Content-Type", mime)
            conn.putheader("Content-Length", str(size))
            conn.endheaders()
            sent = 0
            with open(path, "rb") as f:
                while True:
                    chunk = f.read(256 * 1024)
                    if not chunk:
                        break
                    sent += len(chunk)
                    conn.send(chunk)
            if sent != size:
                return {"ok": False, "network_error": True,
                        "description": "relay upload file changed "
                                       "size while sending"}
            resp = conn.getresponse()
            raw = resp.read(MAX_RESPONSE_BYTES + 1)
        except Exception as e:
            return {"ok": False, "network_error": True,
                    "description": scrub(
                        f"relay upload: {type(e).__name__}",
                        self.secret)[:200]}
        finally:
            conn.close()
        try:
            out = json.loads(raw.decode()) if raw else {}
        except Exception:
            out = {}
        if not isinstance(out, dict) or "ok" not in out:
            return {"ok": False, "network_error": True,
                    "description": "relay upload bad response"}
        return out

    _SEGMENT_BYTES = 2 * 1024 * 1024

    def _download_segment_to(self, file_id: str, start, end,
                             max_bytes: int, out_path: Path):
        """One signed byte-range segment, streamed to ``out_path``.

        Returns (bytes_written, total_size) or an error dict. A
        segment is accepted only whole: declared length present and
        received bytes exactly matching it. Bytes land on disk chunk
        by chunk, never as one in-memory blob, so a 20 MB file does
        not sit in RAM (whole or in parallel parts)."""
        conn, parts = self._connection(timeout=600)
        params = {"file_id": file_id}
        if start is not None:
            params["start"] = start
            params["end"] = end
        query = urllib.parse.urlencode(params)
        target = parts.path.rstrip("/") + "/relay/file?" + query
        try:
            conn.request("GET", target, headers=self._headers(
                "GET", "/relay/file?" + query))
            resp = conn.getresponse()
            if resp.status not in (200, 206):
                raw = resp.read(65536)
                try:
                    out = json.loads(raw.decode())
                    desc = out.get("description") or f"HTTP {resp.status}"
                except Exception:
                    desc = f"HTTP {resp.status}"
                return {"ok": False,
                        "description": scrub(desc, self.secret)[:200]}
            declared = (resp.getheader("X-Bridge-File-Size")
                        or resp.getheader("Content-Length"))
            if not declared or not declared.isdigit():
                # The Worker always sends the getFile size; without a
                # declared length a truncated body is indistinguishable
                # from a complete file.
                return {"ok": False,
                        "description": "relay download truncated "
                                       "(no content-length)"}
            if int(declared) > max_bytes:
                return {"ok": False,
                        "description": f"file too large ({declared} bytes)"}
            total_hdr = resp.getheader("X-Bridge-Total-Size")
            total_size = (int(total_hdr)
                          if total_hdr and total_hdr.isdigit()
                          else int(declared))
            if total_size > max_bytes:
                return {"ok": False,
                        "description": f"file too large ({total_size} bytes)"}
            total = 0
            with open(out_path, "wb") as f:
                while True:
                    chunk = resp.read(256 * 1024)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > int(declared):
                        return {"ok": False,
                                "description": "relay download truncated "
                                               f"({total}/{declared} bytes)"}
                    f.write(chunk)
                f.flush()
                os.fsync(f.fileno())
            if total != int(declared):
                # Cut mid-stream: a partial file must never land.
                return {"ok": False,
                        "description": "relay download truncated "
                                       f"({total}/{declared} bytes)"}
            return total, total_size
        except Exception as e:
            return {"ok": False,
                    "description": scrub(
                        f"relay download: {type(e).__name__}",
                        self.secret)[:200]}
        finally:
            conn.close()

    @staticmethod
    def _download_retryable(desc: str) -> bool:
        return ("truncated" in desc
                or desc.startswith("relay download:")
                or "range-not-supported" not in desc
                and desc.startswith("HTTP 5"))

    def download_file(self, file_id: str, dest: Path, max_bytes: int,
                      progress=None, should_continue=None) -> dict:
        """Download with a long background retry window.

        Bale ignores Range, so a cut transfer restarts from byte 0;
        instead of giving up after a few quick tries, the daemon
        keeps retrying the whole file with backoff for up to
        ``download_retry_seconds`` (default 30 minutes). This is
        daemon code only -- no worker wakes and no tokens burn while
        it retries. ``progress(attempt, wait_seconds)`` reports each
        retry (the daemon shows it in the status bubble);
        ``should_continue()`` returning False (owner pressed cancel)
        stops the loop between attempts. Integrity is verified per
        attempt, so a partial file still never lands."""
        window = max(0, int(getattr(self, "download_retry_seconds", 0)
                            or 0))
        deadline = time.monotonic() + window
        attempt = 0
        last = None
        while True:
            attempt += 1
            last = self._download_file_once(file_id, dest, max_bytes)
            if last.get("ok"):
                if attempt > 1:
                    self._log(f"relay download ok on attempt {attempt}")
                return last
            desc = str(last.get("description") or "")
            if not self._download_retryable(desc):
                return last
            if should_continue is not None and not should_continue():
                return {**last, "cancelled": True}
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if attempt > 1:
                    self._log(f"relay download gave up after {attempt} "
                              f"attempts: {desc}")
                return last
            # Backoff 5s, 10s, 20s, 40s, then 60s, with jitter;
            # never sleep past the window.
            wait = min(5.0 * (2 ** min(attempt - 1, 4)), 60.0)
            wait += random.uniform(0, wait * 0.25)
            wait = min(wait, remaining)
            self._log(f"relay download attempt {attempt} failed "
                      f"({desc}); retrying in {wait:.0f}s")
            if progress is not None:
                try:
                    progress(attempt + 1, wait)
                except Exception:
                    pass
            self._sleep(wait)
            if should_continue is not None and not should_continue():
                return {**last, "cancelled": True}

    def _download_file_once(self, file_id: str, dest: Path,
                            max_bytes: int) -> dict:
        if not self.base or not self.secret:
            return {"ok": False, "description": "relay not configured"}
        dest.parent.mkdir(parents=True, exist_ok=True)
        token = uuid.uuid4().hex[:8]
        tmp = dest.with_name(f".{dest.name}.{token}.tmp")
        part_paths: list[Path] = []

        def part_path(idx: int) -> Path:
            p = dest.with_name(f".{dest.name}.{token}.part{idx}")
            part_paths.append(p)
            return p

        try:
            seg = self._SEGMENT_BYTES
            first_path = part_path(0)
            first = self._download_segment_to(
                file_id, 0, seg - 1, max_bytes, first_path)
            if isinstance(first, dict):
                if first.get("description") == "range-not-supported":
                    # Bale's file server ignores Range; the Worker then
                    # buffers the whole bounded file and sends it with a
                    # known length instead of a long cut-prone stream.
                    first = self._download_segment_to(
                        file_id, None, None, max_bytes, first_path)
                if isinstance(first, dict):
                    return first
            first_len, total_size = first
            ordered = [first_path]
            if total_size > first_len:
                # Large file: remaining segments in parallel, each
                # streamed to its own part file. A single streamed
                # download can be throttled or cut well before 20 MB;
                # segments are short and individually verified, each
                # retried once.
                from concurrent.futures import ThreadPoolExecutor
                ranges = [(s, min(s + seg, total_size) - 1)
                          for s in range(first_len, total_size, seg)]
                paths = [part_path(i + 1) for i in range(len(ranges))]

                def fetch(item):
                    (rng, path) = item
                    out = None
                    for _ in range(2):
                        out = self._download_segment_to(
                            file_id, rng[0], rng[1], max_bytes, path)
                        if not isinstance(out, dict):
                            return out
                    return out

                with ThreadPoolExecutor(max_workers=8) as pool:
                    results = list(pool.map(fetch, zip(ranges, paths)))
                for out in results:
                    if isinstance(out, dict):
                        return out
                ordered.extend(paths)
            # Assemble by streaming copy; verify the exact total.
            written = 0
            with open(tmp, "wb") as out_f:
                for p in ordered:
                    with open(p, "rb") as in_f:
                        while True:
                            chunk = in_f.read(256 * 1024)
                            if not chunk:
                                break
                            written += len(chunk)
                            out_f.write(chunk)
                out_f.flush()
                os.fsync(out_f.fileno())
            if written != total_size:
                return {"ok": False,
                        "description": "relay download truncated "
                                       f"({written}/{total_size} bytes)"}
            tmp.replace(dest)
            return {"ok": True, "path": str(dest), "bytes": written}
        except Exception as e:
            return {"ok": False,
                    "description": scrub(
                        f"relay download: {type(e).__name__}",
                        self.secret)[:200]}
        finally:
            tmp.unlink(missing_ok=True)
            for p in part_paths:
                p.unlink(missing_ok=True)


# ------------------------------------------------------------ WebSocket
_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def encode_frame(payload: bytes, opcode: int = 0x1,
                 mask_key: bytes | None = None) -> bytes:
    """One client->server frame (always masked, RFC 6455)."""
    mask_key = mask_key or os.urandom(4)
    header = bytearray([0x80 | opcode])
    length = len(payload)
    if length < 126:
        header.append(0x80 | length)
    elif length < 65536:
        header.append(0x80 | 126)
        header += struct.pack("!H", length)
    else:
        header.append(0x80 | 127)
        header += struct.pack("!Q", length)
    masked = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
    return bytes(header) + mask_key + masked


class FrameDecoder:
    """Incremental server->client frame decoder with fragmentation."""

    def __init__(self, max_message: int = MAX_WS_MESSAGE_BYTES):
        self.buf = bytearray()
        self.fragments: list[bytes] = []
        self.fragment_opcode: int | None = None
        self.max_message = max_message

    def feed(self, data: bytes) -> list[tuple[int, bytes]]:
        """Returns complete (opcode, payload) messages; control frames
        (ping/pong/close) are returned as they arrive."""
        self.buf += data
        out: list[tuple[int, bytes]] = []
        while True:
            frame = self._next_frame()
            if frame is None:
                return out
            fin, opcode, payload = frame
            if opcode >= 0x8:  # control frame, never fragmented
                out.append((opcode, payload))
            elif opcode == 0x0:  # continuation
                if self.fragment_opcode is None:
                    raise ConnectionError("unexpected ws continuation")
                self.fragments.append(payload)
                if sum(len(f) for f in self.fragments) > self.max_message:
                    raise ConnectionError("ws message too large")
                if fin:
                    out.append((self.fragment_opcode,
                                b"".join(self.fragments)))
                    self.fragments = []
                    self.fragment_opcode = None
            else:
                if len(payload) > self.max_message:
                    raise ConnectionError("ws message too large")
                if fin:
                    out.append((opcode, payload))
                else:
                    self.fragment_opcode = opcode
                    self.fragments = [payload]

    def _next_frame(self):
        buf = self.buf
        if len(buf) < 2:
            return None
        fin = bool(buf[0] & 0x80)
        opcode = buf[0] & 0x0F
        masked = bool(buf[1] & 0x80)
        length = buf[1] & 0x7F
        offset = 2
        if length == 126:
            if len(buf) < offset + 2:
                return None
            length = struct.unpack("!H", buf[offset:offset + 2])[0]
            offset += 2
        elif length == 127:
            if len(buf) < offset + 8:
                return None
            length = struct.unpack("!Q", buf[offset:offset + 8])[0]
            offset += 8
        if length > self.max_message:
            raise ConnectionError("ws frame too large")
        mask = b""
        if masked:
            if len(buf) < offset + 4:
                return None
            mask = bytes(buf[offset:offset + 4])
            offset += 4
        if len(buf) < offset + length:
            return None
        payload = bytes(buf[offset:offset + length])
        del buf[:offset + length]
        if masked:
            payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        return fin, opcode, payload


class RelaySocket:
    """Blocking WebSocket to the Worker's RelayHub (/relay/ws)."""

    def __init__(self, base_url: str, secret: str, *, timeout: float = 20):
        self.base = base_url.rstrip("/")
        self.secret = secret
        self.timeout = timeout
        self.sock: socket.socket | None = None
        self.decoder = FrameDecoder()
        self._pending: list[tuple[int, bytes]] = []
        self._send_lock = threading.Lock()

    def connect(self) -> None:
        parts = urllib.parse.urlsplit(self.base)
        host = parts.hostname
        secure = parts.scheme == "https"
        port = parts.port or (443 if secure else 80)
        raw = connect_tunnel(host, port, self.timeout, secure=secure)
        key = base64.b64encode(os.urandom(16)).decode()
        target = parts.path.rstrip("/") + "/relay/ws"
        from .sleep_sync import sign_headers
        signed = sign_headers(self.secret, "GET", "/relay/ws")
        auth_lines = "".join(f"{k}: {v}\r\n" for k, v in signed.items())
        request = (
            f"GET {target} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"{auth_lines}"
            f"User-Agent: {USER_AGENT}\r\n\r\n")
        raw.sendall(request.encode())
        raw.settimeout(self.timeout)
        response = b""
        while b"\r\n\r\n" not in response:
            chunk = raw.recv(4096)
            if not chunk:
                raw.close()
                raise ConnectionError("relay ws handshake closed")
            response += chunk
            if len(response) > 65536:
                raw.close()
                raise ConnectionError("relay ws handshake too large")
        head, _, rest = response.partition(b"\r\n\r\n")
        status_line = head.split(b"\r\n", 1)[0].decode("latin1")
        if " 101" not in status_line:
            raw.close()
            raise ConnectionError(
                f"relay ws handshake refused: {status_line[:80]}")
        expected = base64.b64encode(hashlib.sha1(
            (key + _WS_GUID).encode()).digest()).decode()
        if expected.encode() not in head:
            raw.close()
            raise ConnectionError("relay ws accept key mismatch")
        self.sock = raw
        if rest:
            self._pending.extend(self.decoder.feed(rest))

    def send_text(self, text: str) -> None:
        self._send(encode_frame(text.encode(), opcode=0x1))

    def send_json(self, data: dict) -> None:
        self.send_text(json.dumps(data))

    def _send(self, frame: bytes) -> None:
        if self.sock is None:
            raise ConnectionError("relay ws not connected")
        with self._send_lock:
            self.sock.sendall(frame)

    def recv_message(self, timeout: float) -> str | None:
        """Next text message, or None on timeout. Ping is answered,
        close raises ConnectionError."""
        deadline = time.time() + timeout
        while True:
            while self._pending:
                opcode, payload = self._pending.pop(0)
                if opcode == 0x1:
                    return payload.decode("utf-8", "replace")
                if opcode == 0x9:  # ping -> pong
                    self._send(encode_frame(payload, opcode=0xA))
                elif opcode == 0x8:
                    raise ConnectionError("relay ws closed by worker")
                # pong / binary: ignore
            remaining = deadline - time.time()
            if remaining <= 0:
                return None
            if self.sock is None:
                raise ConnectionError("relay ws not connected")
            self.sock.settimeout(remaining)
            try:
                chunk = self.sock.recv(65536)
            except socket.timeout:
                return None
            if not chunk:
                raise ConnectionError("relay ws connection lost")
            self._pending.extend(self.decoder.feed(chunk))

    def close(self) -> None:
        if self.sock is not None:
            try:
                self._send(encode_frame(b"", opcode=0x8))
            except Exception:
                pass
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None


class RelaySyncThread(threading.Thread):
    """Keeps the relay WebSocket up and hands pushed rows to the
    daemon in order. ``handle_row(row)`` returns True when the row is
    durably handled locally (ack it) or False to leave it pending for
    redelivery. Reconnects with backoff; rows are at-least-once and
    the daemon dedupes by update_id."""

    def __init__(self, cfg, handle_row, *, log, secret: str = "",
                 socket_factory=None):
        super().__init__(daemon=True, name="relay-ws")
        self.cfg = cfg
        self.handle_row = handle_row
        self.log = log
        if not secret:
            from .sleep_sync import load_relay_secret
            secret = load_relay_secret(cfg)
        self.secret = secret
        self._socket_factory = socket_factory or (
            lambda: RelaySocket(cfg.sleep_worker_url, secret))
        self._stop_event = threading.Event()
        self.connected = False
        self.last_connected_at: float | None = None

    def stop(self) -> None:
        self._stop_event.set()

    def run(self) -> None:
        backoff = 1.0
        while not self._stop_event.is_set():
            sock = None
            try:
                sock = self._socket_factory()
                sock.connect()
                self.connected = True
                self.last_connected_at = time.time()
                backoff = 1.0
                self.log("relay websocket connected")
                # The hub pushes pending rows on connect; pull once
                # more in case a row landed during the handshake.
                sock.send_json({"type": "pull"})
                last_ping = time.time()
                last_rx = time.time()
                while not self._stop_event.is_set():
                    message = sock.recv_message(timeout=5)
                    now = time.time()
                    if message is not None:
                        last_rx = now
                    if now - last_rx > 90:
                        raise ConnectionError(
                            "relay ws heartbeat timeout")
                    if now - last_ping >= 25:
                        sock.send_text("ping")
                        last_ping = now
                    if message is None or message == "pong":
                        continue
                    try:
                        data = json.loads(message)
                    except Exception:
                        continue
                    if not isinstance(data, dict):
                        continue
                    if data.get("type") == "rows":
                        ack_ids = []
                        failed = 0
                        for row in data.get("rows") or []:
                            if not isinstance(row, dict):
                                continue
                            try:
                                handled = self.handle_row(row)
                            except Exception as e:
                                handled = False
                                self.log("relay row handle error "
                                         f"id={row.get('id')}: "
                                         f"{scrub(str(e))[:160]}")
                            if handled and isinstance(
                                    row.get("id"), int):
                                ack_ids.append(row["id"])
                            elif not handled:
                                failed += 1
                        if ack_ids:
                            sock.send_json({"type": "ack",
                                            "ids": ack_ids})
                        if failed and not self._stop_event.wait(2):
                            # At-least-once redelivery of the rows
                            # that failed locally (poison-capped in
                            # the daemon, so this cannot loop forever).
                            sock.send_json({"type": "pull",
                                            "force": True})
            except Exception as e:
                if not self._stop_event.is_set():
                    self.log("relay websocket down: "
                             f"{scrub(type(e).__name__)}; "
                             f"reconnect in {backoff:.0f}s")
            finally:
                self.connected = False
                if sock is not None:
                    sock.close()
            wait = backoff + random.uniform(0, backoff * 0.5)
            if self._stop_event.wait(wait):
                break
            backoff = min(backoff * 2, 30.0)
