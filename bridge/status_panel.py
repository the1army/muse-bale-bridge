"""Simple local-only status panel: queue depths + daemon health.

    python3 -m bridge.status_panel              # http://127.0.0.1:8765
    python3 -m bridge.status_panel --port 9000
    python3 -m bridge.status_panel --json       # one-shot, no server

Local-only by construction:
- binds loopback only; a non-loopback --host is refused, always
  (put your own authenticated tunnel in front if you must reach it
  remotely -- this panel has no auth of its own);
- read-only: GET/HEAD only, no actions, nothing to click that changes
  state;
- counts and ages only. It never serves queue content: no message
  text, no request ids, no user/chat ids, no usernames, no log lines,
  no config values, no token. ``config.json`` is read only for
  ``queue_dir``/``claim_lease_seconds`` if present, and those values
  are not echoed either.

Endpoints: ``/`` (HTML, auto-refresh), ``/api/status.json``,
``/healthz`` (200 healthy / 503 daemon down or heartbeat stale).
"""
from __future__ import annotations

import argparse
import html
import ipaddress
import json
import socket
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from . import __version__
from .hook import daemon_alive
from .transcribe import available_backend

REPO = Path(__file__).resolve().parent.parent
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


def _count_age(directory: Path, pattern: str, now: float) -> tuple[int, float | None]:
    """(file count, age of oldest in seconds) -- names/content never read."""
    count, oldest = 0, None
    try:
        entries = list(directory.glob(pattern))
    except OSError:
        return 0, None
    for p in entries:
        try:
            mtime = p.stat().st_mtime
        except OSError:
            continue
        count += 1
        age = now - mtime
        oldest = age if oldest is None else max(oldest, age)
    return count, (round(oldest, 1) if oldest is not None else None)


def _config_hints(base: Path) -> tuple[Path, int]:
    """queue_dir + claim lease from config.json if present. Only those
    two keys are read; nothing from the config is ever served."""
    queue_dir, lease = base / "queue", 300
    try:
        data = json.loads((base / "config.json").read_text(encoding="utf-8"))
    except Exception:
        return queue_dir, lease
    if isinstance(data, dict):
        raw = data.get("queue_dir")
        if isinstance(raw, str) and raw.strip():
            p = Path(raw).expanduser()
            queue_dir = p if p.is_absolute() else base / p
        raw_lease = data.get("claim_lease_seconds")
        if isinstance(raw_lease, int) and not isinstance(raw_lease, bool) \
                and 60 <= raw_lease <= 86400:
            lease = raw_lease
    return queue_dir, lease


def collect_status(base: Path | None = None, queue_dir: Path | None = None,
                   lease_seconds: int | None = None,
                   now: float | None = None) -> dict:
    """Counts/ages/health only -- safe to serve on loopback."""
    base = Path(base) if base else REPO
    hinted_queue, hinted_lease = _config_hints(base)
    queue_dir = Path(queue_dir) if queue_dir else hinted_queue
    lease = lease_seconds if lease_seconds is not None else hinted_lease
    now = time.time() if now is None else now

    requests, oldest_req = _count_age(queue_dir / "requests", "*.json", now)
    replies, oldest_reply = _count_age(queue_dir / "replies", "*.json", now)
    outbound, _ = _count_age(queue_dir / "outbound", "*.json", now)
    failed, _ = _count_age(queue_dir / "failed", "*.json", now)
    media_count, _ = _count_age(queue_dir / "media", "*", now)
    claims, _ = _count_age(queue_dir / "claims", "*.claim", now)
    active_claims = 0
    try:
        for p in (queue_dir / "claims").glob("*.claim"):
            try:
                if now - p.stat().st_mtime <= lease:
                    active_claims += 1
            except OSError:
                pass
    except OSError:
        pass

    try:
        heartbeat_age = round(now - (base / "heartbeat").stat().st_mtime, 1)
    except OSError:
        heartbeat_age = None
    try:
        log_bytes = (base / "daemon.log").stat().st_size
    except OSError:
        log_bytes = None
    alive = daemon_alive(base)
    backend, _detail = available_backend()
    healthy = bool(alive and heartbeat_age is not None and heartbeat_age < 90)
    return {
        "ok": healthy,
        "version": __version__,
        "daemon_alive": alive,
        "heartbeat_age_seconds": heartbeat_age,
        "queue": {
            "pending_requests": requests,
            "oldest_request_age_seconds": oldest_req,
            "pending_replies": replies,
            "oldest_reply_age_seconds": oldest_reply,
            "pending_outbound": outbound,
            "failed_parked": failed,
            "media_files": media_count,
            "claims": claims,
            "active_claims": active_claims,
            "stale_claims": max(0, claims - active_claims),
        },
        "daemon_log_bytes": log_bytes,
        "transcription_backend": backend,  # name only, never a key
        "checked_at_epoch": int(now),
    }


def render_html(status: dict) -> str:
    q = status["queue"]
    state = "OK" if status["ok"] else "DAEMON DOWN / STALE"
    color = "#1a7f37" if status["ok"] else "#b42318"
    rows = [
        ("Daemon alive", status["daemon_alive"]),
        ("Heartbeat age (s)", status["heartbeat_age_seconds"]),
        ("Pending requests", q["pending_requests"]),
        ("Oldest request age (s)", q["oldest_request_age_seconds"]),
        ("Pending replies", q["pending_replies"]),
        ("Pending outbound", q["pending_outbound"]),
        ("Failed / parked", q["failed_parked"]),
        ("Active claims", q["active_claims"]),
        ("Stale claims", q["stale_claims"]),
        ("Media files", q["media_files"]),
        ("Daemon log (bytes)", status["daemon_log_bytes"]),
        ("Transcription backend", status["transcription_backend"] or "none"),
        ("Bridge version", status["version"]),
    ]
    body = "".join(
        f"<tr><td>{html.escape(str(k))}</td>"
        f"<td>{html.escape(str(v))}</td></tr>" for k, v in rows)
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="refresh" content="5">
<title>muse-bale-bridge-v2 status</title>
<style>
body{{font-family:system-ui,sans-serif;margin:2rem auto;max-width:34rem;
padding:0 1rem;background:#111;color:#eee}}
h1{{font-size:1.2rem}} .state{{color:{color};font-weight:700}}
table{{border-collapse:collapse;width:100%}}
td{{border-bottom:1px solid #333;padding:.45rem .2rem}}
td:last-child{{text-align:right;font-variant-numeric:tabular-nums}}
p{{color:#999;font-size:.85rem}}
</style></head><body>
<h1>muse-bale-bridge-v2 <span class="state">{state}</span></h1>
<table>{body}</table>
<p>Local-only panel. Counts and ages only -- no queue content.
Auto-refreshes every 5s. JSON: <code>/api/status.json</code></p>
</body></html>"""


def make_handler(base: Path, queue_dir: Path | None):
    class Handler(BaseHTTPRequestHandler):
        server_version = "bridge-status"
        sys_version = ""
        timeout = 10  # slow/stalled clients cannot pin a thread forever

        def log_message(self, *args):  # keep stdout clean, log nothing
            pass

        def _send(self, code: int, body: bytes, content_type: str):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; style-src 'unsafe-inline'")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            status = collect_status(base, queue_dir)
            if path == "/":
                self._send(200, render_html(status).encode(),
                           "text/html; charset=utf-8")
            elif path == "/api/status.json":
                self._send(200, json.dumps(status).encode(),
                           "application/json")
            elif path == "/healthz":
                self._send(200 if status["ok"] else 503,
                           b"ok\n" if status["ok"] else b"unhealthy\n",
                           "text/plain")
            else:
                self._send(404, b"not found\n", "text/plain")

        do_HEAD = do_GET

        def _read_only(self):
            self._send(405, b"read-only panel\n", "text/plain")

        do_POST = do_PUT = do_DELETE = do_PATCH = _read_only

    return Handler


def assert_loopback(host: str) -> str:
    if host in LOOPBACK_HOSTS:
        return host
    try:
        if ipaddress.ip_address(host).is_loopback:
            return host
    except ValueError:
        pass
    raise SystemExit(
        f"refusing to bind {host!r}: the status panel is local-only "
        "(127.0.0.1 / localhost / ::1). It has no auth; use your own "
        "authenticated tunnel if you need remote access.")


class _ThreadingHTTPServerV6(ThreadingHTTPServer):
    address_family = socket.AF_INET6


def serve(host: str = "127.0.0.1", port: int = 8765,
          base: Path | None = None, queue_dir: Path | None = None):
    host = assert_loopback(host)
    base = Path(base) if base else REPO
    handler = make_handler(base, queue_dir)
    if ":" in host:  # IPv6 loopback (::1)
        return _ThreadingHTTPServerV6((host, port), handler)
    return ThreadingHTTPServer((host, port), handler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="bridge.status_panel",
        description="Local-only Bale bridge status panel")
    parser.add_argument("--host", default="127.0.0.1",
                        help="loopback host only (127.0.0.1/localhost/::1)")
    parser.add_argument("--port", type=int, default=8765,
                        help="port to bind (default 8765)")
    parser.add_argument("--base", metavar="DIR",
                        help="bridge runtime directory")
    parser.add_argument("--queue", metavar="DIR", help="queue directory")
    parser.add_argument("--json", action="store_true",
                        help="print status JSON once and exit")
    args = parser.parse_args(argv)
    if not 0 <= args.port <= 65535:
        parser.error("--port must be between 0 and 65535")
    base = Path(args.base) if args.base else REPO
    queue_dir = Path(args.queue) if args.queue else None
    if args.json:
        print(json.dumps(collect_status(base, queue_dir),
                         ensure_ascii=False))
        return 0
    try:
        server = serve(args.host, args.port, base, queue_dir)
    except OSError as e:
        print(f"status panel: cannot bind {args.host}:{args.port}: {e}",
              file=sys.stderr)
        return 1
    shown = f"[{args.host}]" if ":" in args.host else args.host
    print(f"status panel: http://{shown}:{server.server_address[1]} "
          "(local-only, Ctrl-C to stop)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
