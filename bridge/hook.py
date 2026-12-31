"""Wake hook + daemon keepalive (Python; replaces the 397-line bash v1).

Run from a Muse hook about every 5 seconds. Each run:
  1. revives the daemon if its heartbeat is stale and no live pid exists
     (never spawns a second poller: the daemon flock is the guard),
  2. atomically claims up to max_workers pending requests (lease-based,
     stale claims recovered, media-pending skipped),
  3. prints exactly one JSON object: {"wake": false} or
     {"wake": true, "request_ids": [...], "bridge_protocol": {...}}.

--keepalive-only revives the daemon and NEVER claims (cron mode: a
keepalive that claimed would steal the lease from the real hook).
WAKE_CMD: pipe the wake JSON to a command instead of printing it; on
non-zero exit the claims are released so the next poll retries.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

from .config import load_config
from .queue import FileQueue

def bridge_protocol(ids: list[str]) -> dict:
    """Structured queue data for one wake event (data fields only)."""
    return {
        "protocol": "bale-bridge/1",
        "channel": "bale",
        "chat_scope": "private_owner",
        "ids": ids,
        "claim": {
            "path_template": "queue/claims/{id}.claim",
            "refresh_seconds": 60,
        },
        "status_bubble": {
            "present": True,
            "single_bubble": True,
            "update_command_template":
                'python3 -m bridge.status {id} "⏳ <stage-fa>…"',
            "stage_language": "fa",
            "long_work_threshold_seconds": 20,
            "refresh_seconds": 60,
            "progress_messages_beyond_bubble": 0,
        },
        "request": {
            "path_template": "queue/requests/{id}.json",
            "fields": ["kind", "text", "media", "media_items", "history",
                       "batch", "context_note", "reply_to", "forward",
                       "is_forwarded", "callback", "user_id", "is_owner",
                       "raw"],
            "kinds": ["message", "callback_query"],
            "edits_path_template": "queue/edits/{id}.json",
            "edits_meaning": "message edits recorded during processing; "
                             "the corrected text is the final input",
        },
        "reply_path_template": "queue/replies/{id}.json",
        "reply_write": "atomic_tmp_plus_rename",
        "reply_schema": {
            "text": {"type": "string"},
            "rich": {"type": "boolean", "default": False,
                     "false_meaning": "plain text, Bale Markdown neutralised",
                     "true_meaning": "text sent as Bale Markdown as-is"},
            "attachments": {"type": "array", "item": {
                "type": "photo|voice|video|document",
                "file_path": "outbox/<file> (a bare <file> inside outbox/ also works)"}},
            "inline_keyboard": {"type": "array", "button_fields":
                                ["text", "callback_data", "url"],
                                "tap_delivery": "callback_query request"},
            "quote_reply": {"type": "boolean"},
            "edit_message_id": {"type": "integer",
                                "meaning": "edit of an earlier bot message "
                                           "in place of a new send"},
            "voice": {"type": "boolean",
                      "meaning": "spoken reply for voice/audio input when "
                                 "local Persian TTS models are present; "
                                 "false value: text reply; true value: "
                                 "spoken reply also for text input"},
        },
        "constraints": {
            "reply_channel": "bale",
            "answer_language": "sender_language",
            "forwarded_text_attribution": "not_necessarily_sender_words",
            "reactions_supported": False,
            "secrets_in_replies": False,
            "local_commands_handled_by_bridge":
                ["/start", "/help", "/status", "/ping", "/tokens",
                 "/voice", "/cancel"],
            "reply_button_labels_handled_by_bridge": True,
        },
        "delivery": "daemon",
        "cleanup": "daemon",
    }


def daemon_alive(base: Path) -> bool:
    """True only if the pid's cmdline runs THIS base dir's daemon."""
    pid_file = base / "daemon.pid"
    try:
        pid = int(pid_file.read_text(encoding="utf-8").strip())
        if pid <= 0:
            return False
        proc = Path(f"/proc/{pid}/cmdline")
        if proc.exists():  # Linux
            argv = [a for a in proc.read_bytes()
                    .decode("utf-8", "replace").split("\0") if a]
        else:  # macOS / no /proc
            import subprocess
            out = subprocess.run(
                ["ps", "-p", str(pid), "-o", "command="],
                capture_output=True, text=True, timeout=5)
            if out.returncode != 0:
                return False
            argv = out.stdout.split()
        target = str((base / "run_daemon.py").resolve())
        return any(a == target or
                   (a.endswith("run_daemon.py") and
                    str(Path(a).resolve()) == target) for a in argv[1:])
    except Exception:
        return False


def revive_daemon(base: Path) -> bool:
    """Spawn the daemon detached if heartbeat stale and pid dead."""
    hb = base / "heartbeat"
    try:
        age = time.time() - hb.stat().st_mtime
    except OSError:
        age = float("inf")
    if age < 90 or daemon_alive(base):
        return False
    env = dict(os.environ)
    try:
        subprocess.Popen(
            [sys.executable, "-u", str(base / "run_daemon.py")],
            cwd=str(base), env=env, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True)
    except Exception as e:
        print(f"queue-wake: revive failed: {e}", file=sys.stderr)
        return False
    return True


def main(argv: list[str] | None = None) -> int:
    """Always prints exactly one JSON object on stdout; errors go to
    stderr with {"wake": false} so the scheduler never sees garbage."""
    try:
        return _main(argv)
    except SystemExit as e:  # ConfigError etc: still one JSON object
        print(f"queue-wake: {e}", file=sys.stderr)
        print(json.dumps({"wake": False}))
        return 0
    except Exception as e:
        print(f"queue-wake: {type(e).__name__}: {e}", file=sys.stderr)
        print(json.dumps({"wake": False}))
        return 0


def _main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    keepalive_only = "--keepalive-only" in argv
    cfg = load_config()
    base = cfg.base_dir
    revive_daemon(base)
    if keepalive_only:
        print(json.dumps({"wake": False}))
        return 0
    queue = FileQueue(cfg.queue_path)
    # No busy-wait by default: the Muse hook polls every ~5s anyway,
    # so the silent path stays cheap. HOOK_RECHECK_MS can re-enable a
    # brief recheck window if a slower scheduler is used.
    try:
        recheck_ms = max(0.0, float(os.environ.get("HOOK_RECHECK_MS", "0")))
    except (TypeError, ValueError):
        recheck_ms = 0.0
    deadline = time.time() + recheck_ms / 1000
    claimed: list[str] = []
    while True:
        claimed = queue.claim_pending(cfg.max_workers, cfg.claim_lease_seconds,
                                      cfg.max_claim_attempts)
        if claimed or time.time() >= deadline:
            break
        time.sleep(0.25)
    if not claimed:
        print(json.dumps({"wake": False}))
        return 0
    payload = {"wake": True, "request_ids": claimed,
               "bridge_protocol": bridge_protocol(claimed)}
    wake_cmd = os.environ.get("WAKE_CMD")
    if wake_cmd:
        proc = subprocess.run(["bash", "-c", wake_cmd],
                              input=json.dumps(payload), text=True)
        if proc.returncode != 0:
            for rid in claimed:
                queue.release_claim(rid)
            print("queue-wake: WAKE_CMD failed; claims released",
                  file=sys.stderr)
            print(json.dumps({"wake": False}))
            return 2
        print(json.dumps({"wake": False}))
        return 0
    print(json.dumps(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
