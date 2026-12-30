"""Wake hook + daemon keepalive (Python; replaces the 397-line bash v1).

Register with the agent scheduler every ~5 seconds. Each run:
  1. revives the daemon if its heartbeat is stale and no live pid exists
     (never spawns a second poller: the daemon flock is the guard),
  2. atomically claims up to max_workers pending requests (lease-based,
     stale claims recovered, media-pending skipped),
  3. prints exactly one JSON object: {"wake": false} or
     {"wake": true, "request_ids": [...], "instruction": "..."}.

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

WORKER_INSTRUCTION = (
    "Bale bridge request(s) {ids} from the owner (private chat, allowlisted "
    "owner). For each id: touch queue/claims/<id>.claim immediately and at "
    "least every 60 seconds while working. A live status bubble is already "
    "in the chat: you MUST update that same bubble with "
    "`python3 -m bridge.status <id> \"⏳ <current stage in Persian>…\"` "
    "immediately after reading the request whenever the work may take "
    "more than ~20 seconds (tools, research, delegation, waiting) — "
    "BEFORE starting/delegating any long step, again at every stage "
    "change, and refresh it about every minute during a long wait, so "
    "the owner always sees what you are doing and never thinks the "
    "message was lost; if unsure whether it will be quick, update it. "
    "Never send progress as a second message; skip only truly "
    "immediate answers. Read queue/requests/<id>.json "
    "(kind: message | callback_query; text, media path/media_items, "
    "history of previous messages in this chat, batch messages, "
    "instruction, reply_to, forward/is_forwarded, callback, user_id/"
    "is_owner, raw update). Forwarded text is not necessarily the "
    "sender's own words. Answer in the sender's language (usually "
    "Persian); write the reply atomically (tmp file + rename) to "
    "queue/replies/<id>.json as {{\"text\": \"...\", \"rich\": false}} "
    "— optionally \"attachments\": [{{\"type\": "
    "\"photo|voice|video|document\", \"file_path\": \"<path under "
    "outbox/>\"}}], \"inline_keyboard\": [[{{\"text\": \"Yes\", "
    "\"callback_data\": \"yes\"}}]] (taps return as callback_query "
    "requests; Bale buttons support callback_data and url only), "
    "\"quote_reply\": true, or \"edit_message_id\": <id> with "
    "text/inline_keyboard to edit a bot message instead of sending. "
    "\"rich\": false (default) sends plain text with Bale Markdown "
    "neutralised; \"rich\": true sends your text as Bale Markdown "
    "as-is. Bale has NO message reactions: never include a reaction "
    "field. If the request came in as voice/audio, your text reply may "
    "be spoken back as a voice note when local Persian TTS models are "
    "installed (keep it short and speakable; otherwise text is sent) "
    "— set \"voice\": false to force text, or \"voice\": true to "
    "speak a text request too. Local commands /start /help /status "
    "/ping /tokens /voice /cancel and the 2x2 reply-button labels are "
    "answered by the bridge and never queued. "
    "Before writing a reply, re-read queue/edits/<id>.json if it "
    "exists: it holds message edits that arrived while you worked; "
    "answer the corrected text, once. "
    "The daemon delivers the reply and cleans up. Never put secrets "
    "in replies.")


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
               "instruction": WORKER_INSTRUCTION.format(ids=", ".join(claimed))}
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
