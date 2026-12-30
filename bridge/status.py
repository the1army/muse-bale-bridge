"""Update the live status bubble for a pending request.

Usage (from the bridge directory):
  python3 -m bridge.status <request_id> "⏳ دارم بررسی می‌کنم…"

Writes queue/status/<request_id>.json atomically; the daemon edits
the request's status bubble in place (creating one if none is live),
refreshes the typing indicator, and consumes the file. Also touches
the claim lease, so a status update doubles as the worker heartbeat.
Progress only: the final answer still goes to queue/replies/<id>.json.
"""
from __future__ import annotations

import sys
import time

from .config import load_config
from .queue import FileQueue, atomic_write

STATUS_TEXT_CAP = 500


def write_status(queue: FileQueue, rid: str, text: str) -> None:
    text = " ".join(str(text or "").split())[:STATUS_TEXT_CAP].strip()
    if not rid or "/" in rid or "\\" in rid or rid.startswith("."):
        raise ValueError("bad request id")
    if not text:
        raise ValueError("empty status text")
    atomic_write(queue.status_path(rid),
                 {"text": text, "updated_at": time.time()})
    queue.touch_claim(rid)


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if len(argv) < 2:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    cfg = load_config()
    try:
        write_status(FileQueue(cfg.queue_path), argv[0], " ".join(argv[1:]))
    except ValueError as e:
        print(f"status: {e}", file=sys.stderr)
        return 2
    print("status queued")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
