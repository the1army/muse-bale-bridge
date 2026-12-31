"""Health/status CLI: python3 -m bridge.health [--json]

Reports config validity (never the token), daemon pid/heartbeat age,
and queue depths. Exit 0 = healthy, 1 = daemon down/stale, 2 = bad config.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path

from .config import ConfigError, load_config
from .hook import daemon_alive
from .queue import FileQueue


def health() -> tuple[dict, int]:
    try:
        cfg = load_config()
    except ConfigError as e:
        return {"ok": False, "error": str(e)}, 2
    base = cfg.base_dir
    queue = FileQueue(cfg.queue_path)
    hb = base / "heartbeat"
    try:
        hb_age = round(time.time() - hb.stat().st_mtime, 1)
    except OSError:
        hb_age = None
    alive = daemon_alive(base)
    # Parked-notice counts without parsing every (possibly large)
    # parked payload: scan names with scandir and read only the
    # head+tail window where the notice record lives.
    _failed = []
    _notice_pending = _notice_failed = 0
    _state_re = re.compile(rb'"_park_notice"\s*:\s*\{[^}]*?"state"\s*:\s*"(\w+)"')
    try:
        _entries = list(os.scandir(queue.dir / "failed"))
    except OSError:
        _entries = []
    for _e in _entries:
        if not _e.name.endswith(".json") or not _e.is_file():
            continue
        _failed.append(_e.name)
        _st = None
        try:
            with open(_e.path, "rb") as _fh:
                _head = _fh.read(65536)
                _fh.seek(0, os.SEEK_END)
                _size = _fh.tell()
                if _size > 65536:
                    _fh.seek(max(65536, _size - 65536))
                    _tail = _fh.read(65536)
                else:
                    _tail = b""
            _m = _state_re.search(_head) or _state_re.search(_tail)
            _st = _m.group(1).decode() if _m else None
        except OSError:
            _st = None
        _notice_pending += _st in ("pending", "sending")
        _notice_failed += _st == "failed"
    _quarantined = len(list(
        (queue.dir / "failed" / "quarantine").glob("*.json")))
    info = {
        "ok": bool(alive and hb_age is not None and hb_age < 90),
        "daemon_alive": alive,
        "heartbeat_age_seconds": hb_age,
        "pending_requests": len(queue.pending_requests()),
        "pending_replies": len(queue.pending_replies()),
        "pending_outbound": len(queue.pending_outbound()),
        "active_claims": queue.active_claims(cfg.claim_lease_seconds),
        "failed_parked": len(_failed),
        "park_notice_pending": _notice_pending,
        "park_notice_failed": _notice_failed,
        "park_quarantined": _quarantined,
        "rich_rtl": cfg.rich_rtl,
        "relay_enabled": cfg.relay_enabled,
        "sleep_wake_enabled": cfg.sleep_wake_enabled,
        "allowed_users": len(cfg.allowed_user_ids),
    }
    return info, 0 if info["ok"] else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="bridge.health", description="Bale bridge health/status")
    parser.add_argument("--json", action="store_true",
                        help="print JSON instead of key: value lines")
    args = parser.parse_args(argv)
    info, code = health()
    if args.json:
        print(json.dumps(info, ensure_ascii=False))
    else:
        for k, v in info.items():
            print(f"{k}: {v}")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
