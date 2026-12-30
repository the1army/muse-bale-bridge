"""Find your numeric Bale user id using your OWN bot (setup helper).

No third-party identification bot is involved: this polls your bot for
up to --timeout seconds (default 300), reads only /start in a private
chat, prints the sender's numeric id LOCALLY, queues nothing and sends
no reply to anyone. It stops after you confirm the id is yours
(interactive terminal) or immediately with --yes.

Usage:
    python3 -m bridge.setup_id            # vault marker / config token
    BALE_BOT_TOKEN=... python3 -m bridge.setup_id --yes

The token is never printed. The last stdout line is `ID=<number>` so
installers can capture it.
"""
from __future__ import annotations

import argparse
import os
import sys
import time

from .bale import BaleClient


def extract_start_id(upd: dict) -> tuple[int, str | None] | None:
    """(user_id, username) for a private-chat /start, else None."""
    msg = upd.get("message") if isinstance(upd, dict) else None
    if not isinstance(msg, dict):
        return None
    chat = msg.get("chat") or {}
    sender = msg.get("from") or {}
    if chat.get("id") != sender.get("id"):
        return None  # private chat only
    text = (msg.get("text") or "").strip()
    if text.split("@")[0] != "/start":
        return None
    uid = sender.get("id")
    if not isinstance(uid, int) or isinstance(uid, bool) or uid <= 0:
        return None
    return uid, sender.get("username")


def find_id(client, timeout: float = 300, confirm=None,
            sleep=time.sleep, now=time.time) -> int | None:
    """Poll until a confirmed /start arrives or the deadline passes.
    Backlog is skipped first so an old /start cannot identify anyone."""
    r = client.call("getUpdates", {"offset": -1, "timeout": 0},
                    timeout=15, retries=0)
    result = r.get("result") if isinstance(r, dict) else None
    if not r.get("ok") or not isinstance(result, list):
        print("setup: could not reach Bale with this bot token.",
              file=sys.stderr)
        return None
    offset = (result[-1]["update_id"] + 1) if result else 0
    deadline = now() + timeout
    print("در بله به بازوی خودت /start بفرست… "
          f"(حداکثر {int(timeout)} ثانیه منتظر می‌مانم)", file=sys.stderr)
    while now() < deadline:
        wait = max(1, min(25, int(deadline - now())))
        r = client.call("getUpdates",
                        {"offset": offset, "limit": 100, "timeout": wait},
                        timeout=wait + 10, retries=0)
        if not isinstance(r, dict) or not r.get("ok"):
            sleep(2)
            continue
        for upd in r.get("result") or []:
            if not isinstance(upd, dict):
                continue
            uid = upd.get("update_id")
            if isinstance(uid, int):
                offset = max(offset, uid + 1)
            found = extract_start_id(upd)
            if not found:
                continue  # anything else: ignored, never answered
            user_id, username = found
            label = f"@{username}" if username else "بدون نام کاربری"
            print(f"آیدی عددی فرستنده: {user_id} ({label})",
                  file=sys.stderr)
            if confirm is None or confirm(user_id, username):
                return user_id
            print("رد شد؛ منتظر /start بعدی می‌مانم…", file=sys.stderr)
    return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=300,
                        help="seconds to wait (default 300)")
    parser.add_argument("--yes", action="store_true",
                        help="accept the first /start without asking")
    args = parser.parse_args(argv)
    token = os.environ.get("BALE_BOT_TOKEN") or "hsurr:custom.bale-bridge"
    client = BaleClient(token)

    def confirm(user_id, username) -> bool:
        if args.yes or not sys.stdin.isatty():
            return True
        answer = input("این آیدی خودت است؟ [y/N] ").strip().lower()
        return answer in ("y", "yes", "بله")

    user_id = find_id(client, timeout=max(10, args.timeout),
                      confirm=confirm)
    if user_id is None:
        print("setup: no confirmed /start received in time.",
              file=sys.stderr)
        return 1
    print(f"ID={user_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
