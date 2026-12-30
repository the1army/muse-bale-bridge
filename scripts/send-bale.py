#!/usr/bin/env python3
"""Compatibility sender for cron/proactive sends on the Bale bridge v2.

    python3 scripts/send-bale.py text <chat_id> --for <key> '<text>'
    python3 scripts/send-bale.py file <chat_id> --for <key> <path> [caption]

Exactly-once per --for key: the key is reserved under a file lock
BEFORE the API call and persisted in state/send-bale-replied.json
next to config.json; a second call with the same key is refused
(exit 3, nothing sent). If Bale definitively rejects the send the
reservation is released so a later retry may succeed.

Runs from the runtime directory (config.json there); also finds
config.json next to this script's parent directory, or $BRIDGE_CONFIG.
The bot token is never read here directly: config holds the Secure
Vault marker and bridge.bale resolves the surrogate per call.
Text/captions are Markdown-neutralised (plain text). File sends are
locked to the configured attachment_root (outbox/), like the daemon.
Only allowlisted private chats may be sent to.
"""
from __future__ import annotations

import fcntl
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from bridge.bale import BaleClient  # noqa: E402
from bridge.config import load_config  # noqa: E402
from bridge.textutil import split_text, truncate_caption  # noqa: E402

KIND_BY_EXT = {".jpg": "photo", ".jpeg": "photo", ".png": "photo",
               ".webp": "photo", ".ogg": "voice", ".mp3": "audio",
               ".m4a": "audio", ".mp4": "video", ".gif": "animation"}


def _config_path() -> Path:
    env = os.environ.get("BRIDGE_CONFIG")
    if env:
        return Path(env)
    for cand in (Path.cwd() / "config.json", ROOT / "config.json"):
        if cand.exists():
            return cand
    return ROOT / "config.json"


def _parse(argv: list[str]) -> tuple[str, int, str, list[str]]:
    if len(argv) < 2 or argv[0] not in ("text", "file"):
        raise ValueError(__doc__)
    kind = argv[0]
    try:
        chat_id = int(argv[1])
    except ValueError:
        raise ValueError("chat_id must be an integer")
    # Flags only BEFORE the message text/path: a "--for" inside the
    # text is literal text, never a second key.
    key, i = None, 2
    while i < len(argv) and argv[i] == "--for":
        if key is not None:
            raise ValueError("duplicate --for flag")
        if i + 1 >= len(argv):
            raise ValueError("--for needs a key value")
        key = argv[i + 1]
        i += 2
    rest = argv[i:]
    if not key:
        raise ValueError("--for <key> is required (exactly-once guard)")
    if not rest:
        raise ValueError("missing text/path")
    return kind, chat_id, key, rest


def main(argv: list[str] | None = None) -> int:
    try:
        kind, chat_id, key, rest = _parse(list(sys.argv[1:] if argv is None else argv))
    except ValueError as e:
        print(str(e), file=sys.stderr)
        return 2
    cfg = load_config(_config_path())
    if not cfg.chat_allowed(chat_id):
        print(f"refused: chat {chat_id} is not an allowlisted private chat",
              file=sys.stderr)
        return 2

    state_dir = cfg.base_dir / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    state_path = state_dir / "send-bale-replied.json"
    lock_path = state_dir / "send-bale.lock"
    with open(lock_path, "w") as lock_f:
        fcntl.flock(lock_f, fcntl.LOCK_EX)
        if state_path.exists():
            try:
                replied = json.loads(state_path.read_text(encoding="utf-8"))
                if not isinstance(replied, dict):
                    raise ValueError("state is not an object")
            except Exception as e:
                # Fail closed: resetting corrupt state would break
                # exactly-once and could re-send. Keep the file.
                print(json.dumps({"ok": False, "for": key,
                                  "error": f"corrupt replied-state "
                                           f"({type(e).__name__}); "
                                           f"refusing to send"}))
                return 1
        else:
            replied = {}
        if key in replied:
            print(json.dumps({"ok": False, "for": key,
                              "error": "duplicate refused (already sent)"}))
            return 3
        replied[key] = {"status": "sending", "chat_id": chat_id}
        tmp = state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(replied, ensure_ascii=False), encoding="utf-8")
        os.chmod(tmp, 0o600)
        tmp.replace(state_path)

        client = BaleClient(
            cfg.bot_token,
            max_upload_bytes=cfg.max_upload_mb * 1024 * 1024)
        result: dict = {"ok": False}
        chunks_sent = 0
        try:
            if kind == "text":
                text = " ".join(rest)
                for chunk in split_text(text):
                    result = client.send_message(chat_id, chunk)
                    if not result.get("ok"):
                        break
                    chunks_sent += 1
            else:
                p = Path(rest[0]).expanduser()
                if not p.is_absolute():
                    p = (Path.cwd() / p)
                p = p.resolve()
                root = cfg.attachment_path
                if root not in p.parents or not p.is_file():
                    print("refused: file must exist under attachment_root "
                          f"({root})", file=sys.stderr)
                    replied.pop(key, None)
                    tmp.write_text(json.dumps(replied, ensure_ascii=False),
                                   encoding="utf-8")
                    tmp.replace(state_path)
                    return 2
                if p.stat().st_size > cfg.max_upload_mb * 1024 * 1024:
                    print("refused: file exceeds max_upload_mb "
                          f"({cfg.max_upload_mb} MB)", file=sys.stderr)
                    replied.pop(key, None)
                    tmp.write_text(json.dumps(replied, ensure_ascii=False),
                                   encoding="utf-8")
                    tmp.replace(state_path)
                    return 2
                caption = truncate_caption(" ".join(rest[1:]) or None)
                result = client.send_file(
                    chat_id, KIND_BY_EXT.get(p.suffix.lower(), "document"),
                    p, caption=caption)
        except Exception as e:  # ambiguous: keep reservation, no duplicate
            print(json.dumps({"ok": False, "for": key,
                              "error": f"send uncertain: {type(e).__name__}"}))
            return 1
        if result.get("ok"):
            replied[key] = {"status": "sent", "chat_id": chat_id,
                            "message_id": (result.get("result") or {}).get("message_id")}
            tmp.write_text(json.dumps(replied, ensure_ascii=False),
                           encoding="utf-8")
            os.chmod(tmp, 0o600)
            tmp.replace(state_path)
            print(json.dumps({"ok": True, "for": key,
                              "message_id": replied[key]["message_id"]}))
            return 0
        # Release the key ONLY on a definitive 4xx rejection (nothing
        # delivered, retry may succeed). Network errors, 5xx and
        # exhausted 429 are ambiguous: keep the reservation so a retry
        # can never double-send. Partial multi-chunk sends also keep it.
        code = result.get("error_code")
        definitive = (isinstance(code, int) and 400 <= code < 500
                      and code != 429 and not result.get("network_error")
                      and chunks_sent == 0 and not result.get("partial"))
        if definitive:
            replied.pop(key, None)
            tmp.write_text(json.dumps(replied, ensure_ascii=False),
                           encoding="utf-8")
            tmp.replace(state_path)
        else:
            replied[key] = {"status": "uncertain", "chat_id": chat_id,
                            "chunks_sent": chunks_sent}
            tmp.write_text(json.dumps(replied, ensure_ascii=False),
                           encoding="utf-8")
            os.chmod(tmp, 0o600)
            tmp.replace(state_path)
        print(json.dumps({"ok": False, "for": key,
                          "error": result.get("description", "send failed"),
                          "key_released": definitive}))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
