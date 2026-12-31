"""Typed, validated bridge configuration.

Config is a JSON file (default: <repo>/config.json, gitignored) plus the
BALE_BOT_TOKEN environment override (not needed with the vault marker). Validation is loud: every problem
is listed at startup instead of failing silently later. The token may be a
raw Bot API token (``<digits>:<35 chars>``) or a Muse credential surrogate
(``hsurr:...``); both are accepted everywhere, no string patching needed.
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
TOKEN_RE = re.compile(r"(\d+:[\w-]{30,}|hsurr:[\w:.-]+)")

DEFAULT_COMMANDS = [
    {"command": "start", "description": "شروع"},
    {"command": "help", "description": "راهنما"},
    {"command": "status", "description": "وضعیت پل"},
    {"command": "ping", "description": "تست پل"},
    {"command": "tokens", "description": "مصرف توکن میوز"},
    {"command": "voice", "description": "انتخاب صدای ویس"},
    {"command": "cancel", "description": "لغو درخواست‌های در صف"},
]


class ConfigError(SystemExit):
    """Fatal configuration problem; message lists every error."""


@dataclass
class Config:
    allowed_user_ids: list[int] = field(default_factory=list)
    allowed_chat_ids: list[int] = field(default_factory=list)
    # Multi-user is opt-in: by default exactly ONE allowed user (the
    # owner) is accepted and a longer allowlist is a fatal config error,
    # so adding a second person can never happen by accident. With
    # multi_user=true every allowed user may queue work (awake path
    # only), but only the owner gets /status and chat-wide /cancel;
    # requests carry user_id/is_owner so the worker can tell people
    # apart. The sleep wake-up path is single-owner by design (the
    # worker knows one ALLOWED_USER_ID), so multi_user + sleep is a
    # fatal config error rather than a silent mismatch.
    multi_user: bool = False
    owner_user_id: int | None = None  # default: first allowed_user_ids
    queue_reactions: bool = False    # deprecated/inert: Bale has no reactions
    voice_reply_to_voice: bool = True  # voice in -> spoken voice-note reply
    callback_ack_text: str = ""      # toast shown when a button is tapped
    bot_token: str = "hsurr:custom.bale-bridge"
    queue_dir: str = "./queue"
    attachment_root: str = "outbox"
    rich_rtl: bool = False
    # Live status bubble: sent the moment a message arrives, edited
    # in place by the worker during long work (queue/status/<id>.json
    # or `python3 -m bridge.status`), auto-refreshed with elapsed time
    # every thinking_auto_update_seconds (0 disables the auto part),
    # and deleted just before the final reply. Empty thinking_text
    # disables the initial bubble (a worker status update can still
    # create one on demand).
    thinking_text: str = "⏳ پیامت رسید، دارم جواب می‌دم…"
    thinking_auto_update_seconds: int = 60
    # Last-seen token usage refresh while awake (seconds, 0=off):
    # recorded locally + synced to the sleep worker so /tokens in
    # sleep shows the last recorded figure with its age.
    usage_refresh_seconds: int = 900
    typing_indicator: bool = True
    history_limit: int = 10
    history_char_cap: int = 6000
    batch_quiet_seconds: int = 4
    batch_max_messages: int = 20
    batch_max_chars: int = 20000
    max_claim_attempts: int = 3
    max_download_mb: int = 20
    # Background retry window for a cut/truncated inbound download
    # (seconds, 0 = single attempt). The daemon keeps retrying the
    # whole file with backoff inside this window -- no worker/token
    # involved -- and the status bubble shows the attempt number.
    download_retry_seconds: int = 1800
    max_upload_mb: int = 20
    max_workers: int = 2
    claim_lease_seconds: int = 300
    poll_timeout_seconds: int = 25
    # -- sleep wake-up (email) path, off by default -------------------
    # When enabled, a Cloudflare Worker (sleep-worker/) receives Bale
    # webhook updates while this environment sleeps, queues them in D1
    # and sends a wake email (no message text) to Muse Mail. The local
    # daemon heartbeats the worker and drains its queue on wake.
    # sleep_worker_url is the Worker's public base URL (non-secret).
    # The shared QUEUE_SECRET is NOT in config.json: it lives in
    # secrets.local.json (mode 0600, gitignored) or BALE_QUEUE_SECRET.
    sleep_wake_enabled: bool = False
    sleep_worker_url: str = ""
    # Full relay (optional, needs the sleep worker): the Bale webhook
    # stays armed permanently, updates are pushed to the daemon over
    # a WebSocket to the Worker's Durable Object, and every outbound
    # call/media stream goes through the Worker. The daemon then
    # never connects to tapi.bale.ai and does not need (or use) the
    # bot token: it lives only as a Cloudflare Secret. Turning this
    # off and restarting returns to direct polling (the heartbeat
    # tells the Worker to delete the webhook).
    relay_enabled: bool = False
    sleep_secrets_file: str = "secrets.local.json"
    sleep_heartbeat_seconds: int = 10
    sleep_drain_seconds: int = 15
    bot_commands: list[dict] = field(default_factory=lambda: list(DEFAULT_COMMANDS))
    # Directory the config file lives in; relative paths resolve from here.
    base_dir: Path = REPO

    # -- derived paths -------------------------------------------------
    @property
    def queue_path(self) -> Path:
        p = Path(self.queue_dir).expanduser()
        return p if p.is_absolute() else (self.base_dir / p)

    @property
    def attachment_path(self) -> Path:
        p = Path(self.attachment_root).expanduser()
        return (p if p.is_absolute() else (self.base_dir / p)).resolve()

    def chat_allowed(self, chat_id) -> bool:
        """Outbound/action chats: ONLY an allowed user's private chat
        (chat_id == user_id). Group/channel chats are never served,
        even if listed in allowed_chat_ids (kept for config compat)."""
        return (isinstance(chat_id, int) and not isinstance(chat_id, bool)
                and chat_id in set(self.allowed_user_ids))

    def user_allowed(self, user_id) -> bool:
        return (isinstance(user_id, int) and not isinstance(user_id, bool)
                and user_id in set(self.allowed_user_ids))

    @property
    def owner_id(self) -> int | None:
        if self.owner_user_id is not None:
            return self.owner_user_id
        return self.allowed_user_ids[0] if self.allowed_user_ids else None

    def is_owner(self, user_id) -> bool:
        return user_id is not None and user_id == self.owner_id


_KNOWN = {f for f in Config.__dataclass_fields__} - {"base_dir"}


def load_config(path: str | Path | None = None) -> Config:
    """Load + validate config. Missing file -> defaults (validation then
    fails loudly); malformed JSON is fatal, never a silent fallback."""
    cfg_path = Path(path or os.environ.get("BRIDGE_CONFIG") or REPO / "config.json")
    data: dict = {}
    if cfg_path.exists():
        try:
            data = json.loads(cfg_path.read_text(encoding="utf-8"))
        except Exception as e:
            raise ConfigError(
                f"FATAL: config {cfg_path} is not valid JSON: {e}. "
                "Fix it (see config.example.json) and restart.")
        if not isinstance(data, dict):
            raise ConfigError(f"FATAL: config {cfg_path} must contain a JSON object.")
        unknown = sorted(set(data) - _KNOWN)
        if unknown:
            print(f"WARNING: unknown config keys ignored: {unknown}", flush=True)
        data = {k: v for k, v in data.items() if k in _KNOWN}
    cfg = Config(**data, base_dir=cfg_path.resolve().parent)
    cfg.bot_token = os.environ.get("BALE_BOT_TOKEN") or cfg.bot_token or ""
    validate(cfg)
    return cfg


def validate(cfg: Config) -> Config:
    errs: list[str] = []
    token_ok = isinstance(cfg.bot_token, str) and bool(
        TOKEN_RE.fullmatch(cfg.bot_token or ""))
    if cfg.relay_enabled is True:
        # Relay mode never uses the token locally; empty is fine and
        # preferred. A present-but-malformed value is still an error
        # so a typo cannot silently break a later rollback.
        if cfg.bot_token and not token_ok:
            errs.append(
                "bot_token is malformed: in relay mode leave it empty "
                "(the token lives only as a Cloudflare Secret), or use "
                "the vault marker 'hsurr:custom.bale-bridge' so direct "
                "rollback keeps working")
    elif not token_ok:
        errs.append(
            "bot_token missing/placeholder/malformed: use the vault marker "
            "'hsurr:custom.bale-bridge' (preferred), BALE_BOT_TOKEN, or a raw "
            "token '<digits>:<30+ chars>' / surrogate 'hsurr:...'")
    for key in ("allowed_user_ids", "allowed_chat_ids"):
        v = getattr(cfg, key)
        if not isinstance(v, list) or any(
                not isinstance(x, int) or isinstance(x, bool) for x in v):
            errs.append(f"{key} must be a list of integer ids (use 123, not \"123\")")
    if isinstance(cfg.allowed_user_ids, list) and not cfg.allowed_user_ids:
        errs.append("allowed_user_ids must be non-empty (your numeric Bale user id)")
    if isinstance(cfg.allowed_user_ids, list) and all(
            isinstance(x, int) and not isinstance(x, bool)
            for x in cfg.allowed_user_ids):
        if any(x <= 0 for x in cfg.allowed_user_ids):
            errs.append("allowed_user_ids must be positive (Bale user ids are)")
        if len(set(cfg.allowed_user_ids)) != len(cfg.allowed_user_ids):
            errs.append("allowed_user_ids contains duplicates")
        if len(cfg.allowed_user_ids) > 1 and cfg.multi_user is not True:
            errs.append(
                "allowed_user_ids has more than one user but multi_user is "
                "not true: the bridge is single-user by default; set "
                "\"multi_user\": true to opt in to multiple users")
    if cfg.owner_user_id is not None and (
            not isinstance(cfg.owner_user_id, int)
            or isinstance(cfg.owner_user_id, bool)
            or (isinstance(cfg.allowed_user_ids, list)
                and cfg.owner_user_id not in cfg.allowed_user_ids)):
        errs.append("owner_user_id must be one of allowed_user_ids")
    if not isinstance(cfg.callback_ack_text, str) \
            or len(cfg.callback_ack_text) > 200:
        errs.append("callback_ack_text must be a string of <=200 chars")
    for key in ("queue_dir", "attachment_root"):
        v = getattr(cfg, key)
        if not isinstance(v, str) or not v.strip():
            errs.append(f"{key} must be a non-empty string")
    if not isinstance(cfg.thinking_text, str) or len(cfg.thinking_text) > 500:
        errs.append("thinking_text must be a string of <=500 chars "
                    "(empty disables the placeholder)")
    for key, lo, hi in (("history_limit", 0, 100), ("history_char_cap", 0, 100000),
                        ("batch_quiet_seconds", 0, 60),
                        ("batch_max_messages", 1, 100),
                        ("batch_max_chars", 100, 200000),
                        ("max_claim_attempts", 1, 20),
                        ("thinking_auto_update_seconds", 0, 3600),
                        ("usage_refresh_seconds", 0, 86400),
                        ("max_download_mb", 1, 100), ("max_upload_mb", 1, 200),
                        ("download_retry_seconds", 0, 3600),
                        ("max_workers", 1, 32), ("claim_lease_seconds", 60, 86400),
                        ("poll_timeout_seconds", 0, 50)):
        v = getattr(cfg, key)
        if not isinstance(v, int) or isinstance(v, bool) or not lo <= v <= hi:
            errs.append(f"{key} must be an integer in [{lo}, {hi}]")
    for key in ("rich_rtl", "typing_indicator", "multi_user",
                "queue_reactions", "voice_reply_to_voice",
                "sleep_wake_enabled", "relay_enabled"):
        if not isinstance(getattr(cfg, key), bool):
            errs.append(f"{key} must be true or false")
    if not isinstance(cfg.sleep_worker_url, str):
        errs.append("sleep_worker_url must be a string")
    elif cfg.sleep_wake_enabled:
        url = cfg.sleep_worker_url.strip()
        if not url.startswith("https://") or " " in url \
                or "<" in url or ">" in url:
            errs.append(
                "sleep_wake_enabled needs sleep_worker_url set to the "
                "deployed Worker's https:// base URL (no placeholders)")
        cfg.sleep_worker_url = url.rstrip("/")
    if not isinstance(cfg.sleep_secrets_file, str) \
            or not cfg.sleep_secrets_file.strip() \
            or cfg.sleep_secrets_file.startswith(("/", "~")) \
            or ".." in Path(cfg.sleep_secrets_file).parts:
        errs.append("sleep_secrets_file must be a relative path inside "
                    "the bridge directory")
    if cfg.relay_enabled is True and cfg.sleep_wake_enabled is not True:
        errs.append(
            "relay_enabled needs sleep_wake_enabled true and "
            "sleep_worker_url set: the relay Worker is the sleep "
            "worker (permanent webhook + Durable Object push)")
    if cfg.sleep_wake_enabled and cfg.multi_user is True:
        errs.append(
            "sleep_wake_enabled cannot combine with multi_user: the "
            "sleep worker serves exactly one owner (ALLOWED_USER_ID); "
            "keep multi_user false, or turn the sleep path off")
    for key, lo, hi in (("sleep_heartbeat_seconds", 5, 60),
                        ("sleep_drain_seconds", 5, 300)):
        v = getattr(cfg, key)
        if not isinstance(v, int) or isinstance(v, bool) or not lo <= v <= hi:
            errs.append(f"{key} must be an integer in [{lo}, {hi}]")
    bc = cfg.bot_commands
    if not isinstance(bc, list) or len(bc) > 100 or any(
            not isinstance(c, dict)
            or not isinstance(c.get("command"), str)
            or not re.fullmatch(r"[a-z0-9_]{1,32}", c["command"])
            or not isinstance(c.get("description"), str)
            or not 1 <= len(c["description"]) <= 256 for c in bc):
        errs.append("bot_commands must be <=100 items of "
                    "[{command: [a-z0-9_]{1,32}, description: 1-256 chars}]")
    elif isinstance(bc, list):
        # Normalise in place: strip extra keys, dedupe by command
        # (first wins) so setMyCommands never sees junk/duplicates.
        seen_cmds: set[str] = set()
        cleaned = []
        for c in bc:
            if c["command"] in seen_cmds:
                continue
            seen_cmds.add(c["command"])
            cleaned.append({"command": c["command"],
                            "description": c["description"]})
        cfg.bot_commands = cleaned
    if errs:
        raise ConfigError("FATAL: invalid bridge config:\n- " + "\n- ".join(errs))
    return cfg
