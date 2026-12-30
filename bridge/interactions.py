"""Inline buttons and reply/forward context for Bale (pure, unit-tested).

Outbound (worker reply / outbound JSON):
  "inline_keyboard": [[{"text": "Yes", "callback_data": "yes"},
                       {"text": "Site", "url": "https://example.com"}]]
                     ("buttons" is accepted as an alias; a bare string
                     button is shorthand for text == callback_data;
                     [] removes the keyboard when editing)
  "edit_message_id": 42   (edit that message's text/keyboard instead
                           of sending a new one)

Inbound: extract_reply_context / extract_forward_context turn the raw
Bale message into small, worker-readable dicts (the full raw update
is still stored in the request), and reaction_diff summarises a
forward/reply context. Nothing here does I/O.
"""
from __future__ import annotations

# Bale has no message reactions; ALLOWED_REACTION_EMOJI stays empty so
# any legacy reaction validation fails closed / is ignored upstream.
ALLOWED_REACTION_EMOJI = frozenset()

BUTTON_ACTIONS = ("callback_data", "url")  # Bale inline buttons
_MAX_ROWS, _MAX_BUTTONS = 100, 100
_MEDIA_KINDS = ("photo", "voice", "audio", "video", "animation",
                "document", "sticker")  # Bale: no video_note field


def _strip_vs(text: str) -> str:
    return text.replace("\ufe0f", "")  # variation selector-16


# -- outbound: inline keyboard -------------------------------------------

def _normalize_button(btn) -> dict:
    if isinstance(btn, str):
        btn = {"text": btn, "callback_data": btn}
    if not isinstance(btn, dict):
        raise ValueError("inline button must be an object or a string")
    text = btn.get("text")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("inline button needs a non-empty 'text'")
    actions = [a for a in BUTTON_ACTIONS if a in btn]
    if len(actions) != 1:
        raise ValueError(
            f"inline button {text!r} needs exactly one of {BUTTON_ACTIONS}")
    action, value = actions[0], btn[actions[0]]
    out: dict = {"text": text}
    if action == "callback_data":
        if not isinstance(value, str) or not 1 <= len(value.encode()) <= 64:
            raise ValueError("callback_data must be 1-64 bytes (UTF-8)")
        out["callback_data"] = value
    elif action == "url":
        if not isinstance(value, str) or not value.startswith(
                ("https://", "http://")):
            raise ValueError("button url must start with https:// or http://")
        out["url"] = value
    # Bale-only extras (style/icon_custom_emoji_id/web_app/...) are
    # not forwarded to Bale.
    return out


def normalize_inline_keyboard(spec) -> dict | None:
    """Validate a keyboard spec -> {"inline_keyboard": [[...]]}.

    None (absent) -> None; [] -> empty keyboard (removal, for edits).
    A row may be a single button instead of a list of buttons."""
    if spec is None:
        return None
    if not isinstance(spec, list) or len(spec) > _MAX_ROWS:
        raise ValueError(f"inline_keyboard must be a list of <={_MAX_ROWS} rows")
    rows, total = [], 0
    for row in spec:
        buttons = row if isinstance(row, list) else [row]
        if not buttons:
            raise ValueError("inline_keyboard row must not be empty")
        total += len(buttons)
        if total > _MAX_BUTTONS:
            raise ValueError(f"inline_keyboard: at most {_MAX_BUTTONS} buttons")
        rows.append([_normalize_button(b) for b in buttons])
    return {"inline_keyboard": rows}


# -- outbound: reaction ----------------------------------------------------

def parse_reaction_spec(spec) -> dict | None:
    """Bale has no message reactions: any reaction spec is inert.

    Returns None so a reply JSON carrying a legacy "reaction" field
    still delivers its text/attachments instead of crashing/parking."""
    return None


# -- inbound: briefs, forward/reply context, reaction diff -----------------

def user_brief(user) -> dict | None:
    if not isinstance(user, dict) or user.get("id") is None:
        return None
    return {k: user[k] for k in ("id", "username", "first_name", "is_bot")
            if user.get(k) is not None}


def chat_brief(chat) -> dict | None:
    if not isinstance(chat, dict) or chat.get("id") is None:
        return None
    return {k: chat[k] for k in ("id", "type", "title", "username")
            if chat.get(k) is not None}


def media_kinds_of(msg: dict) -> list[str]:
    return [k for k in _MEDIA_KINDS if k in msg]


def describe_origin(origin) -> dict | None:
    """MessageOrigin (forward_origin / external_reply.origin) -> brief."""
    if not isinstance(origin, dict) or not origin:
        return None
    out: dict = {"type": origin.get("type")}
    if origin.get("date") is not None:
        out["date"] = origin["date"]
    if origin.get("sender_user"):
        out["from_user"] = user_brief(origin["sender_user"])
    if origin.get("sender_user_name"):
        out["from_name"] = origin["sender_user_name"]  # hidden by privacy
    if origin.get("sender_chat"):
        out["from_chat"] = chat_brief(origin["sender_chat"])
    if origin.get("chat"):
        out["from_chat"] = chat_brief(origin["chat"])
    if origin.get("message_id") is not None:
        out["message_id"] = origin["message_id"]
    if origin.get("author_signature"):
        out["author_signature"] = origin["author_signature"]
    if not any(v is not None for v in out.values()):
        return None
    return out


def extract_forward_context(msg: dict) -> dict | None:
    """Forward origin of a message, or None if it was not forwarded.

    Modern forward_origin first; legacy forward_from* fields (still sent
    by some clients) as fallback."""
    origin = describe_origin(msg.get("forward_origin"))
    if origin:
        if msg.get("is_automatic_forward"):
            origin["is_automatic_forward"] = True
        return origin
    legacy: dict = {}
    if msg.get("forward_from"):
        legacy = {"type": "user", "from_user": user_brief(msg["forward_from"])}
    elif msg.get("forward_from_chat"):
        legacy = {"type": "chat",
                  "from_chat": chat_brief(msg["forward_from_chat"])}
        if msg.get("forward_from_message_id") is not None:
            legacy["message_id"] = msg["forward_from_message_id"]
    elif msg.get("forward_sender_name"):
        legacy = {"type": "hidden_user",
                  "from_name": msg["forward_sender_name"]}
    if legacy:
        if msg.get("forward_date") is not None:
            legacy["date"] = msg["forward_date"]
        if msg.get("forward_signature"):
            legacy["author_signature"] = msg["forward_signature"]
        return legacy
    return None


def extract_reply_context(msg: dict) -> dict | None:
    """What this message replies to: the quoted message (brief), an
    explicit quote selection, and/or an external (other-chat) reply."""
    out: dict = {}
    rm = msg.get("reply_to_message")
    if isinstance(rm, dict):
        sender = user_brief(rm.get("from"))
        out.update({
            "message_id": rm.get("message_id"),
            "text": str(rm.get("text") or rm.get("caption") or "")[:600],
            # Compat: v2 originally exposed reply_to.from as the username.
            "from": (sender or {}).get("username"),
            "from_user": sender,
            "from_chat": chat_brief(rm.get("sender_chat")),
            "date": rm.get("date"),
            "media_kinds": media_kinds_of(rm),
            "is_forwarded": extract_forward_context(rm) is not None,
        })
    quote = msg.get("quote")
    if isinstance(quote, dict) and quote.get("text"):
        out["quote"] = {"text": str(quote["text"])[:600],
                        "position": quote.get("position"),
                        "is_manual": bool(quote.get("is_manual"))}
    external = msg.get("external_reply")
    if isinstance(external, dict):
        out["external"] = {
            "origin": describe_origin(external.get("origin")),
            "chat": chat_brief(external.get("chat")),
            "message_id": external.get("message_id"),
            "media_kinds": media_kinds_of(external),
        }
    if msg.get("reply_to_story"):
        out["story"] = True
    return out or None


def _reaction_key(item) -> tuple:
    if isinstance(item, dict):
        if item.get("type") == "custom_emoji":
            return ("custom_emoji", item.get("custom_emoji_id"))
        if item.get("type") == "paid":
            return ("paid", None)
        return ("emoji", item.get("emoji"))
    return ("emoji", item)


def reaction_brief(reactions) -> list:
    """Sanitised ReactionType list: emoji strings, or small dicts for
    custom/paid reactions."""
    out = []
    for item in reactions or []:
        kind, value = _reaction_key(item)
        if kind == "emoji" and value:
            out.append(value)
        elif kind == "custom_emoji":
            out.append({"custom_emoji_id": value})
        elif kind == "paid":
            out.append({"paid": True})
    return out


def reaction_diff(old, new) -> dict:
    old_keys = {_reaction_key(r) for r in old or []}
    new_keys = {_reaction_key(r) for r in new or []}
    return {"added": reaction_brief(
                [r for r in new or [] if _reaction_key(r) not in old_keys]),
            "removed": reaction_brief(
                [r for r in old or [] if _reaction_key(r) not in new_keys])}


def _who(brief: dict | None) -> str:
    if not brief:
        return "someone"
    if brief.get("username"):
        return f"@{brief['username']}"
    return brief.get("first_name") or brief.get("title") or "someone"


def context_instruction(forward=None, reply=None) -> str:
    """One-line human summary so the worker notices the context even if
    it only skims the request's instruction field."""
    parts = []
    if forward:
        src = (_who(forward.get("from_user") or forward.get("from_chat"))
               if not forward.get("from_name")
               else forward["from_name"])
        parts.append(f"This message was FORWARDED from {src} "
                     f"(origin type: {forward.get('type')}); its text is "
                     "not necessarily the sender's own words.")
    if reply:
        if reply.get("quote"):
            parts.append(f"It replies quoting: {reply['quote']['text']!r}.")
        elif reply.get("text"):
            parts.append(f"It replies to message "
                         f"{reply.get('message_id')} "
                         f"({_who(reply.get('from_user'))}): "
                         f"{reply['text'][:200]!r}.")
        elif reply.get("external"):
            parts.append("It replies to a message from another chat "
                         "(see reply_to.external).")
        elif reply.get("message_id") is not None:
            parts.append(f"It replies to message {reply['message_id']}.")
    return " ".join(parts)
