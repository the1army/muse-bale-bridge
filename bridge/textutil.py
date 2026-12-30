"""Long-message splitting and RTL helpers (pure functions, unit-tested)."""
from __future__ import annotations

import re

# Bale caps text at 4096 chars; 3900 UTF-16 units leaves headroom for
# Markdown-neutralisation ZWNJs. Captions cap at 1024.
TEXT_LIMIT = 3900
CAPTION_LIMIT = 1024
_RLM = "‏"  # right-to-left mark
_RTL_RE = re.compile(r"[֐-׿؀-ۿݐ-ݿࢠ-ࣿיִ-﷿ﹰ-﻿]")


def utf16_len(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


_ZWNJ = "\u200c"


def escape_bale_markdown(text) -> str:
    """Neutralise Bale Markdown patterns in plain text with an invisible
    ZWNJ after the opening marker (Bale renders every message as its
    Markdown dialect and documents no backslash escape / parse_mode).
    Rich replies opt out explicitly and are sent as-is. Idempotent:
    already-neutralised markers are left alone."""
    s = str(text if text is not None else "")
    s = s.replace("```", "`" + _ZWNJ + "``")
    # Inline code `code` (single backtick, not part of a fence).
    s = re.sub(r"(?<!`)`(?!`)(?!" + _ZWNJ + r")([^`\n]+)`(?!`)",
               "`" + _ZWNJ + r"\1`", s)
    # Bold/italic **x** *x* __x__ _x_, including right after punctuation
    # like (*bold*) or «*bold*».
    s = re.sub(
        r"(^|[\s(\[{<\"'«])(\*{1,2}|_{1,2})(?=[^\s*_" + _ZWNJ + r"])"
        r"([^\n]*?[^\s*_])\2(?=$|[\s.,!?;:،؛؟)\]}>\"'»])",
        lambda m: m.group(1) + m.group(2) + _ZWNJ + m.group(3) + m.group(2),
        s)
    s = re.sub(r"\[(?!" + _ZWNJ + r")([^\[\]\n]*)\]\(",
               "[" + _ZWNJ + r"\1](", s)
    return s


def escaped_utf16_len(text: str) -> int:
    return utf16_len(escape_bale_markdown(text))


def _hard_split(text: str, limit: int) -> list[str]:
    """Split a single over-long run on UTF-16 boundaries (never mid-pair)."""
    out, cur, cur_len = [], [], 0
    for ch in text:
        n = 2 if ord(ch) > 0xFFFF else 1
        if cur_len + n > limit and cur:
            out.append("".join(cur))
            cur, cur_len = [], 0
        cur.append(ch)
        cur_len += n
    if cur:
        out.append("".join(cur))
    return out


def _fits(text: str, limit: int) -> bool:
    """Chunk fits raw AND after Markdown-neutralisation (escape adds
    ZWNJs, so a raw-fitting chunk can still overflow Bale's cap)."""
    return utf16_len(text) <= limit and escaped_utf16_len(text) <= min(limit, 4096)


def _hard_split_escaped(text: str, limit: int) -> list[str]:
    out, cur = [], ""
    for ch in text:
        if cur and not _fits(cur + ch, limit):
            out.append(cur)
            cur = ch
        else:
            cur += ch
    if cur:
        out.append(cur)
    return out


def split_text(text: str, limit: int = TEXT_LIMIT) -> list[str]:
    """Split into <=limit UTF-16-unit chunks, preferring paragraph, then
    line, then word boundaries. Chunks also fit after Markdown
    neutralisation, so escaped text never exceeds Bale's 4096 cap.
    Code fences are kept intact when a whole fence fits in one chunk;
    an over-long fence is hard-split (readable, never lost).
    Empty input -> [''] so callers always send something."""
    if not text:
        return [""]
    if _fits(text, limit):
        return [text]
    chunks: list[str] = []
    cur = ""
    # Split keeping separators so paragraphs stay readable.
    parts = re.split(r"(\n\n+|\n)", text)
    tokens: list[str] = []
    for part in parts:
        if _fits(part, limit):
            tokens.append(part)
        else:
            for word in re.split(r"( )", part):
                if _fits(word, limit):
                    tokens.append(word)
                else:
                    tokens.extend(_hard_split_escaped(word, limit))
    for tok in tokens:
        if cur and not _fits(cur + tok, limit):
            chunks.append(cur.rstrip("\n"))
            cur = tok.lstrip("\n") if tok.strip() else ""
            if cur and not _fits(cur, limit):
                pieces = _hard_split_escaped(cur, limit)
                chunks.extend(pieces[:-1])
                cur = pieces[-1] if pieces else ""
        else:
            cur += tok
    if cur.strip():
        chunks.append(cur.rstrip("\n"))
    return [c for c in chunks if c != ""] or [""]


def truncate_caption(text: str | None, limit: int = CAPTION_LIMIT) -> str | None:
    """Truncate so the caption fits AFTER Markdown neutralisation too."""
    if not text:
        return None
    if _fits(text, limit):
        return text
    lo, hi = 0, len(text)
    while lo < hi:  # longest prefix whose escaped form + ellipsis fits
        mid = (lo + hi + 1) // 2
        if escaped_utf16_len(text[:mid].rstrip() + "…") <= limit:
            lo = mid
        else:
            hi = mid - 1
    return text[:lo].rstrip() + "…"


def rtl_wrap(text: str) -> str:
    """Prefix RTL lines with an RLM so Persian/Arabic/Hebrew paragraphs
    render right-to-left even when they start with Latin/digits/emoji.
    Latin-only lines are left untouched."""
    if not text:
        return text
    lines = []
    for line in text.split("\n"):
        if line and not line.startswith(_RLM) and _RTL_RE.search(line):
            line = _RLM + line
        lines.append(line)
    return "\n".join(lines)
