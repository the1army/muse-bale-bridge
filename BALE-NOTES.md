# Muse Bale bridge v2 — notes

Private bridge between the owner and their Muse on Bale
(see `LICENSE` for the MIT licence).

## Architecture (awake by default, optional sleep wake-up)

```
Bale ──getUpdates long-poll──▶ daemon (run_daemon.py)
                                  │ queue/requests/<id>.json
                    Muse hook every ~5s: bridge.hook claims + wakes worker
                                  │ queue/replies/<id>.json (atomic)
Bale ◀──sendMessage/sendFile── daemon
```

- Daemon long-polls `https://tapi.bale.ai/bot<token>/getUpdates`
  with only `offset`/`limit`/`timeout`. Offset persists only after an
  update is durably handled; `update_id`s are deduped (persisted), so
  redelivery never double-answers. A poison update is acked after 3
  handling failures. Single instance via flock.
- Only `allowed_user_ids` in their **private chat**
  (`chat_id == user_id`) are served. Strangers, groups and channels
  are ignored silently, even if a chat id is listed in
  `allowed_chat_ids` (kept only for config compatibility).
  Single-user by default; a second allowlisted user is a fatal
  config error unless `multi_user: true` (still private chats only,
  awake path only — combining multi_user with the sleep path is a
  fatal config error, the sleep worker serves one owner).
- Local commands answered by the daemon, never queued:
  `/start` `/help` `/status` `/ping` `/tokens` `/voice` `/cancel`.
  Forwarded commands are queued as normal forwarded messages.
- Persistent 2x2 reply keyboard
  (🏓 پینگ / 📊 وضعیت / 🪙 مصرف توکن ها / 🛑 لغو) rides local command
  replies and final delivered replies, so it stays in the client.
  Button labels map locally to `/ping` `/status` `/tokens` `/cancel`
  and are never queued or wake the agent; a forwarded button label
  queues as a normal forwarded message. Worker inline keyboards win
  over the reply keyboard on the same message (one markup per
  message); the thinking placeholder carries no reply keyboard, so
  deleting it cannot drop the 2x2. `/tokens` is owner-only, runs
  `subscription-status status` in a coalescing background thread
  (script only, no model), and replies in Persian with weekly/extra
  usage; concurrent presses share one fetch and one reply per chat.
- While a request is pending: typing indicator refreshed every 4s
  (Bale typing lasts ~6s) plus a thinking placeholder message
  (`thinking_text`, Persian by default) with an inline glass cancel
  button (`__cancel__`, handled locally like `/cancel`), deleted on
  delivery. The worker edits that same bubble during long work via
  `python3 -m bridge.status <rid> "⏳ …"` (queue/status/<rid>.json,
  consumed by the daemon's 1s status loop; creates the bubble on
  demand if none is live), and the daemon auto-refreshes a stale
  bubble with elapsed time every `thinking_auto_update_seconds`
  (default 60, 0 disables), preserving the worker's stage line. The
  sleep worker sends the bubble immediately on queueing and stores
  `status_message_id` in D1; the daemon adopts it on drain (orphan
  bubbles from merged/redelivered updates are deleted). The
  placeholder mapping persists in `thinking.json` (atomic, 0600);
  a startup sweep removes orphan bubbles and turns parked requests'
  bubbles into a clear failure reason. Live bubbles are kept.
- Consecutive messages batch after a short quiet window
  (`batch_quiet_seconds`, default 4; caps 20 messages / 20000 chars)
  into one request/one reply; media order and captions are kept in
  `media_items` (`media` stays the first item). Batches are persisted
  to `queue/batches/<rid>.json` on every append, before the offset /
  sleep cloud ack moves, and flushed on startup recovery, so a crash
  inside the quiet window loses nothing. Local commands and
  cancel stay immediate; cancel also discards a buffered batch.
- Conversation history is local only (`history.jsonl` next to the
  queue): the previous messages of the same user/chat (default max
  10 messages / 6000 chars) ride each request as `history`.
  Forwarded text and local commands are never recorded.
- Worker failure recovery: each claim is a persisted attempt
  (`_claim_attempts`); after `max_claim_attempts` (default 3) the
  request is parked in `queue/failed` with a reason, tombstoned so a
  late reply never sends, and the queue moves on.
- Edited messages: queued text is replaced in place; an edit during
  execution is recorded in `queue/edits/<id>.json` for the worker to
  re-read before replying; edits after the answer are ignored.
- Awake-only by default: while Muse sleeps, messages stay in Bale
  (last 2000 updates, 24h) and are answered on wake. The optional
  sleep wake-up path (`sleep_wake_enabled`, `sleep-worker/`,
  `bridge/sleep_sync.py`, docs/SLEEP-WAKE.fa.md) adds a Cloudflare
  Worker + D1 queue + wake email mirroring muse-telegram-bridge:
  heartbeat lease 35s arms the Bale webhook (secret in URL path —
  Bale has no webhook secret header), local commands are answered
  by the worker without waking the model, and the daemon reclaims
  polling (deleteWebhook) and drains the cloud queue on wake.

## Bale differences handled

- Host `tapi.bale.ai` everywhere, including file download
  (`/file/bot<token>/<file_path>`, 20 MB download cap default).
  Client module: `bridge/bale.py` (`BaleClient`).
- Token: config holds the Secure Vault marker
  `hsurr:custom.bale-bridge` (default in code and
  `config.example.json`). The real surrogate is resolved per call via
  `dynamic_credentials` (60s cache) and inserted **raw** as one URL
  path segment — URL-quoting it breaks proxy substitution (404).
  `BALE_BOT_TOKEN` env can override for non-Muse installs; the raw
  token must never be written to files/chat/logs. Log scrubbing of
  token/surrogate shapes is preserved.
- `getUpdates`: only `offset`/`limit`/`timeout` (no
  `allowed_updates`). Update types handled: `message`,
  `edited_message` (applied as above), `callback_query`;
  `pre_checkout_query` logged/ignored. No `message_reaction`.
- No reactions: inbound reaction-shaped updates are ignored;
  a reply JSON carrying a legacy `"reaction"` field is inert —
  text/attachments still deliver, a reaction-only reply succeeds
  silently with no API call. `queue_reactions` config is deprecated
  and inert. Worker instruction no longer asks for reactions.
- No `parse_mode`, no chat menu button, no command scopes:
  `setMyCommands` sends only the single global `commands` list
  (start/help/status/ping/tokens/voice/cancel, Persian descriptions).
- Markdown: Bale renders every message as its Markdown dialect with
  no documented escape, so plain text/captions are neutralised with
  an invisible ZWNJ after opening bold/italic/link/fence markers
  (`bridge.bale.escape_bale_markdown`, same approach as the old
  bridge). Worker replies default `"rich": false` (plain);
  `"rich": true` sends the text as Bale Markdown as-is.
- Reply quoting uses `reply_to_message_id`; `message_thread_id`
  is never sent.
- Inline buttons: `callback_data` and `url` (http/https) only.
  `web_app`, `switch_inline_query*`, `copy_text`, non-http(s) urls
  and unsupported button extras are refused/stripped. The only reply
  keyboard is the daemon's persistent 2x2 local-command keyboard
  (Bale `ReplyKeyboardMarkup` with only the `keyboard` field).
- Forward context from Bale legacy fields
  (`forward_from`/`forward_from_chat`/`forward_from_message_id`/
  `forward_date`/`forward_signature`/`forward_sender_name`);
  A `forward_origin` field is still parsed if present.
- No `video_note` media kind. Photo (largest variant), voice, audio,
  video, animation, document, sticker download to `queue/media/`.
- Upload cap default lowered to 20 MB (`max_upload_mb`); disk
  attachments only from `attachment_root` (`outbox/`), symlink escape
  and sensitive files (config/secrets/keys/history/dotfiles)
  hard-denied even inside outbox. `file_id` re-sends a file already
  on Bale (no local read, Bale enforces its limits); type is
  allowlisted and attachments are capped at 10 per reply.

## Voice (safe defaults)

- `/voice` picker with Persian presets (پریسا/مانا tiny-ava,
  زن فارسی ۲/مرد فارسی tiny-voca, مایا English) is kept.
  `voice_reply_to_voice: true` only ever synthesises **locally**:
  auto backends are `BRIDGE_TTS_CMD` (if configured), local fa models,
  or local Piper. The Muse `/opt/hatch/bin/tts` CLI is explicit-only
  (`BRIDGE_TTS_BACKEND=muse`) and never auto-selected. With no local
  backend installed, synthesis fails honestly and the daemon sends
  the text reply instead — the user always gets an answer.
- To enable real Persian voices (opt-in; the installer asks and
  never downloads anything):
  install the models into `.tts/fa/ava` (tiny-ava-v2.onnx/.json,
  CC BY 4.0 Mehdi Allahyari / OncillaAI — keep attribution) and
  `.tts/fa/voca` (tiny-voca-persian.pt + code, Apache-2.0 lineage),
  and build `.tts/fa-venv` (torch, onnxruntime, soundfile,
  transformers). Alternatives: `BRIDGE_TTS_FA_DIR` /
  `BRIDGE_TTS_FA_PYTHON`, a Piper `.onnx` voice in `.tts/voices/`,
  or `BRIDGE_TTS_CMD`. Check with `python3 -m bridge.tts --check`.
- Transcription (`bridge/transcribe.py`) is wired into the daemon's
  media fill: voice/audio requests get a transcript before queueing.
  `auto` only picks local backends (configured command,
  faster-whisper, whisper CLI; model download only with explicit
  `BRIDGE_TRANSCRIBE_ALLOW_DOWNLOAD=1`, audio itself stays local).
  The OpenAI/Groq API
  backend is used only with explicit `BRIDGE_TRANSCRIBE_BACKEND=api`
  plus a key in the environment; a key merely being present never
  sends audio anywhere. Check with
  `python3 -m bridge.transcribe --check`.

## Configuration

Runtime instance: copy this project to `<install-dir>`,
then create `config.json` there (mode 0600), e.g.:

```json
{
  "allowed_user_ids": [<YOUR_BALE_USER_ID>],
  "allowed_chat_ids": [],
  "bot_token": "hsurr:custom.bale-bridge",
  "queue_dir": "./queue",
  "attachment_root": "outbox",
  "max_download_mb": 20,
  "max_upload_mb": 20,
  "voice_reply_to_voice": true
}
```

`load_config` works with the marker and no env token; relative
`queue_dir`/`attachment_root` resolve from the config file's
directory. `bash install.sh --dir <install-dir>
--user-id <YOUR_BALE_USER_ID>` also writes this config (marker by default)
plus queue/outbox dirs and runs the offline tests.

## Running

```sh
cd <install-dir>
python3 run_daemon.py            # foreground; or let the hook revive it
python3 -m bridge.health         # daemon/queue status (--json)
python3 -m bridge.status_panel   # local-only panel, 127.0.0.1:8765
```

The hook revives a dead daemon (heartbeat stale + pid dead; flock
prevents a second poller), so registering the hook is enough to keep
the bridge up while Muse is awake. `bridge.hook` prints exactly one
JSON object: `{"wake": false}` or
`{"wake": true, "request_ids": [...], "instruction": "..."}`.
`HOOK_RECHECK_MS` now defaults to `0` (no 4.5s busy-wait per poll;
the Muse hook polls every ~5s anyway, so the silent path is cheap).

Muse hook wrapper the main agent should register (poll ~5s):

```bash
#!/usr/bin/env bash
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"
cd "<install-dir>"
out="$(python3 -m bridge.hook)"
if [ "$(printf '%s' "$out" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("wake") is True)')" = "True" ]; then
  wake "bale queue" "$out"
else
  silent "bale queue empty" '{}'
fi
```

Hook prompt for the worker: you are the owner's Muse; the wake payload's
`instruction` is the full worker contract (claim heartbeat every
60s, read `queue/requests/<id>.json`, atomic reply to
`queue/replies/<id>.json`, answer in Bale only, Persian by default,
no reaction field, attachments only under `outbox/`). After a
successful reply write, the worker summary should just say it
replied in Bale — do not repeat the reply in the main chat.

## Proactive sends (scheduled-send shim)

```sh
cd <install-dir>
python3 scripts/send-bale.py text <YOUR_BALE_USER_ID> --for daily-YYYY-MM-DD '<text>'
python3 scripts/send-bale.py file <YOUR_BALE_USER_ID> --for <key> outbox/<file> [caption]
```

Exactly-once per `--for` key (reserved under lock before sending,
persisted in `state/send-bale-replied.json`; duplicates refused with
exit 3, definitive Bale rejections release the key). Plain text is
Markdown-neutralised; files must live under `outbox/`; only
allowlisted private chats. Scheduled jobs can point at this path.

## Tests (offline, mocks only)

```sh
python3 tests/test_bridge.py      # config/queue/client/daemon + Bale checks
python3 tests/test_features.py    # buttons/forward/callback/private-only/voice
python3 tests/test_extras.py      # transcribe/status panel/installer
python3 tests/test_bale_shim.py   # send-bale shim + hook payload
python3 tests/test_sleep_wake.py  # sleep sync client/drain/config
node --test sleep-worker/tests/worker.test.mjs  # sleep worker
# 306 Python checks + 15 worker tests at 1.4.0
```

## Security review

External endpoints in code: `tapi.bale.ai` by default, plus opt-in
transcription API hosts (OpenAI/Groq, explicit backend + key only)
and, only when the sleep path is explicitly enabled, the owner's
Cloudflare Worker and registration-email SMTP server.
`install.sh` standalone mode clones
`github.com/the1army/muse-bale-bridge` by default. No other
network calls; status panel binds loopback only and leaks no queue
content/ids/token. Attachment confinement and log scrubbing
preserved. Worker reply JSON cannot send outside the allowlist,
cannot attach files outside `outbox/`, and cannot trigger reactions
or unsupported buttons.

## Restart

Restart: stop the daemon, wait for the long poll to end (up to ~25s),
then start `run_daemon.py` again from `<install-dir>`.
Never run two pollers on one bot token (Bale 409 conflicts). Messages
sent while the daemon is down stay in Bale (24h) and are picked up on
the next poll from the saved offset.

## Known unverified live behaviours

- Markdown neutralisation rendering in Bale clients (inherited from
  verify bold/link/fence text once live).
- `reply_to_message_id` quoting, inline keyboard rendering/callbacks,
  edit/delete of thinking placeholder, typing refresh cadence.
- Voice/file round-trip, largest-photo download, 20 MB caps,
  `setMyCommands` Persian descriptions in the Bale menu.
- `/voice` sample playback once fa models are installed.
- Duplicate-delivery/restart behaviour against real Bale redelivery.

## Versioning

Semantic versioning: breaking change → major, new feature → minor,
bug fix → patch. Current version: 1.4.0
(`bridge/__init__.py: __version__`). Every update bumps the version
by its importance and gets Persian notes in CHANGELOG.md (and a
GitHub Release when the maintainer publishes one).
