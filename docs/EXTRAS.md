# Extras: voice transcription, status panel, one-click install

Additive modules/scripts around the core bridge. The daemon calls
transcription in-process before a request is claimed; the queue file
format only gains optional fields, so existing queue readers keep
working unchanged. Sleep-wake and the full Cloudflare relay are
documented in `docs/SLEEP-WAKE.fa.md`.

## 1. Voice auto-transcription (`bridge/transcribe.py`)

When a voice / audio / video-note message arrives, the transcript is
added to the request file as `transcript` (+ `transcript_status`,
`transcript_backend`) and merged into `text` as
`[voice transcript] ...` after any caption, so it is present in the
request text.

**No new paid key.** Backends, in `auto` order:

| Backend | Needs | Notes |
|---|---|---|
| `tinyasr` | `install.sh --stt` (explicit consent) | Local TinyASR en-fa (Persian+English) in `.venv-stt`, models in `models/tinyasr/` (~32 MB, SHA-256 verified at install). Fully offline after install; voice notes are understood and answered in text. TinyASR is GPL-3.0-or-later and is not bundled in this repo |
| `command` | `BRIDGE_TRANSCRIBE_CMD` set | Any local command (whisper.cpp, vosk, a script). `{file}`/`{lang}` placeholders; stdout = transcript text or `{"text": ...}` JSON |
| `faster-whisper` | `pip install faster-whisper` | Fully local; first run downloads the model (`BRIDGE_TRANSCRIBE_MODEL`, default `base`; `small` is better for Persian) |
| `whisper` | `whisper` CLI on PATH (openai-whisper) | Fully local; first run downloads the model |
| `api` | Explicit opt-in + a key you **already** have | `BRIDGE_TRANSCRIBE_BACKEND=api` with `GROQ_API_KEY` or `OPENAI_API_KEY` in the environment. `auto` never picks this: audio is never sent to a third party just because a key is lying around |

Check what you have:

```bash
python3 -m bridge.transcribe --check     # {"backend": ..., "detail": ...}
python3 -m bridge.transcribe voice.ogg   # one file -> transcript
```

Honest state on a bare install: if none of the above is present, the
backend is `unavailable`, the request keeps its voice file path exactly
as before, and `transcript_status: "unavailable"` records why. Nothing
fails silently and nothing is sent anywhere.

Set `BRIDGE_TRANSCRIBE_LANG=fa` to hint Persian (unset = auto-detect).
Timeout/size caps: `BRIDGE_TRANSCRIBE_TIMEOUT` (300s),
`BRIDGE_TRANSCRIBE_MAX_MB` (25).

### Wiring

The daemon transcribes voice/audio in-process after download and
before the request becomes claimable, so there is no race with the
wake hook. A standalone watcher also exists for installs that prefer
it:

```bash
python3 -m bridge.transcribe --watch            # poll queue/ every 1s
python3 -m bridge.transcribe --watch --once     # cron / one pass
```

The watcher enriches request files atomically, writes a
`queue/media/<id>.transcript.txt` sidecar, never resurrects a
delivered/deleted request and skips requests that already have a
reply.

## 2. Local-only status panel (`bridge/status_panel.py`)

```bash
python3 -m bridge.status_panel            # http://127.0.0.1:8765
python3 -m bridge.status_panel --port 9000
python3 -m bridge.status_panel --json     # one-shot, no server
```

- **Loopback only**: a non-loopback `--host` is refused, always. The
  panel has no auth of its own; use your own authenticated tunnel if
  you need remote access.
- **Read-only**: GET/HEAD only (`/`, `/api/status.json`, `/healthz`).
- **No queue content**: counts and ages only — pending
  requests/replies/outbound, failed/parked, active/stale claims,
  oldest-request age, media file count, daemon alive + heartbeat age,
  log size, transcription backend name. No message text, request ids,
  user/chat ids, usernames, log lines, config values or token are
  ever served. (`config.json` is read only for `queue_dir` /
  `claim_lease_seconds`, and those are not echoed.)

## 3. One-click install (`install.sh`)

```bash
bash install.sh                    # in a clone: config + dirs + tests
bash install.sh --user-id 123456789
BALE_BOT_TOKEN=... bash install.sh --user-id 123456789
# standalone (clones the repo first):
bash install.sh --dir ~/muse-bale-bridge-v2 --user-id 123456789
```

What it does: checks Python 3.10+, gets the code (existing clone /
copy / `git clone`), writes `config.json` (mode 0600) with your
numeric user id and bot token (from `BALE_BOT_TOKEN`, else a
hidden prompt on your own terminal, else `--no-token` placeholder —
the token is never printed or passed in argv), creates queue/outbox
dirs, runs the offline tests, and prints the next steps (start the
daemon, register `hooks/queue-wake.sh` every ~5s).

- Idempotent: an existing `config.json` is kept unless `--force`
  (which backs it up first).
- `--start` launches the daemon in the background; `--systemd`
  installs + enables a systemd `--user` service (Linux). A
  `muse-bale-bridge-v2.service.example` is always generated.
- Linux/macOS. On Windows use WSL (the daemon uses `flock`/`/proc`).

## Tests

```bash
python3 tests/test_bridge.py
python3 tests/test_features.py
python3 tests/test_extras.py    # transcription, panel, installer
python3 tests/test_bale_shim.py
python3 tests/test_sleep_wake.py
python3 tests/test_relay.py
node --test sleep-worker/tests/worker.test.mjs
```

Both are offline: mocked API transport, temp dirs, fake tokens only.
