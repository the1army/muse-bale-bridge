#!/usr/bin/env bash
# One-click install for muse-bale-bridge-v2.
#
#   bash install.sh                 # in a clone, or standalone (clones)
#   bash install.sh --user-id 123456789
#   BALE_BOT_TOKEN=... bash install.sh --user-id 123456789
#
# By default config.json gets the Secure Vault marker
# hsurr:custom.bale-bridge (no raw token anywhere). BALE_BOT_TOKEN in
# the environment overrides it for non-Muse installs; it is written
# only to config.json (mode 0600) and never printed.
#
# Flags:
#   --dir DIR       install target (default: this repo, else
#                   ./muse-bale-bridge-v2)
#   --repo URL      clone source when standalone
#                   (default: github.com/the1army/muse-bale-bridge)
#   --user-id ID    your numeric Bale user id (or BRIDGE_USER_ID)
#   --no-token      write the Secure Vault marker (default behaviour)
#   --force         overwrite existing config.json (backs it up first)
#   --skip-tests    skip the offline test suite
#   --systemd       install + enable a systemd --user service (Linux)
#   --start         start the daemon now (background, daemon.log)
#   --stt           understand voice notes: install local TinyASR en-fa
#                   transcription (~32 MB download, SHA-256 verified);
#                   replies stay text unless --voice is also given
#   --no-stt        no transcription install (default without consent)
#   --voice         voice replies on + transcription install (as --stt)
#   --no-voice      voice replies off; voice messages get text replies
#   --find-id       discover your numeric id via your own bot's /start
#   -h, --help      this text
set -euo pipefail
umask 077

REPO_URL="${BRIDGE_REPO_URL:-https://github.com/the1army/muse-bale-bridge}"
TARGET_DIR=""
USER_ID="${BRIDGE_USER_ID:-}"
NO_TOKEN=0
FORCE=0
SKIP_TESTS=0
USE_SYSTEMD=0
START=0
VOICE=""
STT=""
FIND_ID=0
USER_ID_EXPLICIT=0
VOICE_EXPLICIT=0
NO_TOKEN_EXPLICIT=0

usage() { sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'; }

need_value() { [ $# -ge 2 ] && [ -n "$2" ] || { echo "error: $1 needs a value" >&2; exit 2; }; }
while [ $# -gt 0 ]; do
  case "$1" in
    --dir) need_value "$@"; TARGET_DIR="$2"; shift 2 ;;
    --repo) need_value "$@"; REPO_URL="$2"; shift 2 ;;
    --user-id) need_value "$@"; USER_ID="$2"; USER_ID_EXPLICIT=1; shift 2 ;;
    --no-token) NO_TOKEN=1; NO_TOKEN_EXPLICIT=1; shift ;;
    --force) FORCE=1; shift ;;
    --skip-tests) SKIP_TESTS=1; shift ;;
    --systemd) USE_SYSTEMD=1; shift ;;
    --start) START=1; shift ;;
    --stt) STT=1; shift ;;
    --no-stt) STT=0; shift ;;
    --voice) VOICE=1; VOICE_EXPLICIT=1; [ -z "$STT" ] && STT=1; shift ;;
    --no-voice) VOICE=0; VOICE_EXPLICIT=1; shift ;;
    --find-id) FIND_ID=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown flag: $1 (see --help)" >&2; exit 2 ;;
  esac
done

say() { printf '%s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

# --- prerequisites ---------------------------------------------------------
command -v python3 >/dev/null 2>&1 || die "python3 not found (need 3.10+)"
python3 - <<'PY' || die "python3 3.10+ required"
import sys
raise SystemExit(0 if sys.version_info >= (3, 10) else 1)
PY
case "$(uname -s)" in
  Linux|Darwin) ;;
  *) say "warning: untested OS $(uname -s); the daemon uses flock//proc (Linux/macOS). On Windows use WSL." ;;
esac

if [ -n "$USER_ID" ]; then
  case "$USER_ID" in
    *[!0-9]*) die "user id must be a positive integer, got: $USER_ID" ;;
  esac
  [ "$USER_ID" -gt 0 ] 2>/dev/null || die "user id must be > 0, got: $USER_ID"
fi

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SCRIPT_IS_REPO=0
[ -f "$SCRIPT_DIR/bridge/daemon.py" ] && SCRIPT_IS_REPO=1

if [ -z "$TARGET_DIR" ]; then
  if [ "$SCRIPT_IS_REPO" = 1 ]; then TARGET_DIR="$SCRIPT_DIR"
  else TARGET_DIR="$PWD/muse-bale-bridge-v2"; fi
fi
mkdir -p "$TARGET_DIR"
TARGET_DIR="$(cd "$TARGET_DIR" && pwd)"
if [ "$SCRIPT_IS_REPO" = 1 ] && [ "$TARGET_DIR" != "$SCRIPT_DIR" ]; then
  case "$TARGET_DIR/" in
    "$SCRIPT_DIR"/*) die "--dir must not be inside the source repo ($SCRIPT_DIR)" ;;
  esac
fi

# --- get the code ------------------------------------------------------------
if [ "$SCRIPT_IS_REPO" = 1 ] && [ "$TARGET_DIR" != "$SCRIPT_DIR" ]; then
  if [ -f "$TARGET_DIR/bridge/daemon.py" ]; then
    say "updating existing bridge code in $TARGET_DIR (config/queue/state preserved)"
  else
    say "copying bridge to $TARGET_DIR"
  fi
  python3 - "$SCRIPT_DIR" "$TARGET_DIR" <<'PY'
import shutil, sys
from pathlib import Path
src, dst = Path(sys.argv[1]), Path(sys.argv[2])
# Never copy private/runtime data into a fresh install: config, queue,
# history, thinking state, secrets, models, venvs, local service file,
# implementation reports or backups stay behind.
ignore = shutil.ignore_patterns(
    ".git", "queue", "outbox", "config.json", "config.json.bak.*",
    "daemon.log", "daemon.pid",
    "daemon.instance.lock", "heartbeat", "state.json", "cancelled.json",
    "history.jsonl", "thinking.json", "status_cleanup.json",
    "status_finished.json",
    "usage_last.json",
    "voice_prefs.json",
    "secrets.local.json", "IMPLEMENTATION-REPORT.fa.md",
    "muse-bale-bridge-v2.service.local", ".env", ".env.*",
    ".tts", ".venv-stt", "models", "wrangler.toml", ".wrangler",
    "__pycache__", "*.pyc", "state")
shutil.copytree(src, dst, ignore=ignore, dirs_exist_ok=True)
PY
elif [ -f "$TARGET_DIR/bridge/daemon.py" ]; then
  say "using existing bridge in $TARGET_DIR"
else
  command -v git >/dev/null 2>&1 || die "git not found (needed to clone $REPO_URL)"
  say "cloning $REPO_URL -> $TARGET_DIR"
  git clone --depth 1 "$REPO_URL" "$TARGET_DIR"
fi
cd "$TARGET_DIR"

# --- who may talk to the bot -------------------------------------------------
# No third-party identification bot: the setup helper polls YOUR bot,
# reads only a private /start, prints the sender id locally, queues
# nothing and answers nobody.
if [ -z "$USER_ID" ] && [ "$FIND_ID" = 1 ]; then
  USER_ID="$(python3 -m bridge.setup_id --timeout 300 | sed -n 's/^ID=//p' | tail -n 1)"
  [ -n "$USER_ID" ] || die "id discovery failed; re-run and send /start to your bot"
fi
if [ -z "$USER_ID" ]; then
  if [ -t 0 ]; then
    say "Your numeric Bale user id is needed (not your username)."
    say "Press Enter to discover it safely with your own bot (/start),"
    printf 'or type the numeric id: '
    read -r USER_ID
    if [ -z "$USER_ID" ]; then
      USER_ID="$(python3 -m bridge.setup_id --timeout 300 | sed -n 's/^ID=//p' | tail -n 1)"
      [ -n "$USER_ID" ] || die "id discovery failed; re-run and send /start to your bot"
    fi
  else
    die "no user id: pass --user-id <id>, --find-id, or set BRIDGE_USER_ID"
  fi
fi

# --- voice understanding (STT): explicit consent before any download -------
if [ -z "$STT" ]; then
  if [ -t 0 ]; then
    printf 'Understand voice notes? Installs local TinyASR en-fa transcription (~32 MB download, replies stay text). [y/N] '
    read -r STT_ANSWER
    case "$STT_ANSWER" in y|Y|yes|YES) STT=1 ;; *) STT=0 ;; esac
  else
    STT=0
  fi
fi
if [ "$STT" = 1 ]; then
  say "installing local voice transcription (TinyASR en-fa, offline after install)..."
  [ -x .venv-stt/bin/python ] || python3 -m venv .venv-stt
  .venv-stt/bin/pip install -q tinyasr==0.2.0
  mkdir -p models/tinyasr
  python3 - <<'PY'
import hashlib, pathlib, urllib.request
base = "https://raw.githubusercontent.com/dkaraush/tinyasr/b96f6cd1c8d98f86b74098f58cad70a89b64b7c6/models/"
files = {
 "en-fa.tzf.gz": "026ec5da9f9eede7619f2c18e1fe2766a389dd6368f998572d2edc7cb9e36411",
 "silero_vad.onnx.gz": "4f4fd094f7d05a852d037c5c190c91fd2c0b87047f4f788da63ad7322e7fbc13",
}
for name, want in files.items():
    dest = pathlib.Path("models/tinyasr") / name
    if dest.is_file() and hashlib.sha256(dest.read_bytes()).hexdigest() == want:
        print(f"{name}: already present, SHA-256 ok"); continue
    tmp = dest.with_suffix(".part")
    with urllib.request.urlopen(base + name, timeout=120) as r, open(tmp, "wb") as f:
        while chunk := r.read(1024 * 1024):
            f.write(chunk)
    got = hashlib.sha256(tmp.read_bytes()).hexdigest()
    if got != want:
        tmp.unlink(missing_ok=True)
        raise SystemExit(f"SHA-256 mismatch for {name}; refusing to use it")
    tmp.replace(dest)
    print(f"{name}: downloaded, SHA-256 ok")
PY
  .venv-stt/bin/python scripts/tinyasr-transcribe.py --check \
    --model models/tinyasr/en-fa.tzf.gz \
    --vad models/tinyasr/silero_vad.onnx.gz /dev/null
  say "voice notes will be understood locally and answered in text."
else
  say "voice transcription OFF (nothing downloaded): re-run with --stt to enable."
fi

# --- voice replies: explicit choice, never downloads anything ----------------
if [ -z "$VOICE" ]; then
  if [ -t 0 ]; then
    printf 'Enable voice replies? Needs local voice models (nothing is downloaded now). [y/N] '
    read -r VOICE_ANSWER
    case "$VOICE_ANSWER" in y|Y|yes|YES) VOICE=1 ;; *) VOICE=0 ;; esac
  else
    VOICE=0
  fi
fi
if [ "$VOICE" = 1 ]; then
  say "voice replies ON (local only). Checking for a local voice backend..."
  python3 -m bridge.tts --check || true
  say "If no backend is installed yet, voice messages get honest text"
  say "replies until you install local models yourself (see README)."
else
  say "voice replies OFF: voice messages will get text replies."
fi
case "$USER_ID" in
  ''|*[!0-9]*) die "user id must be a positive integer, got: $USER_ID" ;;
esac
[ "$USER_ID" -gt 0 ] 2>/dev/null || die "user id must be > 0, got: $USER_ID"

# --- config.json (0600, never overwritten without --force) -------------------
TOKEN=""
if [ "$NO_TOKEN" = 0 ]; then
  if [ -n "${BALE_BOT_TOKEN:-}" ]; then
    TOKEN="$BALE_BOT_TOKEN"
  fi
fi

if [ -L config.json ] && [ "$FORCE" = 1 ]; then
  die "config.json is a symlink; refusing --force overwrite through it"
fi
if [ -f config.json ] && [ "$FORCE" = 0 ]; then
  say "config.json already exists -- keeping it (use --force to replace, with backup)"
  # Never silently ignore explicit choices over an existing config.
  if [ "$USER_ID_EXPLICIT" = 1 ] || [ "$VOICE_EXPLICIT" = 1 ] \
     || [ "$NO_TOKEN_EXPLICIT" = 1 ] || [ -n "${BALE_BOT_TOKEN:-}" ]; then
    say "WARNING: explicit --user-id/--voice/--no-voice/--no-token/token choices were NOT applied to the existing config.json."
    say "WARNING: re-run with --force to apply them (old config is backed up first), or edit config.json yourself."
  fi
else
  if [ -f config.json ]; then
    cp config.json "config.json.bak.$(date +%Y%m%d%H%M%S)"
    say "backed up old config.json"
  fi
  # Token/user id go through the environment, not argv (visible in ps).
  BRIDGE_INSTALL_USER_ID="$USER_ID" BRIDGE_INSTALL_TOKEN="$TOKEN" BRIDGE_INSTALL_VOICE="$VOICE" python3 - <<'PY'
import json, os
from pathlib import Path
example = Path("config.example.json")
cfg = json.loads(example.read_text(encoding="utf-8")) if example.exists() else {}
cfg["allowed_user_ids"] = [int(os.environ["BRIDGE_INSTALL_USER_ID"])]
cfg["voice_reply_to_voice"] = os.environ.get("BRIDGE_INSTALL_VOICE") == "1"
token = os.environ.get("BRIDGE_INSTALL_TOKEN") or ""
if token:
    cfg["bot_token"] = token
fd = os.open("config.json", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w", encoding="utf-8") as f:
    json.dump(cfg, f, ensure_ascii=False, indent=4)
    f.write("\n")
os.chmod("config.json", 0o600)
print("wrote config.json (0600)" + ("" if token else
      " -- Secure Vault marker hsurr:custom.bale-bridge"))
PY
fi
unset TOKEN BALE_BOT_TOKEN || true

mkdir -p queue/requests queue/replies queue/claims queue/outbound \
         queue/failed queue/media outbox
chmod +x hooks/queue-wake.sh run_daemon.py 2>/dev/null || true

# --- verify ------------------------------------------------------------------
if [ "$SKIP_TESTS" = 0 ]; then
  say "running offline tests..."
  for t in tests/test_bridge.py tests/test_features.py \
           tests/test_extras.py tests/test_bale_shim.py \
           tests/test_sleep_wake.py tests/test_relay.py; do
    if [ -f "$t" ]; then
      if python3 "$t" >/dev/null; then
        say "$t: PASS"
      else
        die "$t FAILED -- not a healthy install; run it directly to see why"
      fi
    fi
  done
fi

# --- optional systemd user service -------------------------------------------
# The generated unit carries this machine's paths, so it goes to a
# gitignored .local file; the tracked .example is never overwritten.
systemd_quote() {
  local v="${1//%/%%}"
  v="${v//\"/\\\"}"
  case "$v" in *[[:space:]]*) printf '"%s"' "$v" ;; *) printf '%s' "$v" ;; esac
}
cat > muse-bale-bridge-v2.service.local <<EOF
[Unit]
Description=muse-bale-bridge-v2 daemon
After=network-online.target

[Service]
WorkingDirectory=$(systemd_quote "$TARGET_DIR")
ExecStart=$(systemd_quote "$(command -v python3)") -u $(systemd_quote "$TARGET_DIR/run_daemon.py")
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
EOF
if [ "$USE_SYSTEMD" = 1 ]; then
  command -v systemctl >/dev/null 2>&1 || die "systemctl not found"
  mkdir -p "$HOME/.config/systemd/user"
  cp muse-bale-bridge-v2.service.local \
     "$HOME/.config/systemd/user/muse-bale-bridge-v2.service"
  systemctl --user daemon-reload
  systemctl --user enable --now muse-bale-bridge-v2.service
  say "systemd user service enabled (systemctl --user status muse-bale-bridge-v2)"
fi

if [ "$START" = 1 ] && [ "$USE_SYSTEMD" = 0 ]; then
  if grep -q 'PUT_YOUR_BOT_TOKEN' config.json; then
    say "not starting: config.json still has the placeholder token"
  elif grep -q 'hsurr:custom.bale-bridge' config.json && \
       [ ! -d /opt/muse ]; then
    say "not starting: config.json uses the Muse Secure Vault marker;"
    say "outside Muse, set BALE_BOT_TOKEN and re-run with --force"
  else
    nohup python3 -u run_daemon.py >>daemon.log 2>&1 &
    say "daemon started in background (pid $!, log: daemon.log)"
  fi
fi

say ""
say "Done. Next steps:"
say "  1. Start the daemon:        cd $TARGET_DIR && python3 run_daemon.py"
say "     (or re-run with --start, or --systemd on Linux)"
say "  2. Register the wake hook in Muse, every ~5s:"
say "       $TARGET_DIR/hooks/queue-wake.sh"
say "     Wake a worker only when its JSON has \"wake\": true."
say "  3. Message your bot on Bale, then check health:"
say "       python3 -m bridge.health"
say "       python3 -m bridge.status_panel   # local-only panel, 127.0.0.1:8765"
say "  Voice transcription (optional): python3 -m bridge.transcribe --check"
say "  Sleep-wake / full Cloudflare relay (optional): docs/SLEEP-WAKE.fa.md"
