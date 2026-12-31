"""Durable file queue: atomic writes, claim leases, dedupe, tombstones.

Layout (compatible with v1):
  queue/requests/<id>.json   pending requests
  queue/replies/<id>.json    worker answers, delivered by the daemon
  queue/claims/<id>.claim    lease files; mtime = lease heartbeat
  queue/outbound/<id>.json   proactive sends (no request needed)
  queue/failed/<id>.json     poison/undeliverable, parked for inspection
  queue/media/               downloaded attachments
  state.json                 {offset, seen_update_ids} (next to queue/)
  cancelled.json             tombstones so late replies never send
  queue/edits/<id>.json      message edits that arrived while claimed
  queue/status/<id>.json     worker progress text for the live status
                             bubble ({"text": "..."}; daemon edits the
                             bubble in place and consumes the file)
  queue/batches/<id>.json    buffered consecutive messages, persisted
                             before the offset ack; flushed on recovery

Every JSON write is atomic (tmp + fsync + rename, mode 0600): a crash or
restart never leaves a torn file, and redelivered updates are deduped by
update_id so nothing is answered twice.
"""
from __future__ import annotations

import fcntl
import json
import os
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

SUBDIRS = ("requests", "replies", "claims", "outbound", "failed", "media",
           "edits", "batches", "status")
SEEN_CAP = 2000  # bounded dedupe memory


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def atomic_write(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex[:8]}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    # fsync the directory too: file fsync + rename alone does not
    # guarantee the new name survives a power loss, and the relay
    # ack (payload deletion in D1) relies on this being durable.
    try:
        dfd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def load_json(path: Path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


class FileQueue:
    def __init__(self, queue_dir: Path):
        self.dir = Path(queue_dir)
        for d in SUBDIRS:
            (self.dir / d).mkdir(parents=True, exist_ok=True)
        self.state_path = self.dir.parent / "state.json"
        self.cancelled_path = self.dir.parent / "cancelled.json"
        self._lock_path = self.dir / "claims.lock"

    # -- locking ---------------------------------------------------------
    @contextmanager
    def _locked(self):
        fd = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    # -- requests / replies ----------------------------------------------
    def request_path(self, rid: str) -> Path:
        return self.dir / "requests" / f"{rid}.json"

    def reply_path(self, rid: str) -> Path:
        return self.dir / "replies" / f"{rid}.json"

    def status_path(self, rid: str) -> Path:
        return self.dir / "status" / f"{rid}.json"

    def pending_status(self) -> list[Path]:
        return sorted((self.dir / "status").glob("*.json"),
                      key=self._mtime)

    def put_request(self, req: dict) -> Path:
        path = self.request_path(req["id"])
        atomic_write(path, req)
        return path

    @staticmethod
    def _mtime(p: Path) -> float:
        try:
            return p.stat().st_mtime
        except OSError:
            return 0.0  # vanished mid-scan; sorting must not raise

    def pending_requests(self) -> list[Path]:
        return sorted((self.dir / "requests").glob("*.json"),
                      key=self._mtime)

    def pending_replies(self) -> list[Path]:
        return sorted((self.dir / "replies").glob("*.json"),
                      key=self._mtime)

    def pending_outbound(self) -> list[Path]:
        return sorted((self.dir / "outbound").glob("*.json"),
                      key=self._mtime)

    def park_failed(self, path: Path) -> Path:
        dest = self.dir / "failed" / path.name
        try:
            os.replace(path, dest)
        except OSError:
            pass
        return dest

    # -- claims / leases ---------------------------------------------------
    def _record_attempt_locked(self, rid: str,
                               max_attempts: int | None) -> bool:
        """Persist one worker attempt in the request file. False when
        the attempt cap is already reached: the request is parked in
        failed/ with a reason, tombstoned so a late reply can never
        send, and its claim released so the queue moves on."""
        path = self.request_path(rid)
        req = load_json(path)
        if not isinstance(req, dict):
            return False
        attempts = req.get("_claim_attempts", 0)
        if not isinstance(attempts, int) or isinstance(attempts, bool):
            attempts = 0
        if max_attempts is not None and attempts >= max_attempts:
            req["_parked_reason"] = "worker_attempts_exhausted"
            req["_parked_at"] = now_iso()
            atomic_write(path, req)
            self.park_failed(path)
            self.release_claim(rid)
            cur = self._cancelled()
            if rid not in cur:
                atomic_write(self.cancelled_path, (cur + [rid])[-1000:])
            return False
        req["_claim_attempts"] = attempts + 1
        atomic_write(path, req)
        return True

    def _claim_locked(self, rid: str, lease_seconds: int,
                      max_attempts: int | None = None) -> bool:
        """claim() body; caller must hold _locked()."""
        claim = self.dir / "claims" / f"{rid}.claim"
        if self.reply_path(rid).exists() \
                or not self.request_path(rid).exists():
            return False
        try:
            fd = os.open(claim, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
            if not self._record_attempt_locked(rid, max_attempts):
                return False
            return True
        except FileExistsError:
            pass
        except OSError:
            return False
        try:
            age = time.time() - claim.stat().st_mtime
        except OSError:
            return False
        if age <= lease_seconds:
            return False
        # Stale lease: the previous worker died or stalled. Count the
        # new attempt first (cap parks instead of looping forever),
        # then take over by refreshing mtime under the lock.
        if not self._record_attempt_locked(rid, max_attempts):
            return False
        try:
            os.utime(claim, None)
        except OSError:
            return False
        return True

    def claim(self, rid: str, lease_seconds: int,
              max_attempts: int | None = None) -> bool:
        """Atomically claim a request. Succeeds if unclaimed, or the lease
        expired AND no reply exists yet (stale-claim recovery). Each
        successful claim is one persisted worker attempt; at the cap
        the request is parked instead of claimed again."""
        with self._locked():
            return self._claim_locked(rid, lease_seconds, max_attempts)

    def touch_claim(self, rid: str) -> None:
        try:
            os.utime(self.dir / "claims" / f"{rid}.claim", None)
        except OSError:
            pass

    def release_claim(self, rid: str) -> None:
        try:
            (self.dir / "claims" / f"{rid}.claim").unlink()
        except OSError:
            pass

    def active_claims(self, lease_seconds: int) -> int:
        now = time.time()
        n = 0
        for p in (self.dir / "claims").glob("*.claim"):
            if not self.request_path(p.stem).exists():
                continue  # orphan claim: request delivered/cancelled
            try:
                if now - p.stat().st_mtime <= lease_seconds:
                    n += 1
            except OSError:
                pass
        return n

    def claim_pending(self, max_workers: int, lease_seconds: int,
                      max_attempts: int | None = None) -> list[str]:
        """Claim up to (max_workers - active) oldest pending requests.
        Requests still downloading media (media_pending) are skipped until
        ready, so the worker never sees a half-filled request. Slot
        accounting and claiming happen under one lock so concurrent
        hook runs cannot over-claim. Poison request files (unreadable,
        non-object, id mismatch) are parked after a 60s grace instead
        of being skipped forever."""
        claimed: list[str] = []
        with self._locked():
            slots = max_workers - self.active_claims(lease_seconds)
            if slots <= 0:
                return claimed
            cancelled = set(self._cancelled())
            for path in self.pending_requests():
                if len(claimed) >= slots:
                    break
                req = load_json(path)
                if not isinstance(req, dict) or req.get("id") != path.stem:
                    try:
                        age = time.time() - path.stat().st_mtime
                    except OSError:
                        continue
                    if age > 60:
                        self.park_failed(path)
                        self.release_claim(path.stem)
                    continue
                if req.get("media_pending"):
                    continue
                rid = path.stem
                if rid in cancelled:
                    continue
                if self._claim_locked(rid, lease_seconds, max_attempts):
                    claimed.append(rid)
        return claimed

    # -- offset + dedupe ---------------------------------------------------
    def load_state(self) -> dict:
        state = load_json(self.state_path, {})
        if not isinstance(state, dict):
            state = {}
        state.setdefault("offset", None)
        if not isinstance(state.get("seen_update_ids"), list):
            state["seen_update_ids"] = []
        return state

    def save_state(self, offset: int, seen: list[int]) -> None:
        atomic_write(self.state_path,
                     {"offset": offset, "seen_update_ids": seen[-SEEN_CAP:]})

    # -- cancellation tombstones -------------------------------------------
    def _cancelled(self) -> list[str]:
        data = load_json(self.cancelled_path, [])
        return data if isinstance(data, list) else []

    def is_cancelled(self, rid: str) -> bool:
        return rid in self._cancelled()

    def add_cancelled(self, rids: list[str]) -> None:
        with self._locked():
            cur = self._cancelled()
            for rid in rids:
                if rid not in cur:
                    cur.append(rid)
            atomic_write(self.cancelled_path, cur[-1000:])

    def cancel_all(self, chat_id=None, user_id=None) -> list[str]:
        """Tombstone + remove pending requests (optionally one chat,
        optionally only one user's requests within it — multi-user
        chats must not let one person cancel another's work).
        Tombstones are written BEFORE anything is deleted, so a worker
        or media thread racing the cancel always sees the tombstone.
        Returns the cancelled request ids."""
        targets: list[tuple[Path, str]] = []
        for path in self.pending_requests():
            req = load_json(path, {})
            if not isinstance(req, dict):
                req = {}
            if chat_id is not None and req.get("chat_id") != chat_id:
                continue
            if user_id is not None and req.get("user_id") != user_id:
                continue
            targets.append((path, req.get("id") or path.stem))
        rids = [rid for _path, rid in targets]
        if rids:
            self.add_cancelled(rids)
        for path, rid in targets:
            try:
                path.unlink()
            except OSError:
                pass
            self.release_claim(rid)
        return rids
