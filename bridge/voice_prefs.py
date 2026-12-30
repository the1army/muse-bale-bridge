"""Per-user voice preset choice, persisted as JSON next to the queue."""
from __future__ import annotations

import json
import threading
import uuid
from pathlib import Path

from .tts import DEFAULT_PRESET, VOICE_PRESETS


class VoicePrefs:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._lock = threading.Lock()

    def _load(self) -> dict:
        try:
            data = json.loads(self.path.read_text())
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def get(self, user_id) -> str:
        preset = self._load().get(str(user_id), DEFAULT_PRESET)
        return preset if preset in VOICE_PRESETS else DEFAULT_PRESET

    def set(self, user_id, preset: str) -> bool:
        """Persist a choice. Never raises: False on invalid preset or
        any filesystem error (concurrent writers are serialized and
        each uses a unique temp file)."""
        if preset not in VOICE_PRESETS:
            return False
        with self._lock:
            data = self._load()
            data[str(user_id)] = preset
            tmp = self.path.with_name(
                f"{self.path.name}.tmp-{uuid.uuid4().hex[:12]}")
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                tmp.write_text(json.dumps(data))
                tmp.replace(self.path)
                return True
            except OSError:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass
                return False
