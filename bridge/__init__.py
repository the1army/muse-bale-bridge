"""Bale <-> Muse file-queue bridge (see BALE-NOTES.md).

Architecture:
  Bale user -> daemon (long-poll getUpdates) -> queue/requests/<id>.json
  hook (every ~5s) atomically claims pending requests and wakes a worker
  worker -> queue/replies/<id>.json (atomic rename)
  daemon delivers replies/attachments, typing indicator while pending

The bot token never lives in this repo: config holds the Secure Vault
marker ``hsurr:custom.bale-bridge`` and the real surrogate is resolved
per call (see bridge.bale.BaleClient._current_token).
"""

__version__ = "1.5.2"
