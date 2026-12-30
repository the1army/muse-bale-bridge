#!/usr/bin/env python3
"""Entry point: python3 run_daemon.py (config.json next to this file,
or BRIDGE_CONFIG=/path/to/config.json; token via Secure Vault marker in config.json)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from bridge.daemon import main

if __name__ == "__main__":
    raise SystemExit(main())
