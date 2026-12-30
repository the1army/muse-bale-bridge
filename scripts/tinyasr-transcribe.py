#!/usr/bin/env python3
"""Local TinyASR transcription helper (run with .venv-stt/bin/python).

Usage: tinyasr-transcribe.py AUDIO --model en-fa.tzf.gz --vad silero_vad.onnx.gz
Prints one JSON line: {"text": "...", "language": "fa"|"en"|null}
Fully offline: models are local files, audio never leaves the machine.
TinyASR is GPL-3.0-or-later; it is an optional local install, not bundled.
"""
from __future__ import annotations

import argparse
import json
import sys


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("audio")
    parser.add_argument("--model", required=True)
    parser.add_argument("--vad", required=True)
    parser.add_argument("--language", default=None)
    parser.add_argument("--check", action="store_true",
                        help="only load the model and report languages")
    args = parser.parse_args()
    try:
        from tinyasr import Model
        model = Model(args.model, vad=args.vad, offline=True)
        if args.check:
            print(json.dumps({"ok": True,
                              "languages": list(model.languages)}))
            return 0
        result = model.transcribe(args.audio, language=args.language)
    except Exception as e:  # honest failure, no audio echoed
        print(json.dumps({"ok": False,
                          "error": f"{type(e).__name__}: {e}"[:300]}))
        return 1
    language = result.pieces[0].language if result.pieces else None
    print(json.dumps({"ok": True, "text": result.text.strip(),
                      "language": language}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
