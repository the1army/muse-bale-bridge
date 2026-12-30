#!/usr/bin/env python3
"""Persian voice synthesis worker (run with the fa-tts venv python).

Presets (real Persian voices, no pitch-shifted stand-ins):
- voca_female / voca_male: tiny-voca-persian (Apache-2.0 code lineage)
- parisa / mana: tiny-ava v2 Persian female voices (CC BY 4.0,
  Mehdi Allahyari / OncillaAI — credit required, see README)
- maya: tiny-ava v2 English female voice (CC BY 4.0, same credit)

Persian text is spoken as Persian; English text stays English (Maya).
A Persian preset reading English switches to Maya; Maya reading
Persian switches to Parisa.

Usage: fa_voice.py PRESET LANG OUT.wav   (text on stdin)
Models live in $BRIDGE_TTS_FA_DIR, else <repo>/.tts/fa, else
<repo>/../.bridge-tts/fa, each holding voca/ and ava/ subdirs.
"""
from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent
AVA_VOICE = {"parisa": 0, "mana": 2, "maya": 3}
VOCA_VOICE = {"voca_female": "fa_female", "voca_male": "fa_male"}


def fa_dir() -> Path | None:
    cands = []
    if os.environ.get("BRIDGE_TTS_FA_DIR"):
        cands.append(Path(os.environ["BRIDGE_TTS_FA_DIR"]).expanduser())
    cands += [REPO / ".tts" / "fa", REPO.parent / ".bridge-tts" / "fa"]
    for c in cands:
        if (c / "ava" / "tiny-ava-v2.onnx").exists() or \
                (c / "voca" / "tiny-voca-persian.pt").exists():
            return c
    return None


def _write(wave, out: Path) -> None:
    import numpy as np
    import soundfile as sf
    wave = np.asarray(wave, dtype=np.float32).reshape(-1)
    peak = float(np.max(np.abs(wave))) if wave.size else 0.0
    if peak <= 0:
        raise RuntimeError("silent audio")
    sf.write(str(out), wave / peak * 0.95, 24000)


def speak_voca(base: Path, preset: str, text: str, out: Path) -> None:
    os.environ.setdefault("TV_FA_G2P_DEVICE", "cpu")
    sys.path.insert(0, str(base / "voca" / "code"))
    from tiny_voca.infer import load_model, speak_text
    model = load_model(str(base / "voca" / "tiny-voca-persian.pt"))
    wave, _spoken = speak_text(model, text, VOCA_VOICE[preset])
    _write(wave.numpy(), out)


class Ava:
    def __init__(self, base: Path):
        import json

        import onnxruntime as ort
        self.base = base
        cfg = json.loads((base / "ava" / "tiny-ava-v2.json").read_text())
        self.sym = {s: i for i, s in enumerate(cfg["symbols"])}
        self.symbols = sorted((s for s in cfg["symbols"]
                               if not s.startswith("<")),
                              key=len, reverse=True)
        self.sess = ort.InferenceSession(
            str(base / "ava" / "tiny-ava-v2.onnx"),
            providers=["CPUExecutionProvider"])

    def run(self, symbols, stress, voice: int):
        import numpy as np
        unk = self.sym["<unk>"]
        ids = np.array([[self.sym.get(s, unk) for s in symbols]],
                       dtype=np.int64)
        audio, _ = self.sess.run(None, {
            "tokens": ids,
            "stress": np.array([list(stress)], dtype=np.int64),
            "voice": np.array([voice], dtype=np.int64),
            "speed": np.array([1.0], dtype=np.float32),
            "pitch_shift": np.array([0.0], dtype=np.float32),
            "pitch_range": np.array([1.0], dtype=np.float32)})
        return audio[0]

    def speak_fa(self, preset: str, text: str, out: Path) -> None:
        import numpy as np
        os.environ.setdefault("TV_FA_G2P_DEVICE", "cpu")
        sys.path.insert(0, str(self.base / "voca" / "code"))
        from tiny_voca.infer import sentences
        from tiny_voca.text import phonemize
        parts = []
        for sent in sentences(text):
            ph = phonemize(sent)
            parts.append(self.run(ph.symbols, ph.stress,
                                  AVA_VOICE[preset]))
            parts.append(np.zeros(6000, dtype=np.float32))
        _write(np.concatenate(parts), out)

    def _en_symbols(self, text: str):
        """English -> IPA via espeak-ng, greedy-matched to symbols."""
        # "--" so text starting with "-" is never parsed as a flag.
        proc = subprocess.run(
            ["espeak-ng", "-v", "en-us", "--ipa=3", "-q", "--", text],
            capture_output=True, text=True, timeout=30)
        if proc.returncode != 0:
            raise RuntimeError(
                f"espeak-ng failed ({proc.returncode}): "
                f"{(proc.stderr or '').strip()[:200]}")
        ipa = proc.stdout
        ipa = ipa.replace("ˈ", "").replace("ˌ", "").replace("‍", "")
        symbols, stress = ["<bos>"], [0]
        for word in ipa.split():
            symbols.append("<sp>"); stress.append(0)
            i = 0
            while i < len(word):
                for s in self.symbols:
                    if word.startswith(s, i):
                        symbols.append(s); stress.append(0)
                        i += len(s)
                        break
                else:
                    i += 1  # unknown phone: skip, never crash
        symbols.append("<eos>"); stress.append(0)
        return symbols, stress

    def speak_en(self, text: str, out: Path) -> None:
        import numpy as np
        parts = []
        for sent in re.split(r"(?<=[.!?])\s+", text.strip()):
            if not sent.strip():
                continue
            symbols, stress = self._en_symbols(sent)
            parts.append(self.run(symbols, stress, AVA_VOICE["maya"]))
            parts.append(np.zeros(6000, dtype=np.float32))
        if not parts:
            raise RuntimeError("nothing to speak")
        _write(np.concatenate(parts), out)


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    preset, lang, out = argv[0], argv[1], Path(argv[2])
    text = sys.stdin.read().strip()
    base = fa_dir()
    if base is None or not text:
        print("fa models not found / empty text", file=sys.stderr)
        return 1
    try:
        if lang == "en":
            Ava(base).speak_en(text, out)  # English stays English
        elif preset in VOCA_VOICE:
            speak_voca(base, preset, text, out)
        else:
            Ava(base).speak_fa("parisa" if preset == "maya" else preset,
                               text, out)
    except Exception as e:
        print(f"fa_voice failed: {e}", file=sys.stderr)
        return 1
    return 0 if out.exists() and out.stat().st_size > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
