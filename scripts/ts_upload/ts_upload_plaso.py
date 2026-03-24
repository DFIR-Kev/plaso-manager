#!/usr/bin/env python3
"""Backward-compatible wrapper for legacy ts_upload entrypoint."""

from pathlib import Path
import runpy
import sys

SCRIPT_PATH = Path(__file__).resolve()
TARGET = SCRIPT_PATH.parent.parent.parent / "processing" / "scripts" / "ts_upload" / "ts_upload_plaso.py"
if not TARGET.exists():
    raise FileNotFoundError(f"Expected ts_upload_plaso.py at {TARGET}")

sys.argv[0] = str(TARGET)
runpy.run_path(str(TARGET), run_name="__main__")