from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set


class StateTracker:
  """Persists S3 download and processing identifiers."""

  def __init__(self, path: Path) -> None:
    self.path = path
    self.path.parent.mkdir(parents=True, exist_ok=True)
    self._downloaded: Set[str] = set()
    self._processed: Set[str] = set()
    self._steps: dict[str, Set[str]] = {}
    self._claimed: Set[str] = set()
    self._failures: List[Dict[str, str]] = []
    self._active: Optional[str] = None
    self._load()

  def _load(self) -> None:
    if not self.path.exists():
      return
    try:
      data = json.loads(self.path.read_text())
      self._downloaded = set(data.get("downloaded", []))
      self._processed = set(data.get("processed", []))
      raw_steps = data.get("steps", {})
      if isinstance(raw_steps, dict):
        self._steps = {k: set(v) for k, v in raw_steps.items() if isinstance(v, list)}
      raw_failures = data.get("failed", [])
      self._failures = raw_failures if isinstance(raw_failures, list) else []
      self._active = data.get("active")
    except (json.JSONDecodeError, OSError):
      self._downloaded = set()
      self._processed = set()
      self._steps = {}
      self._failures = []
      self._active = None

  def save(self) -> None:
    tmp = self.path.with_suffix(".tmp")
    payload = {
        "downloaded": sorted(self._downloaded),
        "processed": sorted(self._processed),
        "steps": {k: sorted(v) for k, v in self._steps.items()},
        "failed": self._failures,
        "active": self._active,
    }
    tmp.write_text(json.dumps(payload, indent=2))
    tmp.replace(self.path)

  def mark_downloaded(self, item: str) -> None:
    self._downloaded.add(item)
    self.save()

  def mark_processed(self, item: str) -> None:
    self._processed.add(item)
    prefix = f"{item}:"
    self._failures = [
        entry
        for entry in self._failures
        if entry.get("item") not in {item} and not entry.get("item", "").startswith(prefix)
    ]
    self.save()

  def mark_step(self, item: str, step: str) -> None:
    steps = self._steps.setdefault(item, set())
    steps.add(step)
    self.save()

  def mark_failed(self, item: str, reason: str) -> None:
    timestamp = datetime.utcnow().isoformat(timespec="seconds") + "Z"
    self._failures = [entry for entry in self._failures if entry.get("item") != item]
    self._failures.append({"item": item, "reason": reason, "timestamp": timestamp})
    if item in self._processed:
      self._processed.discard(item)
    self.save()

  def clear_failure(self, item: str) -> None:
    prefix = f"{item}:"
    self._failures = [
        entry
        for entry in self._failures
        if entry.get("item") not in {item} and not entry.get("item", "").startswith(prefix)
    ]
    self.save()

  def set_active(self, item: Optional[str]) -> None:
    self._active = item
    self.save()

  def is_downloaded(self, item: str) -> bool:
    return item in self._downloaded

  def is_processed(self, item: str) -> bool:
    return item in self._processed

  def is_failed(self, item: str) -> bool:
    return any(entry.get("item") == item for entry in self._failures)

  def has_step(self, item: str, step: str) -> bool:
    return step in self._steps.get(item, set())

  def failures(self) -> List[Dict[str, str]]:
    return list(self._failures)

  def reset(self) -> None:
    self._downloaded.clear()
    self._processed.clear()
    self._steps.clear()
    self._failures.clear()
    self._active = None
    self.release_all()
    self.save()

  def _lock_path(self, item: str) -> Path:
    safe = "".join(c if c.isalnum() or c in (".", "-", "_") else "_" for c in item)
    return self.path.parent / f"{self.path.stem}.{safe}.lock"

  def claim(self, item: str) -> bool:
    """Attempt to claim an item for processing. Returns True on success."""
    lock_path = self._lock_path(item)
    try:
      fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
      os.close(fd)
    except FileExistsError:
      return False
    self._claimed.add(item)
    return True

  def release(self, item: str) -> None:
    lock_path = self._lock_path(item)
    try:
      lock_path.unlink()
    except FileNotFoundError:
      pass
    self._claimed.discard(item)

  def release_all(self) -> None:
    for item in list(self._claimed):
      self.release(item)
    self._active = None

