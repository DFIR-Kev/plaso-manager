from __future__ import annotations

import json
from pathlib import Path
from typing import Set


class StateTracker:
  """Persists S3 download and processing identifiers."""

  def __init__(self, path: Path) -> None:
    self.path = path
    self.path.parent.mkdir(parents=True, exist_ok=True)
    self._downloaded: Set[str] = set()
    self._processed: Set[str] = set()
    self._load()

  def _load(self) -> None:
    if not self.path.exists():
      return
    try:
      data = json.loads(self.path.read_text())
      self._downloaded = set(data.get("downloaded", []))
      self._processed = set(data.get("processed", []))
    except json.JSONDecodeError:
      self._downloaded = set()
      self._processed = set()

  def save(self) -> None:
    tmp = self.path.with_suffix(".tmp")
    payload = {
        "downloaded": sorted(self._downloaded),
        "processed": sorted(self._processed),
    }
    tmp.write_text(json.dumps(payload, indent=2))
    tmp.replace(self.path)

  def mark_downloaded(self, item: str) -> None:
    self._downloaded.add(item)
    self.save()

  def mark_processed(self, item: str) -> None:
    self._processed.add(item)
    self.save()

  def is_downloaded(self, item: str) -> bool:
    return item in self._downloaded

  def is_processed(self, item: str) -> bool:
    return item in self._processed

  def reset(self) -> None:
    self._downloaded.clear()
    self._processed.clear()
    self.save()

