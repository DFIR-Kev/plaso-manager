from __future__ import annotations

import json
import os
import re
import shutil
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple


class StateTracker:
  """Persists S3 download and processing identifiers with cooperative locking."""

  STATE_LOCK_TIMEOUT = 10.0
  STATE_LOCK_SLEEP = 0.25

  def __init__(self, path: Path) -> None:
    self.path = path
    self.path.parent.mkdir(parents=True, exist_ok=True)
    self._downloaded: Set[str] = set()
    self._processed: Set[str] = set()
    self._steps: dict[str, Set[str]] = {}
    self._claimed: Set[str] = set()
    self._failures: List[Dict[str, str]] = []
    self._active: Optional[str] = None
    self._state_source: Optional[Path] = None
    self._load()

  # ---------------------------------------------------------------------------
  # Disk state helpers

  def _load(self) -> None:
    records, source = self._read_state_files()
    if not records:
      return
    self._apply_state_chunks(records, replace_first=True)
    self._state_source = source

  def _apply_state_data(self, data: Dict, *, replace: bool) -> None:
    downloaded = set(data.get("downloaded", []))
    processed = set(data.get("processed", []))
    raw_steps = data.get("steps", {})
    steps: dict[str, Set[str]] = {}
    if isinstance(raw_steps, dict):
      steps = {k: set(v) for k, v in raw_steps.items() if isinstance(v, list)}
    failures = self._normalize_failures(data.get("failed", []))
    active = data.get("active")

    if replace:
      self._downloaded = downloaded
      self._processed = processed
      self._steps = steps
      self._failures = failures
      self._active = active
      return

    self._downloaded |= downloaded
    self._processed |= processed
    for key, value in steps.items():
      existing = self._steps.setdefault(key, set())
      existing.update(value)
    self._merge_failures(failures)
    if not self._active:
      self._active = active

  @staticmethod
  def _normalize_failures(raw_failures: object) -> List[Dict[str, str]]:
    if not isinstance(raw_failures, list):
      return []
    normalized: List[Dict[str, str]] = []
    for entry in raw_failures:
      if not isinstance(entry, dict):
        continue
      item = entry.get("item")
      if not item:
        continue
      timestamp = entry.get("timestamp")
      if not timestamp:
        timestamp = datetime.utcnow().isoformat(timespec="seconds") + "Z"
      normalized.append(
          {
              "item": item,
              "reason": entry.get("reason", ""),
              "timestamp": timestamp,
          }
      )
    return normalized

  def _merge_failures(self, incoming: List[Dict[str, str]]) -> None:
    by_item: Dict[str, Dict[str, str]] = {}
    for entry in self._failures:
      item = entry.get("item")
      if item:
        by_item[item] = dict(entry)
    for entry in incoming:
      item = entry.get("item")
      if not item:
        continue
      existing = by_item.get(item)
      if not existing or entry.get("timestamp", "") >= existing.get("timestamp", ""):
        by_item[item] = dict(entry)
    self._failures = list(by_item.values())

  def _apply_state_chunks(self, records: List[Dict], replace_first: bool) -> None:
    first = True
    for record in records:
      self._apply_state_data(record, replace=replace_first if first else False)
      first = False

  def _read_state_files(self) -> Tuple[List[Dict], Optional[Path]]:
    candidates = self._list_state_files()
    if not candidates:
      return [], None
    candidates.sort(key=lambda p: (p.stat().st_mtime, p.name))
    records: List[Dict] = []
    latest: Optional[Path] = None
    for candidate in candidates:
      try:
        records.append(json.loads(candidate.read_text()))
        latest = candidate
      except (json.JSONDecodeError, OSError):
        continue
    return records, latest

  def save(self) -> None:
    records, _ = self._read_state_files()
    if records:
      self._apply_state_chunks(records, replace_first=False)
    self._write_payload_with_lock()

  def _serialize(self) -> Dict:
    return {
        "downloaded": sorted(self._downloaded),
        "processed": sorted(self._processed),
        "steps": {k: sorted(v) for k, v in self._steps.items()},
        "failed": self._failures,
        "active": self._active,
    }

  # ---------------------------------------------------------------------------
  # File selection / locking

  @staticmethod
  def find_latest_state_file(base_path: Path) -> Optional[Path]:
    candidates = StateTracker._list_state_files_for_base(base_path)
    if not candidates:
      return None
    candidates.sort(key=lambda p: (p.stat().st_mtime, p.name), reverse=True)
    return candidates[0]

  def _get_latest_state_file(self) -> Optional[Path]:
    candidates = self._list_state_files()
    if not candidates:
      return None
    # Sort newest first by mtime, fall back to name order for stability.
    candidates.sort(key=lambda p: (p.stat().st_mtime, p.name), reverse=True)
    return candidates[0]

  def _list_state_files(self) -> List[Path]:
    return self._list_state_files_for_base(self.path)

  @staticmethod
  def _list_state_files_for_base(base_path: Path) -> List[Path]:
    candidates: List[Path] = []
    if base_path.exists():
      candidates.append(base_path)
    parent = base_path.parent
    if not parent.exists():
      return candidates
    pattern_prefix = f"{base_path.name}."
    for candidate in parent.glob(f"{base_path.name}.*"):
      if candidate == base_path:
        continue
      if StateTracker._is_timestamped_copy(candidate.name, pattern_prefix):
        candidates.append(candidate)
    return candidates

  @staticmethod
  def _is_timestamped_copy(name: str, prefix: str) -> bool:
    if not name.startswith(prefix):
      return False
    suffix = name[len(prefix) :]
    return bool(re.fullmatch(r"\d{8}T\d{6}(?:\d{1,6})?Z", suffix))

  def _write_payload_with_lock(self) -> None:
    target = self.path
    start = time.monotonic()
    while True:
      if self._acquire_state_lock(target):
        try:
          records, _ = self._read_state_files()
          if records:
            self._apply_state_chunks(records, replace_first=False)
          payload = self._serialize()
          self._write_payload(target, payload)
          self._state_source = target
          return
        finally:
          self._release_state_lock(target)
      if time.monotonic() - start >= self.STATE_LOCK_TIMEOUT:
        target = self._copy_state_with_timestamp()
        start = time.monotonic()
        continue
      time.sleep(self.STATE_LOCK_SLEEP)

  def _write_payload(self, target: Path, payload: Dict) -> None:
    tmp_path = target.parent / f"{target.name}.tmp"
    tmp_path.write_text(json.dumps(payload, indent=2))
    tmp_path.replace(target)

  def _copy_state_with_timestamp(self) -> Path:
    timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%S%fZ")
    new_path = self.path.with_name(f"{self.path.name}.{timestamp}")
    source = self._get_latest_state_file()
    if source and source.exists():
      try:
        shutil.copy2(source, new_path)
      except OSError:
        pass
    return new_path

  def _state_lock_path(self, target: Path) -> Path:
    return target.parent / f"{target.name}.lock"

  def _acquire_state_lock(self, target: Path) -> bool:
    lock_path = self._state_lock_path(target)
    try:
      fd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
      os.close(fd)
      return True
    except FileExistsError:
      return False

  def _release_state_lock(self, target: Path) -> None:
    lock_path = self._state_lock_path(target)
    try:
      lock_path.unlink()
    except FileNotFoundError:
      pass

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

