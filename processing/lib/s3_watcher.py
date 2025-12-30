from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional

import boto3
from botocore.exceptions import ClientError
import os


@dataclass
class S3Object:
  key: str
  size: int
  etag: str
  last_modified: str


class S3Watcher:
  """Tracks processed S3 objects and downloads new artifacts."""

  def __init__(
      self,
      bucket: str,
      prefix: str,
      state_file: Path,
      client=None,
      show_progress: Optional[bool] = None,
  ) -> None:
    self.bucket = bucket
    self.prefix = prefix.lstrip("/")
    self.state_file = state_file
    self.state: Dict[str, Dict[str, str]] = {}
    self.client = client or boto3.client("s3")
    # Allow progress output via env TS_S3_SHOW_PROGRESS=1
    self.show_progress = (
        show_progress
        if show_progress is not None
        else os.getenv("TS_S3_SHOW_PROGRESS", "").lower() in {"1", "true", "yes", "on"}
    )
    self.state_file.parent.mkdir(parents=True, exist_ok=True)
    self._load_state()

  def _load_state(self) -> None:
    if not self.state_file.exists():
      self.state = {}
      return
    try:
      self.state = json.loads(self.state_file.read_text())
    except json.JSONDecodeError:
      self.state = {}

  def _save_state(self) -> None:
    tmp = self.state_file.with_suffix(".tmp")
    tmp.write_text(json.dumps(self.state, indent=2))
    tmp.replace(self.state_file)

  def list_new_objects(self) -> List[S3Object]:
    paginator = self.client.get_paginator("list_objects_v2")
    results: List[S3Object] = []
    for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
      for obj in page.get("Contents", []):
        key = obj["Key"]
        if key.endswith("/"):
          continue
        etag = obj["ETag"].strip('"')
        if self._is_processed(key, etag):
          continue
        results.append(
            S3Object(
                key=key,
                size=obj["Size"],
                etag=etag,
                last_modified=obj["LastModified"].isoformat()
                if hasattr(obj["LastModified"], "isoformat")
                else str(obj["LastModified"]),
            )
        )
    return results

  def _is_processed(self, key: str, etag: str) -> bool:
    entry = self.state.get(key)
    if not entry:
      return False
    return entry.get("etag") == etag

  def _needs_download(self, key: str, etag: str, destination: Path) -> bool:
    entry = self.state.get(key)
    if not destination.exists():
      return True
    if not entry:
      return True
    return entry.get("etag") != etag

  def mark_processed(self, s3_obj: S3Object) -> None:
    self.state[s3_obj.key] = {"etag": s3_obj.etag, "last_modified": s3_obj.last_modified}
    self._save_state()

  def download_new_objects(self, destination_root: Path) -> List[Path]:
    downloaded: List[Path] = []
    for s3_obj in self.list_new_objects():
      rel_key = s3_obj.key[len(self.prefix) :].lstrip("/")
      if not rel_key:
        continue
      dest_path = destination_root / rel_key
      dest_path.parent.mkdir(parents=True, exist_ok=True)
      if self.show_progress:
        size_mb = s3_obj.size / (1024 * 1024)
        print(f"[*] Downloading {s3_obj.key} ({size_mb:.2f} MB) -> {dest_path}")
      try:
        self.client.download_file(self.bucket, s3_obj.key, str(dest_path))
      except ClientError as exc:  # pragma: no cover - network failure
        print(f"[!] Failed to download {s3_obj.key}: {exc}")
        continue
      downloaded.append(dest_path)
      self.mark_processed(s3_obj)
      if self.show_progress:
        print(f"[✓] Downloaded {s3_obj.key}")
    return downloaded

  def sync_prefix(self, destination_root: Path, prune: bool = False) -> List[Path]:
    """Mirror the configured prefix into a destination directory."""
    destination_root = Path(destination_root)
    destination_root.mkdir(parents=True, exist_ok=True)
    downloaded: List[Path] = []
    seen_paths: set[Path] = set()
    seen_keys: set[str] = set()

    paginator = self.client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
      for obj in page.get("Contents", []):
        key = obj["Key"]
        if key.endswith("/"):
          continue
        rel_key = key[len(self.prefix) :].lstrip("/")
        if not rel_key:
          continue
        dest_path = destination_root / rel_key
        seen_paths.add(dest_path.resolve())
        seen_keys.add(key)
        etag = obj["ETag"].strip('"')
        if self._needs_download(key, etag, dest_path):
          dest_path.parent.mkdir(parents=True, exist_ok=True)
          if self.show_progress:
            size_mb = obj["Size"] / (1024 * 1024)
            print(f"[*] Syncing {key} ({size_mb:.2f} MB) -> {dest_path}")
          try:
            self.client.download_file(self.bucket, key, str(dest_path))
          except ClientError as exc:  # pragma: no cover - network failure
            print(f"[!] Failed to download {key}: {exc}")
            continue
          downloaded.append(dest_path)
          if self.show_progress:
            print(f"[✓] Synced {key}")
        last_modified = obj["LastModified"].isoformat() if hasattr(obj["LastModified"], "isoformat") else str(obj["LastModified"])
        self.state[key] = {"etag": etag, "last_modified": last_modified}

    # Remove state entries for objects that no longer exist in the prefix if pruning.
    if prune:
      stale_keys = set(self.state.keys()) - seen_keys
      for stale in stale_keys:
        self.state.pop(stale, None)

    self._save_state()

    if prune:
      for local_file in destination_root.rglob("*"):
        if not local_file.is_file():
          continue
        if local_file.resolve() not in seen_paths:
          try:
            local_file.unlink()
          except OSError:
            continue
      # Clean up empty directories
      for local_dir in sorted(destination_root.rglob("*"), reverse=True):
        if local_dir.is_dir():
          try:
            next(local_dir.iterdir())
          except StopIteration:
            local_dir.rmdir()

    return downloaded

  def reset(self, key: Optional[str] = None) -> None:
    """Clear state for a specific key or all keys."""
    if key:
      self.state.pop(key, None)
    else:
      self.state.clear()
    self._save_state()

