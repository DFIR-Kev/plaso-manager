from __future__ import annotations

import argparse
import logging
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Tuple

import pandas as pd

from .lib import CommandRunner, TimesketchUploader, load_env
from .lib.env import ProcessingEnv
from .lib.state_tracker import StateTracker
from .windows_pipeline import (
  _hayabusa_index_name_from_path,
  prepare_ize_inputs,
  prepare_ize_source,
  run_hayabusa,
)

LOGGER = logging.getLogger(__name__)


@dataclass
class HayabusaPaths:
  hayabusa_dir: Path
  temp_root: Path
  state_file: Path


def build_paths(env: ProcessingEnv) -> HayabusaPaths:
  state_dir = env.state_dir
  state_dir.mkdir(parents=True, exist_ok=True)
  return HayabusaPaths(
      hayabusa_dir=env.data_root / "windows_4_hayabusa",
      temp_root=env.temp_root,
      state_file=state_dir / "hayabusa_pipeline.json",
  )


def ensure_dirs(paths: HayabusaPaths) -> None:
  paths.hayabusa_dir.mkdir(parents=True, exist_ok=True)
  paths.temp_root.mkdir(parents=True, exist_ok=True)


def collect_archives(path: Path) -> List[Path]:
  if path.is_file():
    return [path]
  archives: List[Path] = []
  for suffix in ("*.ize", "*.zip"):
    archives.extend(path.rglob(suffix))
  return sorted({p.resolve() for p in archives if p.is_file()})


def normalize_datetime_column(csv_path: Path) -> Path:
  """Normalize datetime column to YYYY-MM-DDTHH:MM:SS.mmmmmmZ in-place."""
  df = pd.read_csv(csv_path)
  if "datetime" not in df.columns:
    LOGGER.warning("No datetime column found in %s; skipping normalization.", csv_path)
    return csv_path
  df["datetime"] = (
      pd.to_datetime(df["datetime"], utc=True, errors="coerce")
      .dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
  )
  tmp = Path(tempfile.mktemp(prefix=f"{csv_path.stem}-", suffix=".csv", dir=csv_path.parent))
  df.to_csv(tmp, index=False)
  shutil.move(tmp, csv_path)
  return csv_path


def process_archive(
    archive: Path,
    env: ProcessingEnv,
    paths: HayabusaPaths,
    runner: CommandRunner,
    uploader: Optional[TimesketchUploader],
    dry_run: bool,
) -> bool:
  LOGGER.info("Processing %s", archive)
  ize_targets = prepare_ize_inputs(archive, env, dry_run)
  if not ize_targets:
    LOGGER.warning("No .ize found in %s", archive)
    return False

  ok = True
  for ize_path in ize_targets:
    safe_artifact = ize_path.stem
    work_dir = paths.temp_root / safe_artifact
    if not dry_run and work_dir.exists():
      shutil.rmtree(work_dir, ignore_errors=True)
    work_dir.mkdir(parents=True, exist_ok=True)

    if dry_run:
      LOGGER.info("[dry-run] Would mount %s and run Hayabusa", ize_path)
      continue

    try:
      source_dir, cleanup = prepare_ize_source(
          ize_path=ize_path,
          work_dir=work_dir,
          env=env,
          runner=runner,
          dry_run=dry_run,
      )
    except Exception as exc:  # pragma: no cover - defensive
      LOGGER.error("Failed to prepare %s: %s", ize_path, exc)
      ok = False
      continue

    try:
      output = run_hayabusa(
          extract_dir=source_dir,
          artifact=safe_artifact,
          env=env,
          paths=paths,
          runner=runner,
      )
      if output:
        normalize_datetime_column(output)
        if uploader:
          index_name = _hayabusa_index_name_from_path(output)
          uploaded = uploader.upload_file(
              file_path=output,
              data_type="csv",
              timeline_name=f"{safe_artifact}-hayabusa",
              description="Hayabusa detections",
              index_name=index_name,
              sketch_id=env.hayabusa_sketch_id,
          )
          if uploaded:
            LOGGER.info("Uploaded Hayabusa CSV %s to sketch %s", output, env.hayabusa_sketch_id)
          else:
            LOGGER.info("Skipped Hayabusa CSV %s (already uploaded or filtered)", output)
    finally:
      cleanup()
      shutil.rmtree(work_dir, ignore_errors=True)

  return ok


def run_pipeline(
    *,
    path: Path,
    env_file: Optional[str],
    dry_run: bool,
    no_upload: bool,
    reset_state: bool,
    force_reprocess: bool,
) -> int:
  env = load_env(env_file)
  paths = build_paths(env)
  ensure_dirs(paths)
  runner = CommandRunner(dry_run=dry_run)
  uploader = None if no_upload or dry_run else TimesketchUploader(env)
  tracker = StateTracker(paths.state_file)
  if reset_state:
    tracker.reset()

  archives = collect_archives(path)
  processed = 0
  for archive in archives:
    if not force_reprocess and tracker.is_processed(archive.name):
      LOGGER.info("Skipping already processed %s", archive.name)
      continue
    if process_archive(archive, env, paths, runner, uploader, dry_run):
      tracker.mark_processed(archive.name)
      processed += 1
  LOGGER.info("Hayabusa pipeline complete. Processed %d archive(s).", processed)
  return processed


def main() -> None:
  logging.basicConfig(
      level=logging.INFO,
      format="%(asctime)s %(levelname)s %(message)s",
  )
  parser = argparse.ArgumentParser(description="Hayabusa-only pipeline (IZE/Velociraptor zip).")
  parser.add_argument("path", type=Path, help="Path to an IZE file or directory of archives.")
  parser.add_argument("--env-file", default=None, help="Path to .timesketch_env override.")
  parser.add_argument("--dry-run", action="store_true", help="Plan actions without running tools.")
  parser.add_argument("--no-upload", action="store_true", help="Skip Timesketch upload.")
  parser.add_argument("--reset-state", action="store_true", help="Clear processed tracker before run.")
  parser.add_argument("--force-reprocess", action="store_true", help="Process even if already marked processed.")
  args = parser.parse_args()
  run_pipeline(
      path=args.path,
      env_file=args.env_file,
      dry_run=args.dry_run,
      no_upload=args.no_upload,
      reset_state=args.reset_state,
      force_reprocess=args.force_reprocess,
  )


if __name__ == "__main__":
  main()


