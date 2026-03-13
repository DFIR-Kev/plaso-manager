from __future__ import annotations

import argparse
import logging
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Tuple

import pandas as pd

from .lib import CommandRunner, TimesketchApiHelper, TimesketchUploader, load_env
from .lib.env import ProcessingEnv
from .lib.state_tracker import StateTracker
from .windows_pipeline import (
  _ensure_hayabusa_index,
  _hayabusa_index_name_from_path,
  prepare_ize_inputs,
  prepare_ize_source,
  run_hayabusa,
)
import re

LOGGER = logging.getLogger(__name__)


@dataclass
class HayabusaPaths:
  hayabusa_dir: Path
  temp_root: Path
  state_file: Path
  upload_state_file: Path


def build_paths(env: ProcessingEnv) -> HayabusaPaths:
  state_dir = env.state_dir
  state_dir.mkdir(parents=True, exist_ok=True)
  return HayabusaPaths(
      hayabusa_dir=env.data_root / "windows_4_hayabusa",
      temp_root=env.temp_root,
      state_file=state_dir / "hayabusa_pipeline.json",
      upload_state_file=state_dir / "hayabusa_uploads.json",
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


def collect_csv_files(path: Path) -> List[Path]:
  if path.is_file():
    return [path] if path.suffix.lower() == ".csv" else []
  csv_files = [p.resolve() for p in path.rglob("*.csv") if p.is_file()]
  return sorted(set(csv_files))


def upload_hayabusa_csvs(
    csv_path: Path,
    env: ProcessingEnv,
    paths: HayabusaPaths,
    dry_run: bool,
    force_upload: bool,
    reset_upload_state: bool,
) -> int:
  if not env.hayabusa_sketch_id:
    raise ValueError("TS_HAYABUSA_SKETCH_ID is required to upload Hayabusa CSVs.")

  csv_files = collect_csv_files(csv_path)
  if not csv_files:
    LOGGER.warning("No Hayabusa CSV files found at %s", csv_path)
    return 0

  tracker = StateTracker(paths.upload_state_file)
  if reset_upload_state:
    tracker.reset()
  uploader = None if dry_run else TimesketchUploader(env)
  uploaded = 0

  for csv_file in csv_files:
    file_key = str(csv_file.resolve())
    if not force_upload and tracker.is_processed(file_key):
      LOGGER.info("Skipping already uploaded Hayabusa CSV: %s", csv_file)
      continue

    if env.hayabusa_unified_timeline:
      timeline_name = env.hayabusa_unified_timeline
      index_name = (
          re.sub(r"[^a-z0-9_-]+", "-", env.hayabusa_unified_timeline.lower()).strip("-_")
          or "hayabusa-unified"
      )
    else:
      index_name = _hayabusa_index_name_from_path(csv_file)
      timeline_name = f"{csv_file.stem}-hayabusa"

    if not dry_run and env.hayabusa_custom_upload_map:
      _ensure_hayabusa_index(
          env=env,
          index_name=index_name,
          mapping_path=env.hayabusa_custom_upload_map,
          preprocessor_path=env.hayabusa_custom_ingest_preprocessor,
      )

    try:
      if dry_run:
        LOGGER.info("[dry-run] Would upload Hayabusa CSV %s", csv_file)
        continue
      if uploader and uploader.upload_file(
          file_path=csv_file,
          data_type="csv",
          timeline_name=timeline_name,
          description="Hayabusa detections",
          index_name=index_name,
          sketch_id=env.hayabusa_sketch_id,
          force=force_upload,
      ):
        uploaded += 1
        tracker.mark_processed(file_key)
      else:
        LOGGER.info("Uploader skipped Hayabusa CSV (already tracked by importer): %s", csv_file)
    except Exception as exc:
      tracker.mark_failed(file_key, str(exc))
      LOGGER.error("Failed to upload Hayabusa CSV %s: %s", csv_file, exc)
  return uploaded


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
          # Use unified timeline if configured, otherwise derive from artifact name
          if env.hayabusa_unified_timeline:
            timeline_name = env.hayabusa_unified_timeline
            index_name = re.sub(r"[^a-z0-9_-]+", "-", env.hayabusa_unified_timeline.lower()).strip("-_") or "hayabusa-unified"
          else:
            index_name = _hayabusa_index_name_from_path(output)
            timeline_name = f"{safe_artifact}-hayabusa"
          
          # Register timeline with Timesketch API
          api_helper = TimesketchApiHelper(env)
          api_helper.refresh_auth()
          
          try:
            registration = api_helper.register_opensearch_timeline(
                sketch_id=env.hayabusa_sketch_id,
                timeline_name=timeline_name,
                index_name=index_name,
                provider="Timesketch processing pipeline",
                context="Hayabusa CSV ingestion",
                data_label="csv",
            )
            LOGGER.info(
                "Registered Hayabusa timeline: %s (index: %s, timeline_id: %s)",
                timeline_name,
                registration.index_name,
                registration.timeline_id,
            )
          except Exception as exc:
            LOGGER.error("Failed to register Hayabusa timeline: %s", exc)
            continue
          
          # Ensure index exists with custom mapping if configured
          if env.hayabusa_custom_upload_map:
            try:
              _ensure_hayabusa_index(
                  env=env,
                  index_name=registration.index_name,
                  mapping_path=env.hayabusa_custom_upload_map,
                  preprocessor_path=env.hayabusa_custom_ingest_preprocessor,
              )
            except Exception as exc:
              LOGGER.warning(
                  "Failed to ensure Hayabusa index %s with custom mapping: %s. Continuing with default mapping.",
                  registration.index_name,
                  exc,
              )
          
          uploaded = uploader.upload_file(
              file_path=output,
              data_type="csv",
              timeline_name=timeline_name,
              description="Hayabusa detections",
              index_name=registration.index_name,
              sketch_id=env.hayabusa_sketch_id,
          )
          
          if uploaded:
            # Mark index as ready
            try:
              api_helper.mark_index_ready(registration.searchindex_id)
              LOGGER.info("Marked Hayabusa index %s as ready", registration.index_name)
            except Exception as exc:
              LOGGER.warning("Failed to mark index as ready: %s", exc)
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
    upload_csv_dir: Optional[Path],
    force_upload_csvs: bool,
    reset_upload_state: bool,
) -> int:
  env = load_env(env_file)
  paths = build_paths(env)
  ensure_dirs(paths)
  runner = CommandRunner(dry_run=dry_run)
  uploader = None if no_upload or dry_run else TimesketchUploader(env)
  tracker = StateTracker(paths.state_file)
  if reset_state:
    tracker.reset()

  if upload_csv_dir:
    return upload_hayabusa_csvs(
        upload_csv_dir,
        env,
        paths,
        dry_run,
        force_upload=force_upload_csvs,
        reset_upload_state=reset_upload_state,
    )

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
  parser.add_argument(
      "path",
      type=Path,
      nargs="?",
      default=Path("."),
      help="Path to an IZE file or directory of archives.",
  )
  parser.add_argument(
      "--upload-csv-dir",
      type=Path,
      default=None,
      help="Upload existing Hayabusa CSVs from a directory (skips archive processing).",
  )
  parser.add_argument(
      "--force-upload-csvs",
      action="store_true",
      help="Upload CSVs even if upload tracker already has entries.",
  )
  parser.add_argument(
      "--reset-upload-state",
      action="store_true",
      help="Clear Hayabusa CSV upload tracker before uploading.",
  )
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
      upload_csv_dir=args.upload_csv_dir,
      force_upload_csvs=args.force_upload_csvs,
      reset_upload_state=args.reset_upload_state,
  )


if __name__ == "__main__":
  main()


