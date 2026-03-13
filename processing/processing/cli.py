from __future__ import annotations

import argparse
import csv
import json
import logging
import re
import sys
import time
from pathlib import Path
from typing import Optional

from .lib import CommandRunner, S3Watcher, TimesketchApiHelper, TimesketchUploader, load_env
from .lib.env import ProcessingEnv
from .lib.state_tracker import StateTracker
from processing.parsers.teamcity.runner import parse_logs as parse_teamcity_logs
from .windows_pipeline import (
    _ensure_hayabusa_index,
    _hayabusa_index_name_from_path,
    build_paths as build_windows_paths,
    ensure_dirs as ensure_windows_dirs,
    process_archive as process_windows_archive,
    run_pipeline as run_windows_pipeline,
    validate_windows_prereqs,
)
from .linux_pipeline import (
    build_paths as build_linux_paths,
    ensure_dirs as ensure_linux_dirs,
    process_archive as process_linux_archive,
    run_pipeline as run_linux_pipeline,
    validate_linux_prereqs,
)

LOGGER = logging.getLogger(__name__)

def _split_custom_parsers(raw: Optional[str]) -> Optional[list[str]]:
  if raw is None:
    return None
  parts = [item.strip() for item in raw.split(",") if item.strip()]
  return parts or None

def main() -> None:
  parser = argparse.ArgumentParser(description="Timesketch processing orchestrator.")
  subparsers = parser.add_subparsers(dest="command", required=True)

  common_watch = argparse.ArgumentParser(add_help=False)
  common_watch.add_argument("--env-file", default=None)
  common_watch.add_argument("--interval", type=int, default=600, help="Seconds between iterations.")
  common_watch.add_argument("--no-upload", action="store_true")
  common_watch.add_argument("--dry-run", action="store_true")
  common_watch.add_argument("--once", action="store_true", help="Run a single iteration.")
  common_watch.add_argument("--skip-sync", action="store_true", help="Skip S3 sync stage.")
  common_watch.add_argument("--limit", type=int, default=None, help="Process up to N archives per iteration.")
  common_watch.add_argument("--test-state", action="store_true", help="Write state locks under the test subfolder.")

  subparsers.add_parser("watch-windows", parents=[common_watch], help="Looping watcher for Windows pipeline.")
  linux_watch_parser = subparsers.add_parser("watch-linux", parents=[common_watch], help="Looping watcher for Linux pipeline.")
  linux_watch_parser.add_argument("--custom-parsers", default=None, help="Comma-separated custom parsers to run (linux).")
  linux_watch_parser.add_argument("--custom-only", action="store_true", help="Run custom parsers only (skip Plaso).")
  linux_watch_parser.add_argument("--custom-continue", action="store_true", help="Run Plaso with custom parsers only.")
  linux_watch_parser.add_argument("--custom-upload", action="store_true", help="Upload custom parser JSONL outputs.")

  process_parser = subparsers.add_parser("process", help="Process a specific local archive.")
  process_parser.add_argument("path", type=Path, help="Path to a local archive (.zip/.ize/.tar.gz).")
  process_parser.add_argument("--env-file", default=None)
  process_parser.add_argument("--type", choices=["windows", "linux"], default="windows")
  process_parser.add_argument("--dry-run", action="store_true")
  process_parser.add_argument("--no-upload", action="store_true")
  process_parser.add_argument("--test-state", action="store_true", help="Write state locks under the test subfolder.")
  process_parser.add_argument("--custom-parsers", default=None, help="Comma-separated custom parsers to run (linux).")
  process_parser.add_argument("--custom-only", action="store_true", help="Run custom parsers only (skip Plaso).")
  process_parser.add_argument("--custom-continue", action="store_true", help="Run Plaso with custom parsers only.")
  process_parser.add_argument("--custom-upload", action="store_true", help="Upload custom parser JSONL outputs.")

  linux_l2t_parser = subparsers.add_parser("linux-log2timeline", help="Run log2timeline manually for a Linux archive.")
  linux_l2t_parser.add_argument("path", type=Path, help="Path to a local archive (.zip/.tar.gz/.tgz).")
  linux_l2t_parser.add_argument("--env-file", default=None)
  linux_l2t_parser.add_argument("--dry-run", action="store_true")
  linux_l2t_parser.add_argument("--no-upload", action="store_true")
  linux_l2t_parser.add_argument("--test-state", action="store_true", help="Write state locks under the test subfolder.")

  sync_parser = subparsers.add_parser("sync-s3", help="Mirror an S3 prefix locally.")
  sync_parser.add_argument("--env-file", default=None)
  sync_parser.add_argument("--bucket", default=None, help="S3 bucket name (overrides env).")
  sync_parser.add_argument("--prefix", default=None, help="Prefix/pseudo-folder within the bucket.")
  sync_parser.add_argument("--destination", type=Path, default=None, help="Local destination root directory.")
  sync_parser.add_argument("--state-file", type=Path, default=None, help="Override state file path.")
  sync_parser.add_argument("--prune", action="store_true", help="Remove local files no longer present in S3.")

  status_parser = subparsers.add_parser("status", help="Show tracker information.")
  status_parser.add_argument("--env-file", default=None)

  upload_parser = subparsers.add_parser("upload", help="Upload a file to Timesketch.")
  upload_parser.add_argument("file", type=Path, help="Path to an already generated file.")
  upload_parser.add_argument("--env-file", default=None)
  upload_parser.add_argument(
      "--type",
      choices=["jsonl", "csv"],
      required=True,
      help="Data label / type for the upload.",
  )
  upload_parser.add_argument("--timeline", required=True, help="Timeline name.")
  upload_parser.add_argument("--sketch-id", type=int, default=None, help="Override sketch ID.")
  upload_parser.add_argument("--description", default=None, help="Optional context string.")

  teamcity_parser = subparsers.add_parser("teamcity-parse", help="Parse TeamCity server logs to JSONL.")
  teamcity_parser.add_argument("--input", required=True, type=Path, help="Directory or log file path.")
  teamcity_parser.add_argument("--glob", default="teamcity-server.log*", help="Glob pattern for directories.")
  teamcity_parser.add_argument("--out", required=True, type=Path, help="Output JSONL path.")
  teamcity_parser.add_argument(
      "--chronological", action="store_true", default=True, help="Emit oldest->newest (default true)."
  )
  teamcity_parser.add_argument(
      "--no-chronological", dest="chronological", action="store_false", help="Emit current->older."
  )
  teamcity_parser.add_argument(
      "--assume-local-tz", action="store_true", default=True, help="Assume timestamps are local if tz absent."
  )
  teamcity_parser.add_argument(
      "--no-assume-local-tz",
      dest="assume_local_tz",
      action="store_false",
      help="Treat timestamps as UTC if tz absent.",
  )
  teamcity_parser.add_argument("--log-source", default="teamcity-server", help="Value for log_source field.")

  # New uploader commands
  uploader_parser = subparsers.add_parser("uploader", help="Enhanced Timesketch uploader with tracking.")
  uploader_parser.add_argument("--env-file", default=None)

  uploader_subparsers = uploader_parser.add_subparsers(dest="uploader_command", required=True)

  # Upload directory command
  dir_parser = uploader_subparsers.add_parser("directory", help="Upload all .plaso or .csv files from a directory.")
  dir_parser.add_argument("directory", type=Path, help="Directory containing .plaso or .csv files.")
  dir_parser.add_argument("--sketch-id", type=int, default=None, help="Sketch ID for uploads.")
  dir_parser.add_argument("--data-type", default="forensic_data", help="Data type label (auto-detected for Hayabusa CSVs).")
  dir_parser.add_argument("--recursive", action="store_true", help="Recurse into subdirectories.")
  dir_parser.add_argument("--force", action="store_true", help="Force re-upload of already tracked files.")

  # Upload sketch command
  sketch_parser = uploader_subparsers.add_parser("sketch", help="Upload from expected sketch directory.")
  sketch_parser.add_argument("sketch_id", type=int, help="Sketch ID to upload from.")
  sketch_parser.add_argument("--data-type", default="forensic_data", help="Data type label.")
  sketch_parser.add_argument("--recursive", action="store_true", help="Recurse into subdirectories.")
  sketch_parser.add_argument("--force", action="store_true", help="Force re-upload of already tracked files.")

  # Upload single file command
  file_parser = uploader_subparsers.add_parser("file", help="Upload a single .plaso file.")
  file_parser.add_argument("file", type=Path, help="Path to .plaso file.")
  file_parser.add_argument("--sketch-id", type=int, default=None, help="Sketch ID for upload.")
  file_parser.add_argument("--timeline-name", default=None, help="Custom timeline name.")
  file_parser.add_argument("--data-type", default="forensic_data", help="Data type label.")
  file_parser.add_argument("--force", action="store_true", help="Force re-upload if already tracked.")

  # Upload all sketches with defined paths
  all_parser = uploader_subparsers.add_parser("all-sketches", help="Upload from all sketches with defined paths.")
  all_parser.add_argument("--data-type", default="forensic_data", help="Data type label.")
  all_parser.add_argument("--recursive", action="store_true", help="Recurse into subdirectories.")
  all_parser.add_argument("--force", action="store_true", help="Force re-upload of already tracked files.")
  all_parser.add_argument("--dry-run", action="store_true", help="Show what would be uploaded without uploading.")

  # Show tracked uploads
  tracked_parser = uploader_subparsers.add_parser("tracked", help="Show tracked uploads.")
  tracked_parser.add_argument("--csv", action="store_true", help="Output as CSV.")

  args = parser.parse_args()

  if args.command == "watch-windows":
    run_watch_loop(
        runner=run_windows_pipeline,
        env_file=args.env_file,
        interval=args.interval,
        dry_run=args.dry_run,
        no_upload=args.no_upload,
        skip_sync=args.skip_sync,
        once=args.once,
        limit=args.limit,
        use_test_state=args.test_state,
    )
  elif args.command == "watch-linux":
    run_watch_loop(
        runner=run_linux_pipeline,
        env_file=args.env_file,
        interval=args.interval,
        dry_run=args.dry_run,
        no_upload=args.no_upload,
        skip_sync=args.skip_sync,
        once=args.once,
        limit=args.limit,
        custom_parsers=args.custom_parsers,
        custom_only=args.custom_only,
        custom_continue=args.custom_continue,
        custom_upload=args.custom_upload,
        use_test_state=args.test_state,
    )
  elif args.command == "process":
    process_single(
        archive=args.path,
        pipeline=args.type,
        env_file=args.env_file,
        dry_run=args.dry_run,
        no_upload=args.no_upload,
        custom_parsers=args.custom_parsers,
        custom_only=args.custom_only,
        custom_continue=args.custom_continue,
        custom_upload=args.custom_upload,
        use_test_state=args.test_state,
    )
  elif args.command == "linux-log2timeline":
    run_linux_log2timeline(
        archive=args.path,
        env_file=args.env_file,
        dry_run=args.dry_run,
        no_upload=args.no_upload,
        use_test_state=args.test_state,
    )
  elif args.command == "sync-s3":
    run_s3_sync(
        env_file=args.env_file,
        bucket=args.bucket,
        prefix=args.prefix,
        destination=args.destination,
        state_file=args.state_file,
        prune=args.prune,
    )
  elif args.command == "status":
    show_status(args.env_file)
  elif args.command == "upload":
    run_manual_upload(
        env_file=args.env_file,
        file_path=args.file,
        data_type=args.type,
        timeline=args.timeline,
        sketch_id=args.sketch_id,
        description=args.description,
    )
  elif args.command == "teamcity-parse":
    run_teamcity_parse(
        input_path=args.input,
        output_path=args.out,
        glob_pattern=args.glob,
        chronological=args.chronological,
        assume_local_tz=args.assume_local_tz,
        log_source=args.log_source,
    )
  elif args.command == "uploader":
    if args.uploader_command == "directory":
      run_uploader_directory(
        env_file=args.env_file,
        directory=args.directory,
        sketch_id=args.sketch_id,
        data_type=args.data_type,
        recursive=args.recursive,
        force=args.force,
      )
    elif args.uploader_command == "sketch":
      run_uploader_sketch(
        env_file=args.env_file,
        sketch_id=args.sketch_id,
        data_type=args.data_type,
        recursive=args.recursive,
        force=args.force,
      )
    elif args.uploader_command == "file":
      run_uploader_file(
        env_file=args.env_file,
        file_path=args.file,
        sketch_id=args.sketch_id,
        timeline_name=args.timeline_name,
        data_type=args.data_type,
        force=args.force,
      )
    elif args.uploader_command == "all-sketches":
      run_uploader_all_sketches(
        env_file=args.env_file,
        data_type=args.data_type,
        recursive=args.recursive,
        force=args.force,
        dry_run=args.dry_run,
      )
    elif args.uploader_command == "tracked":
      show_tracked_uploads(args.csv)


def run_watch_loop(
    *,
    runner,
    env_file: Optional[str],
    interval: int,
    dry_run: bool,
    no_upload: bool,
    skip_sync: bool,
    once: bool,
    limit: Optional[int],
    custom_parsers: Optional[str] = None,
    custom_only: bool = False,
    custom_continue: bool = False,
    custom_upload: bool = False,
    use_test_state: bool = False,
) -> None:
  while True:
    try:
      kwargs = dict(
          env_file=env_file,
          sync_s3=not skip_sync,
          limit=limit,
          dry_run=dry_run,
          no_upload=no_upload,
          use_test_state=use_test_state,
      )
      if runner is run_linux_pipeline:
        kwargs.update(
            custom_parsers=_split_custom_parsers(custom_parsers),
            custom_only=custom_only,
            custom_continue=custom_continue,
            custom_upload=custom_upload,
        )
      runner(**kwargs)
    except Exception:  # pragma: no cover - defensive
      LOGGER.exception("Watcher iteration failed; continuing after sleep.")
    if once:
      break
    time.sleep(interval)


def process_single(
    *,
    archive: Path,
    pipeline: str,
    env_file: Optional[str],
    dry_run: bool,
    no_upload: bool,
    custom_parsers: Optional[str] = None,
    custom_only: bool = False,
    custom_continue: bool = False,
    custom_upload: bool = False,
    use_test_state: bool = False,
) -> None:
  env = load_env(env_file)
  runner = CommandRunner(dry_run=dry_run)
  upload_mode = (env.upload_mode or "opensearch_ts").lower()
  upload_enabled = not (no_upload or dry_run)

  if pipeline == "windows":
    uploader = None if no_upload or dry_run else TimesketchUploader(env)
    use_jsonl_upload = upload_enabled and upload_mode != "opensearch_ts"
    produce_jsonl = env.jsonl_export_only or use_jsonl_upload
    validate_windows_prereqs(env, produce_jsonl, use_jsonl_upload)
    api_helper = None
    if not use_jsonl_upload:
      api_helper = TimesketchApiHelper(env)
      api_helper.refresh_auth()
    state_dir = env.state_dir / "test" if (use_test_state or env.use_test_state) else env.state_dir
    paths = build_windows_paths(env, state_dir=state_dir)
    ensure_windows_dirs(paths)
    tracker = StateTracker(paths.state_dir / "windows_pipeline.json")
    hayabusa_tracker = None
    if not env.windows_skip_hayabusa:
      hayabusa_tracker = StateTracker(paths.state_dir / "hayabusa_pipeline.json")
    claimed = False
    if not dry_run:
      if not tracker.claim(archive.name):
        print(f"{archive.name} is currently being processed by another worker; try again later.")
        return
      claimed = True
      tracker.set_active(archive.name)
    try:
      processed_ok = process_windows_archive(
          archive,
          env,
          paths,
          runner,
          uploader,
          dry_run,
          hayabusa_tracker,
          api_helper=api_helper,
          use_jsonl_upload=use_jsonl_upload,
          produce_jsonl=produce_jsonl,
          upload_enabled=upload_enabled,
      )
      if processed_ok:
        if not dry_run:
          tracker.mark_processed(archive.name)
    finally:
      if claimed:
        tracker.set_active(None)
        tracker.release(archive.name)
  else:
    upload_enabled = not (dry_run or no_upload)
    produce_jsonl = env.jsonl_export_only
    validate_linux_prereqs(env, produce_jsonl, upload_enabled)
    api_helper = None
    if upload_enabled:
      api_helper = TimesketchApiHelper(env)
      api_helper.refresh_auth()
    state_dir = env.state_dir / "test" if (use_test_state or env.use_test_state) else env.state_dir
    paths = build_linux_paths(env, state_dir=state_dir)
    ensure_linux_dirs(paths)
    tracker = StateTracker(paths.state_dir / "linux_pipeline.json")
    claimed = False
    if not dry_run:
      if tracker.is_failed(archive.name):
        print(f"{archive.name} previously failed; rerunning anyway.")
      if not tracker.claim(archive.name):
        print(f"{archive.name} is currently being processed by another worker; try again later.")
        return
      claimed = True
      tracker.set_active(archive.name)
    try:
      processed_ok = process_linux_archive(
          archive,
          env,
          paths,
          runner,
          dry_run,
          api_helper=api_helper,
          upload_enabled=upload_enabled,
          produce_jsonl=produce_jsonl,
          mode="ptt",
          custom_parsers=_split_custom_parsers(custom_parsers),
          custom_only=custom_only,
          custom_continue=custom_continue,
          custom_upload=custom_upload,
          tracker=None if dry_run else tracker,
      )
      if processed_ok:
        if not dry_run:
          tracker.mark_processed(archive.name)
    finally:
      if claimed:
        tracker.set_active(None)
        tracker.release(archive.name)


def run_linux_log2timeline(
    *,
    archive: Path,
    env_file: Optional[str],
    dry_run: bool,
    no_upload: bool,
    use_test_state: bool = False,
) -> None:
  env = load_env(env_file)
  runner = CommandRunner(dry_run=dry_run)
  upload_enabled = not (dry_run or no_upload)
  produce_jsonl = env.jsonl_export_only
  validate_linux_prereqs(env, produce_jsonl, upload_enabled)
  api_helper = None
  if upload_enabled:
    api_helper = TimesketchApiHelper(env)
    api_helper.refresh_auth()
  state_dir = env.state_dir / "test" if (use_test_state or env.use_test_state) else env.state_dir
  paths = build_linux_paths(env, state_dir=state_dir)
  ensure_linux_dirs(paths)
  tracker = StateTracker(paths.state_dir / "linux_pipeline.json")
  if not archive.exists():
    print(f"Archive {archive} does not exist.", file=sys.stderr)
    return
  if tracker.is_processed(archive.name):
    print(f"{archive.name} already processed; skipping.")
    return
  if tracker.is_failed(archive.name):
    print(f"{archive.name} previously failed; rerunning.")
  if not tracker.claim(archive.name):
    print(f"{archive.name} currently claimed by another worker; try again later.")
    return
  if not dry_run:
    tracker.set_active(archive.name)
  try:
    processed_ok = process_linux_archive(
        archive,
        env,
        paths,
        runner,
        dry_run,
        api_helper=api_helper,
        upload_enabled=upload_enabled,
        produce_jsonl=produce_jsonl,
        mode="log2timeline",
        tracker=None if dry_run else tracker,
    )
    if processed_ok and not dry_run:
      tracker.mark_processed(archive.name)
  finally:
    if not dry_run:
      tracker.set_active(None)
    tracker.release(archive.name)


def run_s3_sync(
    *,
    env_file: Optional[str],
    bucket: Optional[str],
    prefix: Optional[str],
    destination: Optional[Path],
    state_file: Optional[Path],
    prune: bool,
) -> None:
  env = load_env(env_file)
  resolved_bucket = bucket or env.s3_sync_bucket or env.windows_bucket
  if not resolved_bucket:
    print("Error: specify --bucket or set TS_S3_SYNC_BUCKET.", file=sys.stderr)
    sys.exit(1)

  resolved_prefix = prefix or env.s3_sync_prefix
  if not resolved_prefix:
    print("Error: specify --prefix or set TS_S3_SYNC_PREFIX.", file=sys.stderr)
    sys.exit(1)

  resolved_destination = Path(destination or env.s3_sync_destination or env.windows_watch_dir)
  resolved_destination = resolved_destination.expanduser()

  default_state = env.s3_sync_state_file or (env.state_dir / "s3_sync.json")
  resolved_state = Path(state_file or default_state).expanduser()

  watcher = S3Watcher(
      bucket=resolved_bucket,
      prefix=resolved_prefix,
      state_file=resolved_state,
  )
  synced = watcher.sync_prefix(resolved_destination, prune=prune)
  print(f"Synced {len(synced)} file(s) into {resolved_destination}")


def run_uploader_directory(
    *,
    env_file: Optional[str],
    directory: Path,
    sketch_id: Optional[int],
    data_type: str,
    recursive: bool,
    force: bool,
) -> None:
  env = load_env(env_file)
  
  if not directory.exists() or not directory.is_dir():
    raise ValueError(f"Directory does not exist: {directory}")
  
  uploaded_count = 0
  
  # Find all .plaso and .csv files
  patterns = ["**/*.plaso", "**/*.csv"] if recursive else ["*.plaso", "*.csv"]
  files_to_upload = []
  for pattern in patterns:
    files_to_upload.extend(directory.glob(pattern))
  
  if not files_to_upload:
    print(f"No files found in {directory}")
    return
  
  print(f"Found {len(files_to_upload)} file(s) to process")
  
  # For unified timeline, register once before processing files
  unified_registration = None
  if env.hayabusa_unified_timeline:
    api_helper = TimesketchApiHelper(env)
    api_helper.refresh_auth()
    timeline_name = env.hayabusa_unified_timeline
    index_name = re.sub(r"[^a-z0-9_-]+", "-", env.hayabusa_unified_timeline.lower()).strip("-_") or "hayabusa-unified"
    target_sketch_id = sketch_id or env.hayabusa_sketch_id
    if target_sketch_id:
      try:
        unified_registration = api_helper.register_opensearch_timeline(
            sketch_id=target_sketch_id,
            timeline_name=timeline_name,
            index_name=index_name,
            provider="Timesketch processing pipeline",
            context="Hayabusa CSV ingestion",
            data_label="csv",
        )
        print(f"Registered unified timeline: {timeline_name} (index: {index_name}, timeline_id: {unified_registration.timeline_id})")
        # Ensure index exists with custom mapping
        if env.hayabusa_custom_upload_map:
          try:
            _ensure_hayabusa_index(
                env=env,
                index_name=unified_registration.index_name,
                mapping_path=env.hayabusa_custom_upload_map,
                preprocessor_path=env.hayabusa_custom_ingest_preprocessor,
            )
          except Exception as exc:
            LOGGER.warning("Failed to ensure Hayabusa index with custom mapping: %s", exc)
      except Exception as exc:
        LOGGER.error("Failed to register unified timeline: %s", exc)
        print(f"Error: Failed to register unified timeline: {exc}")
        return
  
  # Process each file
  for idx, file_path in enumerate(files_to_upload, 1):
    if not file_path.is_file():
      continue
    
    try:
      print(f"\n[{idx}/{len(files_to_upload)}] Processing {file_path.name}...")
      
      # Determine data type for this file
      if file_path.suffix.lower() == ".csv":
        file_data_type = "csv"
        is_hayabusa = _is_hayabusa_csv(file_path, file_data_type)
      else:
        file_data_type = data_type
        is_hayabusa = False
      
      # Use hayabusa_sketch_id for Hayabusa CSVs if available
      target_sketch_id = sketch_id
      if is_hayabusa and env.hayabusa_sketch_id:
        target_sketch_id = target_sketch_id or env.hayabusa_sketch_id
      
      if not target_sketch_id:
        print(f"  ⚠ Skipping: sketch ID required (set --sketch-id or TS_HAYABUSA_SKETCH_ID)")
        LOGGER.warning(
            "Skipping %s: sketch ID required (set --sketch-id or TS_HAYABUSA_SKETCH_ID for Hayabusa CSVs)",
            file_path.name
        )
        continue
      
      # Upload with appropriate method
      if is_hayabusa:
        # For unified timeline, reuse the pre-registered timeline
        if unified_registration:
          # Use the pre-registered timeline, just upload the CSV
          print(f"  → Uploading to unified timeline '{unified_registration.timeline_name}' (index: {unified_registration.index_name})")
          uploader = TimesketchUploader(env)
          success = uploader.upload_file(
              file_path=file_path,
              data_type="csv",
              sketch_id=target_sketch_id,
              timeline_name=unified_registration.timeline_name,
              index_name=unified_registration.index_name,
              description="Hayabusa detections",
              force=force,
          )
          if success:
            print(f"  ✓ Uploaded {file_path.name}")
        else:
          # Individual timeline per file - use registration flow
          index_name = _hayabusa_index_name_from_path(file_path)
          stem = file_path.stem
          timeline_name = re.sub(r"(?i)[_-]hayabusa$", "", stem) or stem
          
          success = _upload_hayabusa_csv_with_registration(
              file_path=file_path,
              env=env,
              sketch_id=target_sketch_id,
              timeline_name=timeline_name,
              index_name=index_name,
              description="Hayabusa detections",
              force=force,
          )
      else:
        # Use standard uploader for non-Hayabusa files
        uploader = TimesketchUploader(env)
        success = uploader.upload_file(
            file_path=file_path,
            data_type=file_data_type,
            sketch_id=target_sketch_id,
            force=force,
        )
      
      if success:
        uploaded_count += 1
        LOGGER.info("Uploaded %s", file_path.name)
      else:
        print(f"  ⊘ Skipped (already uploaded or not eligible)")
        LOGGER.info("Skipped %s (already uploaded or not eligible)", file_path.name)
    
    except Exception as e:
      print(f"  ✗ Failed: {e}")
      LOGGER.error("Failed to upload %s: %s", file_path, e)
      continue
  
  # Mark unified timeline as ready after all files are uploaded
  if unified_registration and uploaded_count > 0:
    try:
      api_helper = TimesketchApiHelper(env)
      api_helper.refresh_auth()
      api_helper.mark_index_ready(unified_registration.searchindex_id)
      print(f"\n✓ Marked unified timeline '{unified_registration.timeline_name}' as ready (index: {unified_registration.index_name})")
      LOGGER.info("Marked unified Hayabusa index %s as ready", unified_registration.index_name)
    except Exception as exc:
      print(f"\n⚠ Failed to mark unified timeline as ready: {exc}")
      LOGGER.warning("Failed to mark unified index as ready: %s", exc)
  
  print(f"\n✓ Uploaded {uploaded_count} file(s) from {directory}")


def run_uploader_sketch(
    *,
    env_file: Optional[str],
    sketch_id: int,
    data_type: str,
    recursive: bool,
    force: bool,
) -> None:
  env = load_env(env_file)
  uploader = TimesketchUploader(env)
  try:
    count = uploader.upload_sketch_directory(
      sketch_id=sketch_id,
      data_type=data_type,
      recursive=recursive,
      force=force,
    )
    print(f"Uploaded {count} files from sketch {sketch_id}")
  except ValueError as e:
    print(f"Error: {e}", file=sys.stderr)
    sys.exit(1)


def _is_hayabusa_csv(file_path: Path, data_type: str) -> bool:
  """Check if a file is a Hayabusa CSV based on filename pattern or data_type."""
  if data_type.lower() != "csv":
    return False
  filename_lower = file_path.name.lower()
  return "hayabusa" in filename_lower or file_path.suffix.lower() == ".csv"


def _upload_hayabusa_csv_with_registration(
    *,
    file_path: Path,
    env: ProcessingEnv,
    sketch_id: int,
    timeline_name: str,
    index_name: Optional[str] = None,
    description: Optional[str] = None,
    force: bool = False,
) -> bool:
  """Upload a Hayabusa CSV with proper Timesketch registration and custom mapping."""
  # Use unified timeline/index if configured, otherwise derive from filename
  if env.hayabusa_unified_timeline:
    timeline_name = env.hayabusa_unified_timeline
    # Generate index name from unified timeline name (lowercase, safe chars only)
    index_name = re.sub(r"[^a-z0-9_-]+", "-", env.hayabusa_unified_timeline.lower()).strip("-_") or "hayabusa-unified"
  elif not index_name:
    index_name = _hayabusa_index_name_from_path(file_path)
  
  # Register timeline with Timesketch API
  api_helper = TimesketchApiHelper(env)
  api_helper.refresh_auth()
  
  try:
    registration = api_helper.register_opensearch_timeline(
        sketch_id=sketch_id,
        timeline_name=timeline_name,
        index_name=index_name,
        provider="Timesketch processing pipeline",
        context=description or "Hayabusa CSV ingestion",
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
    raise
  
  # Ensure OpenSearch index exists with custom mapping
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
  
  # Upload CSV using timesketch_importer
  print(f"Uploading {file_path.name} to timeline '{timeline_name}' (index: {registration.index_name})...")
  LOGGER.info("Uploading Hayabusa CSV %s to timeline %s (index: %s)", file_path.name, timeline_name, registration.index_name)
  uploader = TimesketchUploader(env)
  
  try:
    success = uploader.upload_file(
        file_path=file_path,
        data_type="csv",
        sketch_id=sketch_id,
        timeline_name=timeline_name,
        index_name=registration.index_name,
        description=description,
        force=force,
    )
  except Exception as exc:
    print(f"✗ Upload failed: {exc}")
    LOGGER.exception("Upload failed for %s", file_path)
    return False
  
  if success:
    print(f"  → CSV upload completed. Marking index as ready...")
    LOGGER.info("CSV upload completed. Marking index as ready...")
    # Mark index as ready
    try:
      api_helper.mark_index_ready(registration.searchindex_id)
      print(f"✓ Successfully uploaded and marked ready: {file_path.name}")
      print(f"  Timeline: '{timeline_name}' (ID: {registration.timeline_id})")
      print(f"  Index: {registration.index_name}")
      LOGGER.info("✓ Marked Hayabusa index %s as ready (timeline_id: %s)", registration.index_name, registration.timeline_id)
    except Exception as exc:
      print(f"⚠ Uploaded {file_path.name} but failed to mark index as ready: {exc}")
      LOGGER.exception("Failed to mark index as ready for %s", registration.index_name)
      # Still return True since upload succeeded
  else:
    print(f"⊘ Upload returned False for {file_path.name} (may have been skipped)")
    LOGGER.warning("Upload returned False for %s", file_path.name)
  
  return success


def run_uploader_file(
    *,
    env_file: Optional[str],
    file_path: Path,
    sketch_id: Optional[int],
    timeline_name: Optional[str],
    data_type: str,
    force: bool,
) -> None:
  env = load_env(env_file)
  
  # Check if this is a Hayabusa CSV and use registration flow
  if _is_hayabusa_csv(file_path, data_type):
    # Use unified timeline if configured, otherwise derive from filename
    if env.hayabusa_unified_timeline:
      timeline_name = env.hayabusa_unified_timeline
      index_name = re.sub(r"[^a-z0-9_-]+", "-", env.hayabusa_unified_timeline.lower()).strip("-_") or "hayabusa-unified"
    else:
      index_name = _hayabusa_index_name_from_path(file_path)
      if not timeline_name:
        # Derive timeline name from filename (strip _hayabusa suffix)
        stem = file_path.stem
        timeline_name = re.sub(r"(?i)[_-]hayabusa$", "", stem) or stem
    
    # Use hayabusa_sketch_id if available, otherwise fall back to provided sketch_id
    target_sketch_id = sketch_id or env.hayabusa_sketch_id
    if not target_sketch_id:
      raise ValueError(
          "Sketch ID required for Hayabusa upload. Set --sketch-id or TS_HAYABUSA_SKETCH_ID."
      )
    
    success = _upload_hayabusa_csv_with_registration(
        file_path=file_path,
        env=env,
        sketch_id=target_sketch_id,
        timeline_name=timeline_name,
        index_name=index_name,
        description="Hayabusa detections",
        force=force,
    )
  else:
    # Use standard upload for non-Hayabusa files
    uploader = TimesketchUploader(env)
    success = uploader.upload_file(
      file_path=file_path,
      data_type=data_type,
      sketch_id=sketch_id,
      timeline_name=timeline_name,
      force=force,
    )
  
  if success:
    print(f"Successfully uploaded {file_path}")
  else:
    print(f"Skipped {file_path} (already uploaded or not eligible)")


def run_uploader_all_sketches(
    *,
    env_file: Optional[str],
    data_type: str,
    recursive: bool,
    force: bool,
    dry_run: bool,
) -> None:
  from .lib.timesketch_uploader import SKETCH_MAPPING

  env = load_env(env_file)
  uploader = TimesketchUploader(env)

  # Find all sketches with defined paths
  sketches_with_paths = [
    (sketch_id, info) for sketch_id, info in SKETCH_MAPPING.items()
    if info[1] is not None  # Check if relative_path is defined
  ]

  if not sketches_with_paths:
    print("No sketches with defined paths found.")
    return

  print(f"Found {len(sketches_with_paths)} sketches with defined paths:")
  total_uploaded = 0

  for sketch_id, (timeline_name, relative_path) in sketches_with_paths:
    print(f"\n📁 Processing sketch {sketch_id}: {timeline_name}")
    print(f"   Expected path: {relative_path}")

    if dry_run:
      # Just show what would be done
      directory = Path(relative_path)
      if directory.exists():
        plaso_files = list(directory.glob("**/*.plaso" if recursive else "*.plaso"))
        print(f"   Would upload {len(plaso_files)} files")
        for file_path in plaso_files[:3]:  # Show first 3
          print(f"     - {file_path}")
        if len(plaso_files) > 3:
          print(f"     ... and {len(plaso_files) - 3} more")
      else:
        print(f"   Directory does not exist: {directory}")
      continue

    try:
      count = uploader.upload_sketch_directory(
        sketch_id=sketch_id,
        data_type=data_type,
        recursive=recursive,
        force=force,
      )
      print(f"   ✅ Uploaded {count} files")
      total_uploaded += count
    except ValueError as e:
      print(f"   ❌ Error: {e}")
    except Exception as e:
      print(f"   ❌ Unexpected error: {e}")

  print(f"\n🎉 Completed processing {len(sketches_with_paths)} sketches")
  print(f"   Total files uploaded: {total_uploaded}")


def show_tracked_uploads(csv_output: bool) -> None:
  tracker_csv = Path("timesketch_uploads.csv")
  if not tracker_csv.exists():
    print("No upload tracking file found.")
    return

  try:
    with tracker_csv.open('r', newline='', encoding='utf-8') as f:
      if csv_output:
        # Output raw CSV
        print(f.read().rstrip())
      else:
        # Pretty print as table
        reader = csv.DictReader(f)
        rows = list(reader)
        if not rows:
          print("No tracked uploads found.")
          return

        print(f"Tracked uploads: {len(rows)} files")
        print("-" * 80)
        for row in rows:
          status = "✓" if row['from_expected_location'] == 'yes' else "⚠" if row['from_expected_location'] == 'no' else "?"
          print(f"{status} {row['relative_path']}")
          print(f"   → {row['timeline_name']} (sketch {row['sketch_id']})")
          print()

  except (IOError, csv.Error) as e:
    print(f"Error reading tracker file: {e}", file=sys.stderr)
    sys.exit(1)


def show_status(env_file: Optional[str]) -> None:
  env = load_env(env_file)
  state_dir = env.state_dir
  summaries = {}
  for name in ("windows_s3", "windows_pipeline", "linux_s3", "linux_pipeline"):
    path = state_dir / f"{name}.json"
    state_path = StateTracker.find_latest_state_file(path) or path
    if not state_path.exists():
      continue
    try:
      data = json.loads(state_path.read_text())
    except json.JSONDecodeError:
      continue
    processed_entries = data.get("processed") or []
    if isinstance(processed_entries, list):
      processed_count = len(processed_entries)
    elif isinstance(processed_entries, dict):
      processed_count = len(processed_entries.keys())
    else:
      processed_count = 0
    failures = data.get("failed")
    failure_count = len(failures) if isinstance(failures, list) else 0
    summaries[name] = {
        "processed": processed_count,
        "failed": failure_count,
        "active": data.get("active"),
    }
  print(json.dumps(summaries, indent=2))


def run_manual_upload(
    *,
    env_file: Optional[str],
    file_path: Path,
    data_type: str,
    timeline: str,
    sketch_id: Optional[int],
    description: Optional[str],
) -> None:
  env = load_env(env_file)
  
  # Check if this is a Hayabusa CSV and use registration flow
  if _is_hayabusa_csv(file_path, data_type):
    # Use unified timeline if configured, otherwise use provided timeline or derive from filename
    if env.hayabusa_unified_timeline:
      timeline_name = env.hayabusa_unified_timeline
      index_name = re.sub(r"[^a-z0-9_-]+", "-", env.hayabusa_unified_timeline.lower()).strip("-_") or "hayabusa-unified"
    else:
      index_name = _hayabusa_index_name_from_path(file_path)
      timeline_name = timeline or re.sub(r"(?i)[_-]hayabusa$", "", file_path.stem) or file_path.stem
    
    # Use hayabusa_sketch_id if available, otherwise fall back to provided sketch_id
    target_sketch_id = sketch_id or env.hayabusa_sketch_id
    if not target_sketch_id:
      raise ValueError(
          "Sketch ID required for Hayabusa upload. Set --sketch-id or TS_HAYABUSA_SKETCH_ID."
      )
    
    success = _upload_hayabusa_csv_with_registration(
        file_path=file_path,
        env=env,
        sketch_id=target_sketch_id,
        timeline_name=timeline_name,
        index_name=index_name,
        description=description or "Hayabusa detections",
        force=False,
    )
  else:
    # Use standard upload for non-Hayabusa files
    uploader = TimesketchUploader(env)
    success = uploader.upload_file(
        file_path=file_path,
        data_type=data_type,
        timeline_name=timeline,
        sketch_id=sketch_id,
        description=description,
    )
  
  if success:
    print(f"Successfully uploaded {file_path}")
  else:
    print(f"Skipped upload for {file_path} (already tracked or not eligible)")


def run_teamcity_parse(
    *,
    input_path: Path,
    output_path: Path,
    glob_pattern: str,
    chronological: bool,
    assume_local_tz: bool,
    log_source: str,
) -> None:
  count = parse_teamcity_logs(
      input_path=input_path,
      output_path=output_path,
      glob_pattern=glob_pattern,
      chronological=chronological,
      assume_local_tz=assume_local_tz,
      log_source=log_source,
  )
  print(f"Parsed {count} TeamCity log lines into {output_path}")


if __name__ == "__main__":
  main()
