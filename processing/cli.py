from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
import time
from pathlib import Path
from typing import Optional

from .lib import CommandRunner, S3Watcher, TimesketchApiHelper, TimesketchUploader, load_env
from .lib.state_tracker import StateTracker
from .windows_pipeline import (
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

  subparsers.add_parser("watch-windows", parents=[common_watch], help="Looping watcher for Windows pipeline.")
  subparsers.add_parser("watch-linux", parents=[common_watch], help="Looping watcher for Linux pipeline.")

  process_parser = subparsers.add_parser("process", help="Process a specific local archive.")
  process_parser.add_argument("path", type=Path, help="Path to a local archive (.zip/.ize/.tar.gz).")
  process_parser.add_argument("--env-file", default=None)
  process_parser.add_argument("--type", choices=["windows", "linux"], default="windows")
  process_parser.add_argument("--dry-run", action="store_true")
  process_parser.add_argument("--no-upload", action="store_true")

  linux_l2t_parser = subparsers.add_parser("linux-log2timeline", help="Run log2timeline manually for a Linux archive.")
  linux_l2t_parser.add_argument("path", type=Path, help="Path to a local archive (.zip/.tar.gz/.tgz).")
  linux_l2t_parser.add_argument("--env-file", default=None)
  linux_l2t_parser.add_argument("--dry-run", action="store_true")
  linux_l2t_parser.add_argument("--no-upload", action="store_true")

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

  # New uploader commands
  uploader_parser = subparsers.add_parser("uploader", help="Enhanced Timesketch uploader with tracking.")
  uploader_parser.add_argument("--env-file", default=None)

  uploader_subparsers = uploader_parser.add_subparsers(dest="uploader_command", required=True)

  # Upload directory command
  dir_parser = uploader_subparsers.add_parser("directory", help="Upload all .plaso files from a directory.")
  dir_parser.add_argument("directory", type=Path, help="Directory containing .plaso files.")
  dir_parser.add_argument("--sketch-id", type=int, default=None, help="Sketch ID for uploads.")
  dir_parser.add_argument("--data-type", default="forensic_data", help="Data type label.")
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
    )
  elif args.command == "process":
    process_single(
        archive=args.path,
        pipeline=args.type,
        env_file=args.env_file,
        dry_run=args.dry_run,
        no_upload=args.no_upload,
    )
  elif args.command == "linux-log2timeline":
    run_linux_log2timeline(
        archive=args.path,
        env_file=args.env_file,
        dry_run=args.dry_run,
        no_upload=args.no_upload,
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
) -> None:
  while True:
    try:
      runner(
          env_file=env_file,
          sync_s3=not skip_sync,
          dry_run=dry_run,
          no_upload=no_upload,
      )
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
) -> None:
  env = load_env(env_file)
  runner = CommandRunner(dry_run=dry_run)
  upload_mode = (env.upload_mode or "opensearch_ts").lower()

  if pipeline == "windows":
    uploader = None if no_upload or dry_run else TimesketchUploader(env)
    use_jsonl_upload = no_upload or dry_run or upload_mode != "opensearch_ts"
    produce_jsonl = use_jsonl_upload or env.jsonl_export_only
    validate_windows_prereqs(env, produce_jsonl, use_jsonl_upload)
    api_helper = None
    if not use_jsonl_upload:
      api_helper = TimesketchApiHelper(env)
      api_helper.refresh_auth()
    paths = build_windows_paths(env)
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
    paths = build_linux_paths(env)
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
  paths = build_linux_paths(env)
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
  uploader = TimesketchUploader(env)
  count = uploader.upload_directory(
    directory=directory,
    data_type=data_type,
    sketch_id=sketch_id,
    recursive=recursive,
    force=force,
  )
  print(f"Uploaded {count} files from {directory}")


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


if __name__ == "__main__":
  main()
