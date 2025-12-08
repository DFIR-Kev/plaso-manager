from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from typing import Optional

from .lib import CommandRunner, TimesketchApiHelper, TimesketchUploader, load_env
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
    runner(
        env_file=env_file,
        sync_s3=not skip_sync,
        dry_run=dry_run,
        no_upload=no_upload,
    )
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
  uploader = None if no_upload or dry_run else TimesketchUploader(env)
  upload_mode = (env.upload_mode or "opensearch_ts").lower()
  use_jsonl_upload = no_upload or dry_run or upload_mode != "opensearch_ts"
  produce_jsonl = use_jsonl_upload or env.jsonl_export_only
  if pipeline == "windows":
    validate_windows_prereqs(env, produce_jsonl, use_jsonl_upload)
  else:
    validate_linux_prereqs(env, produce_jsonl, use_jsonl_upload)
  api_helper = None
  if not use_jsonl_upload:
    api_helper = TimesketchApiHelper(env)
    api_helper.refresh_auth()

  if pipeline == "windows":
    paths = build_windows_paths(env)
    ensure_windows_dirs(paths)
    tracker = StateTracker(paths.state_dir / "windows_manual.json")
    hayabusa_tracker = None
    if not env.windows_skip_hayabusa:
      hayabusa_tracker = StateTracker(paths.state_dir / "windows_hayabusa.json")
    if process_windows_archive(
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
    ):
      tracker.add(archive.name)
  else:
    paths = build_linux_paths(env)
    ensure_linux_dirs(paths)
    tracker = StateTracker(paths.state_dir / "linux_manual.json")
    if process_linux_archive(
        archive,
        env,
        paths,
        runner,
        uploader,
        dry_run,
        api_helper=api_helper,
        use_jsonl_upload=use_jsonl_upload,
        produce_jsonl=produce_jsonl,
    ):
      tracker.add(archive.name)


def show_status(env_file: Optional[str]) -> None:
  env = load_env(env_file)
  state_dir = env.data_root / "state"
  summaries = {}
  for name in ("windows_s3", "windows_pipeline", "linux_s3", "linux_pipeline"):
    path = state_dir / f"{name}.json"
    if not path.exists():
      continue
    try:
      data = json.loads(path.read_text())
    except json.JSONDecodeError:
      continue
    processed = data.get("processed") or data.keys()
    summaries[name] = len(processed)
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
  uploader.upload_file(
      file_path=file_path,
      data_type=data_type,
      timeline_name=timeline,
      sketch_id=sketch_id,
      description=description,
  )


if __name__ == "__main__":
  main()
