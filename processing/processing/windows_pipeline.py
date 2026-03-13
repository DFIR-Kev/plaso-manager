from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import re
import shlex
import shutil
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, IO, List, Optional

import requests

from .lib import (
    CommandRunner,
    S3Watcher,
    TimesketchApiHelper,
    TimesketchUploader,
    load_env,
)
from .lib.timesketch_api_helper import TimelineRegistration
from .lib.state_tracker import StateTracker
from .lib.subprocess_utils import CommandError, ensure_exists
from .lib.env import ProcessingEnv


LOGGER = logging.getLogger(__name__)
FUSE_BIND_HELPER = Path("/usr/local/bin/fuse-bind")
FUSE_UNBIND_HELPER = Path("/usr/local/bin/fuse-unbind")


@dataclass
class WindowsPaths:
  zip_dir: Path
  hayabusa_dir: Path
  plaso_dir: Path
  json_dir: Path
  state_dir: Path


def build_paths(env: ProcessingEnv, *, state_dir: Optional[Path] = None) -> WindowsPaths:
  return WindowsPaths(
      zip_dir=env.windows_watch_dir,
      hayabusa_dir=env.data_root / "windows_4_hayabusa",
      plaso_dir=env.data_root / "windows_9_plaso",
      json_dir=env.data_root / "windows_10_iso_jsonl",
      state_dir=state_dir or env.state_dir,
  )


def ensure_dirs(paths: WindowsPaths) -> None:
  for path in (paths.zip_dir, paths.hayabusa_dir, paths.plaso_dir, paths.json_dir, paths.state_dir):
    path.mkdir(parents=True, exist_ok=True)


def stage_from_s3(env, paths: WindowsPaths, dry_run: bool, tracker: StateTracker) -> List[Path]:
  if env.s3_sync_destination:
    LOGGER.info(
        "TS_S3_SYNC_DEST=%s configured; assuming external sync. Skipping Windows S3 download stage.",
        env.s3_sync_destination,
    )
    return []
  if not env.windows_bucket or not env.windows_prefix:
    return []
  watcher = S3Watcher(
      bucket=env.windows_bucket,
      prefix=env.windows_prefix,
      state_file=paths.state_dir / "windows_s3.json",
  )
  if dry_run:
    new_objs = watcher.list_new_objects()
    print(f"[dry-run] Would download {len(new_objs)} new objects")
    return []
  downloaded = watcher.download_new_objects(paths.zip_dir)
  for item in downloaded:
    tracker.mark_downloaded(item.name)
  return downloaded


def list_local_archives(paths: WindowsPaths) -> List[Path]:
  candidates: List[Path] = []
  for suffix in ("*.zip", "*.ize"):
    candidates.extend(paths.zip_dir.rglob(suffix))
  return sorted({path.resolve() for path in candidates if path.is_file()})


def process_archive(
    archive_path: Path,
    env,
    paths: WindowsPaths,
    runner: CommandRunner,
    uploader: Optional[TimesketchUploader],
    dry_run: bool,
    hayabusa_tracker: Optional[StateTracker] = None,
    *,
    api_helper: Optional[TimesketchApiHelper] = None,
    use_jsonl_upload: bool = True,
    produce_jsonl: bool = True,
    upload_enabled: bool = True,
) -> bool:
  identifier = archive_path.stem
  if not dry_run:
    _cleanup_temp_plaso_directory(env)
  ize_files = prepare_ize_inputs(archive_path, env, dry_run)
  if not ize_files:
    print(f"[!] No .ize files found in {archive_path}")
    return False

  if dry_run:
    print(f"[dry-run] Would process {archive_path} with {len(ize_files)} .ize file(s).")
    return True

  success = True
  for ize_path in ize_files:
    success &= process_ize(
        ize_path=ize_path,
        env=env,
        paths=paths,
        runner=runner,
        uploader=uploader,
        dry_run=dry_run,
        case_name=identifier,
        hayabusa_tracker=hayabusa_tracker,
        api_helper=api_helper,
        use_jsonl_upload=use_jsonl_upload,
        upload_enabled=upload_enabled,
        produce_jsonl=produce_jsonl,
    )

  return success


def prepare_ize_inputs(archive_path: Path, env, dry_run: bool) -> List[Path]:
  suffix = archive_path.suffix.lower()
  ize_targets: List[Path] = []
  if suffix == ".ize":
    if dry_run:
      return [archive_path]
    staged = _stage_ize_file(archive_path, env)
    ize_targets.append(staged)
    return ize_targets

  if suffix != ".zip":
    return []

  with zipfile.ZipFile(archive_path) as zf:
    for info in zf.infolist():
      if info.is_dir():
        continue
      if not info.filename.lower().endswith(".ize"):
        continue
      if not env.skip_velociraptor and "uploads/" not in info.filename.lower():
        continue
      if dry_run:
        ize_targets.append(Path(info.filename))
        continue
      staged = _stage_zip_member(zf, info, env)
      ize_targets.append(staged)
  return ize_targets


def process_ize(
    ize_path: Path,
    env,
    paths: WindowsPaths,
    runner: CommandRunner,
    uploader: Optional[TimesketchUploader],
    dry_run: bool,
    case_name: str,
    hayabusa_tracker: Optional[StateTracker] = None,
    api_helper: Optional[TimesketchApiHelper] = None,
    use_jsonl_upload: bool = True,
    produce_jsonl: bool = True,
    upload_enabled: bool = True,
) -> bool:
  artifact_display = ize_path.stem
  safe_artifact = _sanitize_identifier(artifact_display)
  work_dir = env.temp_root / safe_artifact
  if not dry_run and work_dir.exists():
    shutil.rmtree(work_dir, ignore_errors=True)
  work_dir.mkdir(parents=True, exist_ok=True)

  if not env.ize_password:
    raise ValueError("TS_IZE_PASSWORD is required to decrypt .ize files.")

  try:
    source_dir, cleanup_source = prepare_ize_source(
        ize_path=ize_path,
        work_dir=work_dir,
        env=env,
        runner=runner,
        dry_run=dry_run,
    )
  except CommandError as exc:
    LOGGER.error("Failed to mount %s via mount-zip: %s", ize_path.name, exc)
    return False
  try:
    hayabusa_csv: Optional[Path] = None
    hayabusa_tracker = None if env.windows_skip_hayabusa else hayabusa_tracker
    hayabusa_output = paths.hayabusa_dir / f"{safe_artifact}_hayabusa.csv"
    if env.windows_skip_hayabusa:
      LOGGER.info("Skipping Hayabusa for %s per TS_WINDOWS_SKIP_HAYABUSA.", artifact_display)
    else:
      already_processed = False
      legacy_key = _strip_hash_suffix(safe_artifact)
      if hayabusa_tracker:
        if hayabusa_tracker.is_processed(safe_artifact):
          already_processed = True
        elif legacy_key and hayabusa_tracker.is_processed(legacy_key):
          LOGGER.info(
              "Hayabusa was previously processed as %s; treating %s as done.",
              legacy_key,
              artifact_display,
          )
          hayabusa_tracker.mark_processed(safe_artifact)
          already_processed = True

      if already_processed:
        LOGGER.info("Hayabusa already processed for %s; skipping rerun.", artifact_display)
        if hayabusa_output.exists():
          hayabusa_csv = hayabusa_output
      else:
        hayabusa_csv = run_hayabusa(source_dir, safe_artifact, env, paths, runner)
        if hayabusa_tracker and hayabusa_csv:
          hayabusa_tracker.mark_processed(safe_artifact)
      if hayabusa_csv and uploader and not dry_run:
        # Use unified timeline if configured, otherwise derive from artifact name
        if env.hayabusa_unified_timeline:
          timeline_name = env.hayabusa_unified_timeline
          index_name = re.sub(r"[^a-z0-9_-]+", "-", env.hayabusa_unified_timeline.lower()).strip("-_") or "hayabusa-unified"
        else:
          index_name = _hayabusa_index_name_from_path(hayabusa_csv)
          timeline_name = f"{artifact_display}-hayabusa"
        _upload_timeline(
            uploader,
            hayabusa_csv,
            data_type="csv",
            timeline_name=timeline_name,
            description="Hayabusa detections",
            index_name=index_name,
            sketch_id=env.hayabusa_sketch_id,
            env=env,
        )

    # Run MFTECmd to extract MFT data if enabled
    bodyfile: Optional[Path] = None
    if not env.windows_skip_mftecmd:
      try:
        bodyfile = run_mftecmd(
            source_dir=source_dir,
            work_dir=work_dir,
            artifact=safe_artifact,
            env=env,
            runner=runner,
        )
        if bodyfile:
          LOGGER.info("MFTECmd generated bodyfile: %s", bodyfile)
        else:
          LOGGER.warning("MFTECmd did not generate a bodyfile for %s (no $MFT found)", artifact_display)
      except Exception as exc:
        LOGGER.error("MFTECmd failed for %s: %s. Continuing without bodyfile.", artifact_display, exc, exc_info=True)
        bodyfile = None
    else:
      LOGGER.info("Skipping MFTECmd for %s per TS_WINDOWS_SKIP_MFTECMD.", artifact_display)

    target_sketch_id: Optional[int] = None

    if env.windows_skip_plaso:
      LOGGER.info("Skipping log2timeline/psort for %s per TS_WINDOWS_SKIP_PLASO.", artifact_display)
      if not dry_run and ize_path.parent == env.temp_root and ize_path.exists():
        ize_path.unlink()
      return True

    # Use IZE filename (without extension and timestamp) for plaso storage file
    plaso_base_name = _strip_timestamp_from_ize_name(ize_path.name)
    timeline_label = f"{normalize_plaso_artifact(artifact_display)}"
    storage_path = env.temp_root / f"{plaso_base_name}.plaso"
    # Create log file in /tmp root with same name as plaso storage file (not cleaned up)
    log_file_path = SHORT_SYMLINK_ROOT / f"{plaso_base_name}.log"
    LOGGER.info("Plaso log file will be written to: %s", log_file_path)
    
    # Use /tmp/HOSTNAME as source directory to ensure Plaso can parse MFT and other root-level files
    # This allows Plaso to see the full structure including C/$MFT, C/Windows/, etc.
    # Exclude MFT parsers if MFTECmd generated a bodyfile (MFTECmd handles MFT parsing)
    exclude_mft = not env.windows_skip_mftecmd and bodyfile is not None
    storage = run_log2timeline(
        source_dir=source_dir,
        artifact=safe_artifact,
        env=env,
        runner=runner,
        parser_filter=env.windows_parser_filter,
        filter_file=env.windows_filter_file,
        storage_path=storage_path,
        log_file=log_file_path,
        exclude_mft_parsers=exclude_mft,
    )
    if storage is None:
      return False

    # Ingest MFTECmd bodyfile into the plaso storage if available
    if bodyfile:
      try:
        ingest_bodyfile(
            storage=storage,
            bodyfile=bodyfile,
            env=env,
            runner=runner,
        )
        LOGGER.info("Successfully ingested MFTECmd bodyfile into plaso storage for %s", artifact_display)
      except Exception as exc:
        LOGGER.error("Failed to ingest bodyfile for %s: %s. Continuing with existing plaso data.", artifact_display, exc, exc_info=True)

    run_tagging_pass(
        storage=storage,
        env=env,
        runner=runner,
        tag_file=env.tag_file_windows,
        tagging_enabled=env.tagging_windows_enabled,
    )
    backup_plaso(storage, plaso_base_name, paths, dry_run)

    converted_iso: Optional[Path] = None
    iso_gz: Optional[Path] = None
    jsonl_path: Optional[Path] = None

    if produce_jsonl:
      jsonl_path = run_psort(
          storage=storage,
          artifact=safe_artifact,
          env=env,
          runner=runner,
          tag_file=env.tag_file_windows,
          tagging_enabled=env.tagging_windows_enabled,
          run_tagging=False,
      )
      if jsonl_path is None:
        return False

      converted_iso = convert_jsonl(jsonl_path, runner, env, dry_run)
      if converted_iso is None:
        return False

      iso_gz = gzip_jsonl(converted_iso, dry_run)
      backup_converted_jsonl(converted_iso, iso_gz, safe_artifact, paths, dry_run)
      if use_jsonl_upload and uploader and not dry_run:
        if target_sketch_id is None:
          target_sketch_id = _require_windows_sketch_id(env)
        _upload_timeline(
            uploader,
            converted_iso,
            data_type="jsonl",
            timeline_name=timeline_label,
            description="Plaso timeline",
            sketch_id=target_sketch_id,
        )
      cleanup_local(jsonl_path, converted_iso, iso_gz, dry_run)

    if not use_jsonl_upload:
      if dry_run:
        LOGGER.info("[dry-run] Would upload Plaso file for %s using ts_upload_plaso.py", artifact_display)
      else:
        if upload_enabled:
          target_sketch_id = target_sketch_id or _require_windows_sketch_id(env)
          _upload_via_script(storage, target_sketch_id, env, runner, dry_run)

    if not dry_run and ize_path.parent == env.temp_root and ize_path.exists():
      ize_path.unlink()
    return True
  finally:
    cleanup_source()
def run_hayabusa(extract_dir: Path, artifact: str, env, paths: WindowsPaths, runner: CommandRunner) -> Optional[Path]:
  hayabusa_root = ensure_exists(env.hayabusa_path, "Hayabusa root")
  binary = hayabusa_root / "hayabusa"
  if not binary.exists():
    binary = hayabusa_root / "hayabusa.appimage"
  ensure_exists(binary, "Hayabusa binary")
  evtx_files = list(extract_dir.rglob("*.evtx"))
  if not evtx_files:
    print(f"[i] No EVTX files found for {artifact}; skipping Hayabusa.")
    return None
  output_path = paths.hayabusa_dir / f"{artifact}_hayabusa.csv"
  cmd = [
      str(binary),
      "csv-timeline",
      "-d",
      str(extract_dir),
      "-o",
      str(output_path),
      "-p",
      "timesketch-verbose",
      "--ISO-8601",
      "--quiet",
      "--no-summary",
      "--no-color",
      "--no-wizard",
  ]
  if env.hayabusa_rules:
    cmd.extend(["--rules", str(env.hayabusa_rules)])
  runner.run(cmd, check=True)
  return output_path


def _hayabusa_index_name_from_path(output_path: Path) -> str:
  """Derive an OpenSearch index name from the Hayabusa output filename."""
  stem = output_path.stem
  # Strip a trailing _hayabusa or -hayabusa suffix (case-insensitive).
  stem = re.sub(r"(?i)[_-]hayabusa$", "", stem)
  # Lowercase and replace unsupported chars with dashes.
  safe = re.sub(r"[^a-z0-9_-]+", "-", stem.lower())
  safe = safe.strip("-_") or "hayabusa-index"
  return safe


def run_mftecmd(
    source_dir: Path,
    work_dir: Path,
    artifact: str,
    env,
    runner: CommandRunner,
) -> Optional[Path]:
  runner_cmd = _build_mftecmd_command(env)
  candidates: List[Path] = []
  for pattern in ("$MFT", "$mft", "*.mft", "*.MFT"):
    try:
      candidates.extend(source_dir.rglob(pattern))
    except (OSError, RuntimeError) as exc:
      LOGGER.debug("Error while searching for %s under %s: %s", pattern, source_dir, exc)
  candidates = [path for path in candidates if path.exists()]

  if not candidates:
    # Some archives flatten Windows paths (e.g., DESKTOP\C\$MFT). Search by substring.
    try:
      for path in source_dir.rglob("*"):
        if "$MFT" in path.name.upper():
          candidates.append(path)
    except (OSError, RuntimeError) as exc:
      LOGGER.debug("Fallback MFT search failed under %s: %s", source_dir, exc)

  if not candidates:
    LOGGER.warning(
        "[!] No MFT files found for %s under %s; continuing without bodyfile.",
        artifact,
        source_dir,
    )
    try:
      sample = list(source_dir.iterdir())[:5]
      LOGGER.debug(
          "Sample entries under %s: %s",
          source_dir,
          ", ".join(str(p.name) for p in sample),
      )
    except OSError:
      pass
    return None

  target_mft = max(candidates, key=lambda p: p.stat().st_size)
  drive_letter = "C"
  # Handle both forward slashes (after rehydration) and backslashes (original Windows paths)
  # Pattern: /HOSTNAME/C/$MFT or HOSTNAME\C\$MFT
  match = re.search(r"[/\\]([A-Za-z])[/\\]\$MFT", str(target_mft))
  if match:
    drive_letter = match.group(1).upper()
  # Extract hostname from path like /tmp/HOSTNAME/C/$MFT or HOSTNAME/C/$MFT
  host_match = re.search(r"([A-Za-z0-9._-]+)[/\\][A-Za-z][/\\]\$MFT", str(target_mft))
  if not host_match:
    # Try pattern without drive letter: /tmp/HOSTNAME/$MFT (flattened structure)
    host_match = re.search(r"([A-Za-z0-9._-]+)[/\\]\$MFT", str(target_mft))
  host_name = host_match.group(1) if host_match else artifact
  LOGGER.info("Using MFT candidate %s for %s (host=%s)", target_mft, artifact, host_name)
  work_dir.mkdir(parents=True, exist_ok=True)
  bodyfile = work_dir / f"{host_name}.body"
  body_dir = bodyfile.parent
  body_dir.mkdir(parents=True, exist_ok=True)
  cmd = runner_cmd + [
      "-f",
      str(target_mft),
      "--body",
      str(body_dir),
      "--bodyf",
      bodyfile.name,
      "--bdl",
      drive_letter,
  ]
  runner.run(cmd, check=True)
  return bodyfile


def run_log2timeline(
    source_dir: Path,
    artifact: str,
    env: ProcessingEnv,
    runner: CommandRunner,
    parser_filter: Optional[str],
    filter_file: Optional[Path],
    storage_path: Optional[Path] = None,
    log_file: Optional[Path] = None,
    exclude_mft_parsers: bool = False,
    process_memory_limit: Optional[int] = None,
    worker_memory_limit: Optional[int] = None,
) -> Optional[Path]:
  storage = storage_path or (env.temp_root / artifact / f"{artifact}.plaso")
  storage.parent.mkdir(parents=True, exist_ok=True)
  args = [
      "--storage-file",
      str(storage),
  ]
  if env.l2t_timezone:
    args.extend(["-z", env.l2t_timezone])
  if env.l2t_status_view:
    args.extend(["--status_view", env.l2t_status_view])
  # Use provided log_file, or fall back to env.l2t_logfile
  log_path = log_file or env.l2t_logfile
  if log_path:
    args.extend(["--logfile", str(log_path)])
  
  # Handle parser filter with MFT exclusions if MFTECmd is being used
  effective_parser_filter = parser_filter
  if exclude_mft_parsers:
    mft_exclusions = "!mft,!usnjrnl,!filestat"
    if effective_parser_filter:
      # Merge existing filter with exclusions, avoiding duplicates
      existing_parts = [p.strip() for p in effective_parser_filter.split(",")]
      exclusion_parts = [p.strip() for p in mft_exclusions.split(",")]
      # Only add exclusions that aren't already present
      new_parts = [p for p in exclusion_parts if p not in existing_parts]
      if new_parts:
        effective_parser_filter = f"{effective_parser_filter},{','.join(new_parts)}"
      else:
        effective_parser_filter = effective_parser_filter  # All exclusions already present
    else:
      effective_parser_filter = mft_exclusions
    LOGGER.info("Excluding MFT parsers (!mft,!usnjrnl,!filestat) for %s (MFTECmd will handle MFT)", artifact)
  
  if effective_parser_filter:
    args.extend(["--parsers", effective_parser_filter])
  if filter_file:
    args.extend(["-f", str(filter_file)])
  if env.l2t_filter_file and not filter_file:
    args.extend(["-f", str(env.l2t_filter_file)])
  # Use workers from env, default to 16 if not set
  # For very large datasets (>20GB plaso files), consider reducing workers to 8-12
  # to avoid MemoryError during attribute container cache merge operations
  workers = env.windows_l2t_workers or 16
  
  # Cap workers at 16 for memory safety with large datasets
  # The attribute container cache can grow very large during merge operations
  # If experiencing MemoryError, reduce TS_WINDOWS_L2T_WORKERS to 8-12
  if workers > 16:
    LOGGER.warning(
        "Worker count %d exceeds recommended maximum of 16. "
        "For large datasets, consider reducing to 8-12 to avoid MemoryError. "
        "Set TS_WINDOWS_L2T_WORKERS in .timesketch_env to adjust.",
        workers
    )
    workers = 16
  
  if workers:
    args.extend(["--workers", str(workers)])
    LOGGER.info("Using %d worker(s) for log2timeline (reduce if experiencing MemoryError)", workers)
  
  # Set memory limits (defaults are 4GB process / 2GB worker in Plaso)
  # If not provided, default to high limits (30GB/8GB) for Windows pipeline behavior
  proc_limit = process_memory_limit if process_memory_limit is not None else 32212254720 # 30 GiB
  work_limit = worker_memory_limit if worker_memory_limit is not None else 8589934592   # 8 GiB
  
  args.extend(["--process_memory_limit", str(proc_limit)])
  args.extend(["--worker_memory_limit", str(work_limit)])
  LOGGER.info("Set Plaso memory limits: Process=%s bytes, Worker=%s bytes", proc_limit, work_limit)
  
  # Verify source directory exists and is accessible before running plaso
  LOGGER.info("Verifying source directory before running log2timeline: %s", source_dir)
  if not source_dir.exists():
    LOGGER.error("Source directory %s does not exist", source_dir)
    raise CommandError(f"Source directory {source_dir} does not exist before running log2timeline")
  
  # Check if it's a symlink
  if source_dir.is_symlink():
    target = source_dir.readlink()
    LOGGER.info("Source directory %s is a symlink pointing to %s", source_dir, target)
    if not target.exists():
      LOGGER.error("Symlink target %s does not exist", target)
      raise CommandError(f"Source directory {source_dir} is a symlink but target {target} does not exist")
    if not target.is_dir():
      LOGGER.error("Symlink target %s is not a directory", target)
      raise CommandError(f"Source directory {source_dir} is a symlink but target {target} is not a directory")
  
  if not source_dir.is_dir():
    LOGGER.error("Source path %s exists but is not a directory (is_file=%s, is_symlink=%s)", 
                source_dir, source_dir.is_file(), source_dir.is_symlink())
    raise CommandError(f"Source path {source_dir} exists but is not a directory")
  
  try:
    # Try to list contents to ensure it's accessible
    contents = list(source_dir.iterdir())
    LOGGER.info("Source directory %s is accessible and contains %d items", source_dir, len(contents))
    if len(contents) == 0:
      LOGGER.error("Source directory %s is empty - cannot run plaso on empty directory", source_dir)
      raise CommandError(f"Source directory {source_dir} is empty - extraction may have failed or directory was created as fallback")
  except OSError as e:
    LOGGER.error("Source directory %s exists but is not accessible: %s", source_dir, e)
    raise CommandError(f"Source directory {source_dir} exists but is not accessible: {e}")
  
  # Final check - resolve symlinks to get the actual path
  actual_source = source_dir.resolve() if source_dir.exists() else source_dir
  LOGGER.info("Running log2timeline on source directory: %s (resolved: %s)", source_dir, actual_source)
  
  # Double-check the resolved path exists
  if not actual_source.exists():
    LOGGER.error("Resolved source directory %s does not exist", actual_source)
    raise CommandError(f"Resolved source directory {actual_source} does not exist")
  if not actual_source.is_dir():
    LOGGER.error("Resolved source path %s is not a directory", actual_source)
    raise CommandError(f"Resolved source path {actual_source} is not a directory")
  
  args.append(str(source_dir))
  
  runner.run_plaso("log2timeline.py", args, proc_env=env, cwd=source_dir)
  return storage


def ingest_bodyfile(
    storage: Path,
    bodyfile: Optional[Path],
    env: ProcessingEnv,
    runner: CommandRunner,
) -> None:
  """
  Ingest MFTECmd-generated bodyfile into existing plaso storage.
  
  MFTECmd outputs pipe-delimited bodyfile format per dfImageTools specification:
  MD5|name|inode|mode_as_string|UID|GID|size|atime|mtime|ctime|crtime
  
  The bodyfile parser expects this exact format. Paths use forward slashes even for NTFS.
  The existing Linux bodyfile mapping/preprocessor (linux_plaso_custom_mapping.json and
  linux_plaso_ingest_preprocessor.json) should work for Windows bodyfiles as well, as they
  handle the standard bodyfile format and extract file_name/directory from the filename field.
  """
  if not bodyfile or not bodyfile.exists():
    return
  storage.parent.mkdir(parents=True, exist_ok=True)
  args = [
      "--storage-file",
      str(storage),
      "--parsers=bodyfile",
      str(bodyfile),
  ]
  if env.l2t_timezone:
    args.extend(["-z", env.l2t_timezone])
  if env.l2t_logfile:
    args.extend(["--logfile", str(env.l2t_logfile)])
  # Use workers from env, default to 16 if not set
  workers = env.windows_l2t_workers or 16
  if workers:
    args.extend(["--workers", str(workers)])
  runner.run_plaso("log2timeline.py", args, proc_env=env, cwd=bodyfile.parent)


def run_tagging_pass(
    *,
    storage: Path,
    env: ProcessingEnv,
    runner: CommandRunner,
    tag_file: Optional[Path],
    tagging_enabled: bool,
) -> None:
  if not tagging_enabled or not tag_file:
    return
  tag_path = ensure_exists(tag_file, "Plaso tag file")
  tag_args = [
      "--analysis",
      "tagging",
      "--tagging-file",
      str(tag_path),
      "-o",
      "null",
  ]
  if env.l2t_logfile:
    tag_args.extend(["--logfile", str(env.l2t_logfile)])
  tag_args.append(str(storage))
  runner.run_plaso("psort.py", tag_args, proc_env=env, cwd=storage.parent)


def run_psort(
    storage: Path,
    artifact: str,
    env: ProcessingEnv,
    runner: CommandRunner,
    tag_file: Optional[Path],
    tagging_enabled: bool,
    *,
    run_tagging: bool = True,
) -> Optional[Path]:
  jsonl_path = storage.with_suffix(".jsonl")
  if run_tagging:
    run_tagging_pass(
        storage=storage,
        env=env,
        runner=runner,
        tag_file=tag_file,
        tagging_enabled=tagging_enabled,
    )
  args = [
      "-o",
      "json_line",
      "-w",
      str(jsonl_path),
  ]
  if env.l2t_timezone:
      args.extend(["--output-time-zone", env.l2t_timezone])
  if env.l2t_logfile:
      args.extend(["--logfile", str(env.l2t_logfile)])
  args.append(str(storage))
  runner.run_plaso("psort.py", args, proc_env=env, cwd=storage.parent)
  return jsonl_path


def run_psort_opensearch(
    storage: Path,
    env: ProcessingEnv,
    runner: CommandRunner,
    registration: TimelineRegistration,
    tag_file: Optional[Path],
    tagging_enabled: bool,
    *,
    run_tagging: bool = True,
) -> None:
  if run_tagging:
    run_tagging_pass(
        storage=storage,
        env=env,
        runner=runner,
        tag_file=tag_file,
        tagging_enabled=tagging_enabled,
    )

  args = [
      "-o",
      "opensearch_ts",
      str(storage),
      "--server",
      env.opensearch_host,
      "--port",
      str(env.opensearch_port),
      "--index_name",
      registration.index_name,
      "--timeline_identifier",
      str(registration.timeline_id),
  ]
  status_view = env.l2t_status_view or "none"
  args.extend(["--status_view", status_view])
  if env.l2t_logfile:
    args.extend(["--logfile", str(env.l2t_logfile)])
  # Use custom mappings if specified, otherwise use default Timesketch mappings
  mapping_file = env.windows_custom_upload_map or env.opensearch_mappings
  if mapping_file:
    args.extend(["--opensearch-mappings", str(mapping_file)])
  if env.opensearch_user:
    args.extend(["--opensearch_user", env.opensearch_user])
  if env.opensearch_password:
    args.extend(["--opensearch_password", env.opensearch_password])
  if env.opensearch_use_ssl:
    args.append("--use_ssl")
    if env.opensearch_ca_certs:
      args.extend(["--ca_certificates_file_path", str(env.opensearch_ca_certs)])
  if env.opensearch_flush_interval:
    args.extend(["--flush_interval", str(env.opensearch_flush_interval)])
  runner.run_plaso("psort.py", args, proc_env=env, cwd=storage.parent)


def gzip_jsonl(jsonl_path: Path, dry_run: bool) -> Path:
  gz_path = jsonl_path.with_suffix(jsonl_path.suffix + ".gz")
  if dry_run:
    return gz_path
  with jsonl_path.open("rb") as src, gzip.open(gz_path, "wb") as dst:
    shutil.copyfileobj(src, dst)
  return gz_path


def convert_jsonl(
    jsonl_path: Path,
    runner: CommandRunner,
    env: ProcessingEnv,
    dry_run: bool,
) -> Optional[Path]:
  def _destination(path: Path) -> Path:
    base = path.with_suffix("") if path.suffix == ".gz" else path
    return base.parent / f"{base.stem}-iso.jsonl"

  if dry_run:
    return _destination(jsonl_path)
  script_path = env.converter_script
  if not script_path.exists():
    raise FileNotFoundError(
      f"Converter script not found at {script_path}. "
      "Update TS_CONVERTER_SCRIPT in .timesketch_env to point to "
      "processing/tools/convert_plaso_timestamps.py (or your custom path)."
    )
  cmd = [
      "python3",
      str(script_path),
      str(jsonl_path),
      "-o",
      str(jsonl_path.parent),
      "--overwrite",
  ]
  runner.run(cmd, check=True, cwd=script_path.parent)
  return _destination(jsonl_path)


def backup_plaso(storage: Path, artifact: str, paths, dry_run: bool) -> Path:
  safe_artifact = normalize_plaso_artifact(artifact)
  final_plaso = paths.plaso_dir / f"{safe_artifact}.plaso"
  if dry_run:
    return final_plaso
  
  # Verify storage file exists before attempting backup
  if not storage.exists():
    raise FileNotFoundError(
        f"Plaso storage file not found at {storage}. "
        "The file may have been cleaned up prematurely or log2timeline failed to create it."
    )
  
  if not storage.is_file():
    raise ValueError(f"Plaso storage path {storage} exists but is not a file")
  
  # Ensure destination directory exists
  paths.plaso_dir.mkdir(parents=True, exist_ok=True)
  
  # Copy the file
  try:
    shutil.copy2(storage, final_plaso)
    LOGGER.info("Successfully backed up Plaso storage file: %s -> %s", storage, final_plaso)
    
    # Remove the source file after successful backup to free up space
    try:
      storage.unlink()
      LOGGER.info("Removed source Plaso storage file: %s", storage)
    except OSError as e:
      LOGGER.warning("Failed to remove source Plaso storage file %s: %s", storage, e)
  except (OSError, shutil.Error) as e:
    raise IOError(f"Failed to copy Plaso storage file from {storage} to {final_plaso}: {e}")
  
  return final_plaso


def backup_converted_jsonl(
    converted_iso: Optional[Path],
    iso_gz: Optional[Path],
    artifact: str,
    paths,
    dry_run: bool,
) -> Optional[Path]:
  if converted_iso is None:
    return None
  final_iso_dir = paths.json_dir
  safe_artifact = normalize_plaso_artifact(artifact)
  final_iso = final_iso_dir / f"{safe_artifact}-iso.jsonl"
  final_iso_gz = final_iso.with_suffix(".jsonl.gz")
  if dry_run:
    return final_iso_gz
  final_iso_dir.mkdir(parents=True, exist_ok=True)
  try:
    shutil.copy2(converted_iso, final_iso)
    if iso_gz and iso_gz.exists():
      shutil.copy2(iso_gz, final_iso_gz)
    else:
      with open(final_iso, "rb") as src, gzip.open(final_iso_gz, "wb") as dst:
        shutil.copyfileobj(src, dst)
    
    # Remove source files after successful backup to free up space
    try:
      if converted_iso.exists():
        converted_iso.unlink()
        LOGGER.info("Removed source converted JSONL file: %s", converted_iso)
    except OSError as e:
      LOGGER.warning("Failed to remove source converted JSONL file %s: %s", converted_iso, e)
    
    try:
      if iso_gz and iso_gz.exists():
        iso_gz.unlink()
        LOGGER.info("Removed source gzipped JSONL file: %s", iso_gz)
    except OSError as e:
      LOGGER.warning("Failed to remove source gzipped JSONL file %s: %s", iso_gz, e)
  except (OSError, shutil.Error) as e:
    raise IOError(f"Failed to backup converted JSONL files: {e}")
  
  return final_iso_gz


def cleanup_local(
    jsonl_path: Optional[Path],
    converted_iso: Optional[Path],
    iso_gz: Optional[Path],
    dry_run: bool,
) -> None:
  if dry_run:
    return
  for path in (jsonl_path, converted_iso, iso_gz):
    if path and path.exists():
      path.unlink()


def _upload_via_script(
    storage_path: Path,
    sketch_id: int,
    env: ProcessingEnv,
    runner: CommandRunner,
    dry_run: bool,
) -> None:
  """Upload a Plaso storage file using the ts_upload_plaso.py script."""
  script_path = Path(__file__).parent.parent / "scripts" / "ts_upload" / "ts_upload_plaso.py"
  if not script_path.exists():
    raise FileNotFoundError(f"Upload script not found: {script_path}")

  cmd = [
      "python3", str(script_path),
      "--sketch-id", str(sketch_id),
      "--file", str(storage_path),
  ]

  # Use Windows custom mappings if available
  if env.windows_custom_upload_map and env.windows_custom_upload_map.exists():
    cmd.append("--use-windows-mappings")

  if dry_run:
    cmd.append("--dry-run")

  try:
    runner.run(cmd, check=True)
    LOGGER.info("Successfully uploaded %s via ts_upload_plaso.py", storage_path)
  except CommandError as e:
    LOGGER.error("Failed to upload %s via ts_upload_plaso.py: %s", storage_path, e)
    raise


def _ensure_hayabusa_index(
    env: ProcessingEnv,
    index_name: str,
    mapping_path: Optional[Path],
    preprocessor_path: Optional[Path] = None,
) -> None:
  """Ensure Hayabusa index exists with custom mapping before CSV upload."""
  if not mapping_path or not mapping_path.exists():
    return  # No custom mapping configured, let timesketch_importer handle index creation

  # Use upload OpenSearch settings if available, fall back to regular settings
  os_host = env.upload_opensearch_host or env.opensearch_host
  os_port = env.upload_opensearch_port or env.opensearch_port
  os_use_ssl = env.upload_opensearch_use_ssl if env.upload_opensearch_use_ssl is not None else env.opensearch_use_ssl
  os_verify = env.upload_opensearch_verify_certs if env.upload_opensearch_verify_certs is not None else env.opensearch_verify_certs
  os_ca_certs = env.upload_opensearch_ca_certs or env.opensearch_ca_certs

  scheme = "https" if os_use_ssl else "http"
  base_url = f"{scheme}://{os_host}:{os_port}"

  auth = None
  if env.opensearch_user and env.opensearch_password:
    auth = (env.opensearch_user, env.opensearch_password)

  verify = False
  if os_use_ssl:
    if os_verify:
      verify = str(os_ca_certs) if os_ca_certs and os_ca_certs.exists() else True
    else:
      verify = False

  # Check if index already exists
  head_resp = requests.head(f"{base_url}/{index_name}", auth=auth, verify=verify, timeout=10)
  if head_resp.status_code == 200:
    LOGGER.debug("Hayabusa index %s already exists", index_name)
    return

  if head_resp.status_code not in (400, 404):
    head_resp.raise_for_status()

  # Create index with custom mapping
  LOGGER.info("Creating Hayabusa index %s with custom mapping from %s", index_name, mapping_path)
  payload = json.loads(mapping_path.read_text(encoding="utf-8"))

  # Add ingest pipeline if provided
  if preprocessor_path and preprocessor_path.exists():
    pipeline_name = preprocessor_path.stem
    settings = payload.setdefault("settings", {})
    index_settings = settings.setdefault("index", {})
    index_settings["default_pipeline"] = pipeline_name
    LOGGER.info("Setting default pipeline '%s' for Hayabusa index %s", pipeline_name, index_name)

  create_resp = requests.put(
      f"{base_url}/{index_name}",
      json=payload,
      auth=auth,
      verify=verify,
      timeout=30,
  )
  if create_resp.status_code not in (200, 201):
    LOGGER.warning(
        "Failed to create Hayabusa index %s with custom mapping: %s %s",
        index_name,
        create_resp.status_code,
        create_resp.text,
    )
    # Don't raise - let timesketch_importer try with default mapping
  else:
    LOGGER.info("Successfully created Hayabusa index %s with custom mapping", index_name)

    # Ensure index is open
    open_resp = requests.post(
        f"{base_url}/{index_name}/_open",
        auth=auth,
        verify=verify,
        timeout=30,
    )
    if open_resp.status_code not in (200, 404):
      if "already open" not in open_resp.text.lower():
        LOGGER.warning("Failed to open Hayabusa index %s: %s", index_name, open_resp.text)


def _upload_timeline(
    uploader: Optional[TimesketchUploader],
    file_path: Optional[Path],
    *,
    data_type: str,
    timeline_name: str,
    description: str,
    index_name: Optional[str] = None,
    sketch_id: Optional[int] = None,
    env: Optional[ProcessingEnv] = None,
) -> None:
  if not uploader or not file_path:
    return

  # For Hayabusa CSV uploads, ensure index exists with custom mapping if configured
  if data_type == "csv" and env and index_name:
    if env.hayabusa_custom_upload_map:
      try:
        _ensure_hayabusa_index(
            env=env,
            index_name=index_name,
            mapping_path=env.hayabusa_custom_upload_map,
            preprocessor_path=env.hayabusa_custom_ingest_preprocessor,
        )
      except Exception as exc:
        LOGGER.warning(
            "Failed to ensure Hayabusa index %s with custom mapping: %s. Continuing with default mapping.",
            index_name,
            exc,
        )

  try:
    uploader.upload_file(
        file_path,
        data_type=data_type,
        timeline_name=timeline_name,
        description=description,
        index_name=index_name,
        sketch_id=sketch_id,
    )
  except Exception:  # pragma: no cover - defensive logging
    LOGGER.exception("Timesketch upload failed for %s", file_path)


def _require_windows_sketch_id(env) -> int:
  sketch_id = env.windows_sketch_id or env.other_sketch_id
  if sketch_id is None:
    raise ValueError(
        "Set TS_WINDOWS_SKETCH_ID (or TS_OTHER_SKETCH_ID as fallback) to enable Windows uploads."
    )
  return sketch_id


def validate_windows_prereqs(
    env: ProcessingEnv,
    produce_jsonl: bool,
    use_jsonl_upload: bool,
) -> None:
  issues: List[str] = []

  def _check_path(path: Optional[Path], label: str, fix: str) -> None:
    if path is None:
      issues.append(f"{label} path not configured. {fix}")
    elif not path.exists():
      issues.append(f"{label} not found at {path}. {fix}")

  if produce_jsonl:
    _check_path(
        env.converter_script,
        "Converter script",
        f"Set TS_CONVERTER_SCRIPT (e.g., 'processing/tools/convert_plaso_timestamps.py').",
    )

  if env.tagging_windows_enabled:
    _check_path(
        env.tag_file_windows,
        "Windows tag file",
        "Set TS_WINDOWS_TAG_FILE to a valid tag_windows.txt.",
    )

  if not use_jsonl_upload:
    _check_path(
        env.opensearch_mappings,
        "OpenSearch mappings file",
        "Set TS_OPENSEARCH_MAPPINGS to a valid plaso.mappings file.",
    )

    # Check optional custom mappings for Windows (future extensibility)
    if env.windows_custom_upload_map and not env.windows_custom_upload_map.exists():
      issues.append(
          f"Custom upload mapping file not found: {env.windows_custom_upload_map}\n"
          "Set TS_WINDOWS_CUSTOM_UPLOAD_MAP to a valid mapping file or leave empty to use default Timesketch mappings."
      )

  if issues:
    raise FileNotFoundError("Windows pipeline preflight failed:\n- " + "\n- ".join(issues))


def _stage_ize_file(source: Path, env: ProcessingEnv) -> Path:
  base = _sanitize_identifier(source.stem) or "artifact"
  env.temp_root.mkdir(parents=True, exist_ok=True)
  candidate = _unique_stage_path(env, base, source.suffix or ".ize")
  shutil.copy2(source, candidate)
  return candidate


def _stage_zip_member(zf: zipfile.ZipFile, info: zipfile.ZipInfo, env: ProcessingEnv) -> Path:
  base_name = Path(info.filename).name
  base = _sanitize_identifier(Path(base_name).stem) or "artifact"
  env.temp_root.mkdir(parents=True, exist_ok=True)
  extension = Path(base_name).suffix or ".ize"
  candidate = _unique_stage_path(env, base, extension)
  with zf.open(info) as source, candidate.open("wb") as target:
    shutil.copyfileobj(source, target)
  return candidate


def _sanitize_identifier(value: str) -> str:
  safe = re.sub(r"[^A-Za-z0-9._-]", "-", value)
  return safe or "case"


def _unique_stage_path(env: ProcessingEnv, base: str, suffix: str) -> Path:
  suffix_value = suffix if suffix.startswith(".") else f".{suffix}"
  candidate = env.temp_root / f"{base}{suffix_value}"
  counter = 1
  while candidate.exists():
    candidate = env.temp_root / f"{base}-{counter}{suffix_value}"
    counter += 1
  return candidate


def normalize_plaso_artifact(name: str) -> str:
  """Normalize artifact names for Plaso outputs."""
  cleaned = name
  if cleaned.lower().startswith("uac-"):
    cleaned = cleaned[4:]
  if cleaned.endswith(".tar"):
    cleaned = cleaned[:-4]
  cleaned = cleaned.strip("-_")
  return cleaned or name


def _strip_hash_suffix(name: str) -> Optional[str]:
  """Return the artifact name without the trailing '-<hash>' suffix if present."""
  match = re.match(r"^(?P<base>.+)-([0-9a-f]{8})$", name)
  if not match:
    return None
  return match.group("base")


def _shorten_name(name: str, max_length: int = 50) -> str:
  if len(name) <= max_length:
    return name
  base, dot, ext = name.partition(".")
  if len(ext) > 10:
    ext = ext[:10]
  if len(base) <= max_length:
    base = base[:max_length]
  half = (max_length - len(ext) - 3) // 2
  return f"{base[:half]}...{base[-half:]}{dot}{ext}" if ext else f"{base[:half]}...{base[-half:]}"


def _unar_available() -> bool:
  return shutil.which("unar") is not None


def _extract_long_path(message: str, output_root: Path) -> Optional[str]:
  marker = "File name too long : "
  if marker not in message:
    return None
  path = message.split(marker, 1)[-1].splitlines()[0].strip()
  if not path.startswith(str(output_root)):
    return None
  relative = path[len(str(output_root)) :].lstrip("/").replace("'", "")
  relative = relative.replace("/", "\\")
  return relative.rstrip("\\n")


def run_pipeline(
    *,
    env_file: Optional[str] = None,
    sync_s3: bool = False,
    limit: Optional[int] = None,
    dry_run: bool = False,
    no_upload: bool = False,
    use_test_state: bool = False,
) -> int:
  env = load_env(env_file)
  state_dir = env.state_dir / "test" if (use_test_state or env.use_test_state) else env.state_dir
  paths = build_paths(env, state_dir=state_dir)
  ensure_dirs(paths)
  runner = CommandRunner(dry_run=dry_run)
  upload_mode = (env.upload_mode or "opensearch_ts").lower()
  upload_enabled = not (no_upload or dry_run)
  use_jsonl_upload = upload_enabled and upload_mode != "opensearch_ts"
  produce_jsonl = env.jsonl_export_only or use_jsonl_upload
  validate_windows_prereqs(env, produce_jsonl, use_jsonl_upload)
  uploader = None if no_upload or dry_run else TimesketchUploader(env)
  api_helper = None
  if not use_jsonl_upload:
    api_helper = TimesketchApiHelper(env)
    api_helper.refresh_auth()

  tracker = StateTracker(paths.state_dir / "windows_pipeline.json")
  hayabusa_tracker = None
  if not env.windows_skip_hayabusa:
    hayabusa_tracker = StateTracker(paths.state_dir / "hayabusa_pipeline.json")

  if sync_s3:
    stage_from_s3(env, paths, dry_run, tracker)
  archives = list_local_archives(paths)
  processed = 0
  for archive in archives:
    if limit and processed >= limit:
      break
    if tracker.is_processed(archive.name):
      continue
    claimed = False
    if not dry_run:
      if not tracker.claim(archive.name):
        LOGGER.info(
            "Archive %s already claimed by another worker; skipping for now.",
            archive.name,
        )
        continue
      claimed = True
    try:
      if process_archive(
          archive,
          env,
          paths,
          runner,
          uploader,
          dry_run,
          hayabusa_tracker,
          api_helper=api_helper,
          use_jsonl_upload=use_jsonl_upload,
          upload_enabled=upload_enabled,
          produce_jsonl=produce_jsonl,
      ):
        if not dry_run:
          tracker.mark_processed(archive.name)
        processed += 1
    finally:
      if claimed:
        tracker.release(archive.name)

  print(f"[*] Windows pipeline complete. Processed {processed} archive(s).")
  return processed


def main() -> None:
  parser = argparse.ArgumentParser(description="Process Windows Velociraptor/UAC artifacts.")
  parser.add_argument("--env-file", default=None, help="Path to .timesketch_env override.")
  parser.add_argument("--sync-s3", action="store_true", help="Download new objects from S3 before processing.")
  parser.add_argument("--limit", type=int, default=None, help="Limit number of archives to process.")
  parser.add_argument("--dry-run", action="store_true", help="Plan actions without executing external tools.")
  parser.add_argument("--no-upload", action="store_true", help="Skip Timesketch uploads.")
  args = parser.parse_args()

  run_pipeline(
      env_file=args.env_file,
      sync_s3=args.sync_s3,
      limit=args.limit,
      dry_run=args.dry_run,
      no_upload=args.no_upload,
  )


if __name__ == "__main__":
  main()


def _build_mftecmd_command(env: ProcessingEnv) -> List[str]:
  override = env.mftecmd_path or os.environ.get("TS_MFTECMD_PATH")
  if override:
    parts = shlex.split(override)
    if not parts:
      raise ValueError("TS_MFTECMD_PATH is set but empty.")
    return parts
  return ["mftecmd"]


SHORT_SYMLINK_ROOT = Path("/tmp")


def _strip_timestamp_from_ize_name(ize_filename: str) -> str:
  """
  Remove timestamp suffix from IZE filename.
  
  Removes patterns like _YYYYMMDDHHMMSS (14 digits) or _YYYYMMDDHHMM (12 digits)
  that appear before the file extension.
  
  Args:
    ize_filename: IZE filename (with or without .ize extension)
  
  Returns:
    Filename with timestamp removed
  """
  # Remove .ize extension if present
  if ize_filename.endswith('.ize'):
    ize_filename = ize_filename[:-4]
  
  # Pattern: _ followed by 12-14 digits at the end
  # This matches timestamps like _20251125091900 or _202511250919
  pattern = r'_(\d{12,14})$'
  result = re.sub(pattern, '', ize_filename)
  return result


def _reset_path(path: Path) -> None:
  """Remove an existing path, whether it is a file, symlink, or directory."""
  try:
    if path.is_symlink():
      path.unlink()
      return
  except OSError:
    pass
  if not path.exists():
    return
  if path.is_file():
    path.unlink()
  else:
    shutil.rmtree(path, ignore_errors=True)


def _rehydrate_backslash_tree(root_path: Path) -> None:
  """
  Rehydrate directory structure by converting backslashes to forward slashes.
  
  After 7za extraction on Linux, Windows paths with backslashes become literal
  backslashes in directory/filenames. This function converts them to proper
  directory structures while preserving all metadata (timestamps, permissions, ownership).
  
  Args:
    root_path: Root directory to search for backslash-containing paths (e.g., /tmp)
  """
  if not root_path.exists() or not root_path.is_dir():
    return
  
  # Collect all paths that need rehydration, processing bottom-up
  # We'll process directories and files separately to handle nested structures
  paths_to_process: list[tuple[Path, Path]] = []  # (old_path, new_path)
  
  # First, check direct children of root_path for flat filenames with backslashes
  # (7za may create files like "HOSTNAME\C\Windows\..." directly in /tmp)
  try:
    direct_children_count = 0
    for item in root_path.iterdir():
      item_name = item.name
      if "\\" in item_name:
        direct_children_count += 1
        # Convert backslashes to forward slashes and create directory structure
        new_name = item_name.replace("\\", "/")
        if "/" in new_name:
          # Split into directory components
          parts = new_name.split("/")
          if item.is_dir():
            # For directories, all parts are directory components
            new_dir = root_path
            for part in parts:
              new_dir = new_dir / part
            new_path = new_dir
          else:
            # For files, last part is filename, rest are directories
            new_filename = parts[-1]
            new_dir_parts = parts[:-1]
            new_dir = root_path
            for part in new_dir_parts:
              new_dir = new_dir / part
            new_path = new_dir / new_filename
        else:
          # No slashes after conversion, just rename in place
          new_path = root_path / new_name
        
        paths_to_process.append((item, new_path))
    
    if direct_children_count > 0:
      LOGGER.info("Found %d direct children with backslashes in %s", direct_children_count, root_path)
  except OSError as e:
    LOGGER.warning("Error reading %s during rehydration: %s", root_path, e)
  
  # Walk the tree bottom-up (depth-first, deepest first) to process children before parents
  for dirpath, dirnames, filenames in os.walk(root_path, topdown=False):
    dirpath_obj = Path(dirpath)
    
    # Skip if we're at the root and already processed its direct children
    if dirpath_obj == root_path:
      continue
    
    # Process files first
    for filename in filenames:
      if "\\" in filename:
        old_path = dirpath_obj / filename
        # Convert backslashes to forward slashes
        new_name = filename.replace("\\", "/")
        # If the new name contains slashes, we need to create intermediate dirs
        if "/" in new_name:
          # Split into directory components and final filename
          parts = new_name.split("/")
          new_filename = parts[-1]
          new_dir_parts = parts[:-1]
          # Build new path relative to current directory
          new_dir = dirpath_obj
          for part in new_dir_parts:
            new_dir = new_dir / part
            new_dir.mkdir(parents=True, exist_ok=True)
          new_path = new_dir / new_filename
        else:
          new_path = dirpath_obj / new_name
        
        paths_to_process.append((old_path, new_path))
    
    # Process directories
    for dirname in dirnames:
      if "\\" in dirname:
        old_path = dirpath_obj / dirname
        # Convert backslashes to forward slashes
        new_name = dirname.replace("\\", "/")
        # If the new name contains slashes, we need to create intermediate dirs
        if "/" in new_name:
          # Split into directory components
          parts = new_name.split("/")
          new_dir = dirpath_obj
          for part in parts:
            new_dir = new_dir / part
          new_path = new_dir
        else:
          new_path = dirpath_obj / new_name
        
        paths_to_process.append((old_path, new_path))
  
  # Now process all paths, creating directory structure as needed
  # Sort by depth (deepest first) so parent directories are created before children
  # This ensures nested structures are handled correctly
  def path_depth(path_tuple: tuple[Path, Path]) -> int:
    """Return the depth of the path (number of components)."""
    return len(path_tuple[0].parts)
  
  paths_to_process.sort(key=path_depth, reverse=True)
  
  if paths_to_process:
    LOGGER.info("Rehydrating %d path(s) with backslashes", len(paths_to_process))
    # Log some examples of what we're processing
    for old_path, new_path in paths_to_process[:3]:
      LOGGER.debug("Will rehydrate: %s -> %s", old_path, new_path)
  
  processed_count = 0
  for old_path, new_path in paths_to_process:
    if not old_path.exists():
      continue
    
    # Skip if new path already exists and is correct
    if new_path.exists() and new_path.samefile(old_path):
      continue
    
    try:
      # Get metadata from old path before moving
      stat_info = old_path.stat()
      
      # Ensure parent directory of new path exists (this creates the full path including top-level dirs)
      try:
        new_path.parent.mkdir(parents=True, exist_ok=True)
      except OSError as e:
        LOGGER.warning("Failed to create parent directory %s: %s", new_path.parent, e)
        continue
      
      if old_path.is_dir():
        # For directories, we need to move the entire tree
        if new_path.exists():
          # Target already exists - likely already processed or duplicate from 7za
          # Just remove the old path (it's a duplicate with backslashes)
          LOGGER.debug("Target directory %s already exists during rehydration, skipping duplicate %s", new_path, old_path)
          try:
            shutil.rmtree(old_path, ignore_errors=True)
          except OSError:
            pass
          continue
        else:
          # Move the entire directory tree
          shutil.move(str(old_path), str(new_path))
        
        # Preserve directory metadata
        try:
          os.chmod(new_path, stat_info.st_mode)
          os.utime(new_path, (stat_info.st_atime, stat_info.st_mtime))
          if hasattr(os, 'chown'):
            try:
              os.chown(new_path, stat_info.st_uid, stat_info.st_gid)
            except (OSError, PermissionError):
              pass  # May not have permission to change ownership
        except OSError:
          pass
      else:
        # For files, move and preserve metadata
        if new_path.exists():
          # If target exists, remove it first (shouldn't happen in normal flow)
          new_path.unlink()
        
        shutil.move(str(old_path), str(new_path))
        
        # Preserve file metadata
        try:
          os.chmod(new_path, stat_info.st_mode)
          os.utime(new_path, (stat_info.st_atime, stat_info.st_mtime))
          if hasattr(os, 'chown'):
            try:
              os.chown(new_path, stat_info.st_uid, stat_info.st_gid)
            except (OSError, PermissionError):
              pass  # May not have permission to change ownership
        except OSError:
          pass
    
    except (OSError, shutil.Error) as e:
      LOGGER.warning("Failed to rehydrate %s -> %s: %s", old_path, new_path, e)
      continue
    
    processed_count += 1
  
  if paths_to_process:
    LOGGER.info("Rehydration complete: processed %d/%d path(s)", processed_count, len(paths_to_process))
  
  # Clean up any empty directories left behind
  try:
    for dirpath, dirnames, filenames in os.walk(root_path, topdown=False):
      dirpath_obj = Path(dirpath)
      # Don't remove the root path itself
      if dirpath_obj != root_path and not any(dirpath_obj.iterdir()):
        try:
          dirpath_obj.rmdir()
        except OSError:
          pass
  except OSError:
    pass


def prepare_ize_source(
    ize_path: Path,
    work_dir: Path,
    env: ProcessingEnv,
    runner: CommandRunner,
    dry_run: bool,
) -> tuple[Path, Callable[[], None]]:
  if dry_run:
    return work_dir, lambda: None

  # Extract hostname from the archive
  hostname = _sanitize_identifier(_extract_hostname_from_ize(ize_path, env, runner))
  short_path = SHORT_SYMLINK_ROOT / hostname

  short_path.parent.mkdir(parents=True, exist_ok=True)
  _reset_path(short_path)

  # Use staging directory for extraction
  staging_dir = SHORT_SYMLINK_ROOT / "_"
  staging_dir.mkdir(parents=True, exist_ok=True)
  
  # Clean up any existing content in staging directory
  try:
    for item in staging_dir.iterdir():
      if item.is_file():
        item.unlink()
      elif item.is_dir():
        shutil.rmtree(item, ignore_errors=True)
  except OSError:
    pass

  password_file = getattr(env, "zip_password_file", None)

  LOGGER.info("Extracting %s to staging directory %s", ize_path.name, staging_dir)
  try:
    # Build 7za command to extract to staging directory
    cmd = ["7za", "x", "-y", f"-o{staging_dir}", str(ize_path)]
    if password_file and password_file.exists():
      if env.ize_password:
        cmd.extend(["-p" + env.ize_password])
    elif env.ize_password:
      cmd.extend(["-p" + env.ize_password])

    # Run extraction - allow it to fail on long paths, we'll continue with what we got
    result = runner.run(cmd, check=False, capture_output=True)
    if result.returncode != 0:
      # Log warning but continue - some files may have failed due to long paths
      combined = (result.stdout or b"") + b"\n" + (result.stderr or b"")
      text = combined.decode("utf-8", errors="ignore")
      # 7za returns exit code 2 for errors, but "File name too long" (errno=36) is acceptable
      if "File name too long" in text or "errno=36" in text or "Sub items Errors" in text:
        LOGGER.warning(
            "7za extraction encountered long path errors (some files may be skipped), continuing with extracted files"
        )
      else:
        # Real error, raise it
        raise CommandError(
            f"7za extraction failed ({result.returncode}): {' '.join(cmd)}\nstdout: {result.stdout}\nstderr: {result.stderr}"
        )

    # Rehydrate directory structure: convert backslashes to forward slashes
    LOGGER.info("Rehydrating directory structure for %s", ize_path.name)
    _rehydrate_backslash_tree(staging_dir)

    # Move all contents from staging directory to final location
    LOGGER.info("Moving contents from %s to %s", staging_dir, short_path)
    if short_path.exists():
      _reset_path(short_path)
    
    try:
      # Get all items in staging directory
      staging_items = list(staging_dir.iterdir())
      if not staging_items:
        raise CommandError(f"Staging directory {staging_dir} is empty after extraction")
      
      # If there's a single directory, move it directly to the final location
      # Otherwise, move all contents into the final location
      if len(staging_items) == 1 and staging_items[0].is_dir():
        # Single directory - move it to final location
        shutil.move(str(staging_items[0]), str(short_path))
        LOGGER.info("Moved single directory %s to %s", staging_items[0].name, short_path)
      else:
        # Multiple items - create target directory and move all items into it
        short_path.mkdir(parents=True, exist_ok=True)
        for item in staging_items:
          dest_item = short_path / item.name
          if dest_item.exists():
            if dest_item.is_dir():
              shutil.rmtree(dest_item, ignore_errors=True)
            else:
              dest_item.unlink()
          shutil.move(str(item), str(dest_item))
          LOGGER.debug("Moved %s to %s", item.name, dest_item)
        LOGGER.info("Moved %d item(s) into %s", len(staging_items), short_path)
    except (OSError, shutil.Error) as e:
      LOGGER.error("Failed to move contents from %s to %s: %s", staging_dir, short_path, e)
      raise CommandError(f"Failed to move extracted contents to final location: {e}")

    # Clean up staging directory
    try:
      staging_dir.rmdir()
    except OSError:
      # Staging directory may not be empty, that's okay
      pass

    # Verify the final directory exists and has content
    if not short_path.exists() or not short_path.is_dir():
      raise CommandError(f"Expected extracted root {short_path} does not exist or is not a directory")
    
    try:
      contents = list(short_path.iterdir())
      LOGGER.info("Verified extracted root directory exists: %s (contains %d items)", short_path, len(contents))
      if len(contents) == 0:
        LOGGER.warning("Extracted directory %s is empty - extraction may have failed", short_path)
    except OSError as e:
      LOGGER.warning("Could not list contents of %s: %s", short_path, e)

    def cleanup_extract() -> None:
      # Only clean up the extracted source directory, not the temp plaso directory
      # The temp plaso directory cleanup happens at the start of processing,
      # and we need to keep .plaso storage files until after backup_plaso completes
      _reset_path(short_path)

    LOGGER.info("Successfully extracted %s, accessible via %s", ize_path.name, short_path)
    return short_path, cleanup_extract

  except CommandError as exc:
    # Cleanup failed extraction
    _reset_path(short_path)
    try:
      # Clean up staging directory
      if staging_dir.exists():
        for item in staging_dir.iterdir():
          if item.is_file():
            item.unlink()
          elif item.is_dir():
            shutil.rmtree(item, ignore_errors=True)
        staging_dir.rmdir()
    except OSError:
      pass
    LOGGER.error("7za extraction failed for %s: %s", ize_path.name, exc)
    raise


def _extract_hostname_from_ize(ize_path: Path, env: ProcessingEnv, runner: CommandRunner) -> str:
  """Extract hostname from IZE archive by examining its contents.

  Tries to find the root directory name inside the archive, which should be the hostname.
  Falls back to extracting from filename if archive inspection fails.
  """
  try:
    # Try to list archive contents to find hostname
    password_file = getattr(env, "zip_password_file", None)

    # Use 7za structured listing for reliable parsing.
    cmd = ["7za", "l", "-slt", str(ize_path)]
    if password_file and password_file.exists():
      # For password-protected archives, we need the password
      if env.ize_password:
        cmd.extend(["-p" + env.ize_password])
    elif env.ize_password:
      cmd.extend(["-p" + env.ize_password])

    result = runner.run(cmd, check=True, capture_output=True)
    stdout_text = (result.stdout or b"").decode("utf-8", errors="ignore")

    roots: list[str] = []
    for line in stdout_text.splitlines():
      line = line.strip()
      if not line.startswith("Path = "):
        continue
      path = line.split("=", 1)[-1].strip()
      if not path:
        continue
      path = path.lstrip("/\\")
      first = re.split(r"[\\/]", path, maxsplit=1)[0]
      if first and first not in (".", ".."):
        roots.append(first)

    if roots:
      # Return the most common root directory (should be the hostname).
      return max(set(roots), key=roots.count)

  except Exception as e:
    LOGGER.warning("Failed to extract hostname from archive contents: %s", e)

  # Fallback: try to extract from filename
  # Example: VSAQA-SINGLE.DEV.KASEYA.NET_20251120191641-90b40bc8.ize
  # We want to extract something like WIN-T61GM7L02A6, but since we don't have
  # a clear pattern, we'll use a sanitized version of the stem
  stem = ize_path.stem
  # Remove timestamp/hash suffix if present
  stem = stem.split('_')[0] if '_' in stem else stem
  return _sanitize_identifier(stem)


def _cleanup_temp_plaso_directory(env: ProcessingEnv) -> None:
  """Clean up the /tmp/plaso directory between processing runs.
  
  Excludes .plaso storage files to prevent premature deletion before backup.
  """
  plaso_temp_dir = env.temp_root
  if plaso_temp_dir.exists() and plaso_temp_dir.is_dir():
    LOGGER.info("Cleaning up temporary plaso directory: %s", plaso_temp_dir)
    try:
      # Remove all contents but keep the directory itself
      # Exclude .plaso files to prevent deleting storage files before backup
      for item in plaso_temp_dir.iterdir():
        if item.is_file():
          # Skip .plaso storage files - they need to remain until after backup
          if item.suffix == ".plaso":
            LOGGER.debug("Skipping .plaso storage file during cleanup: %s", item)
            continue
          item.unlink()
        elif item.is_dir():
          shutil.rmtree(item, ignore_errors=True)
      LOGGER.info("Successfully cleaned up %s", plaso_temp_dir)
    except Exception as e:
      LOGGER.warning("Failed to clean up %s: %s", plaso_temp_dir, e)

  # Remove SQLite WAL/SHM files that remain under /tmp
  temp_root = Path("/tmp")
  for suffix in ("-shm", "-wal"):
    pattern = f"tmp*{suffix}"
    for leftover in temp_root.glob(pattern):
      try:
        leftover.unlink()
      except OSError:
        pass


