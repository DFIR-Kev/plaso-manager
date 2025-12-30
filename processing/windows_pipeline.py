from __future__ import annotations

import argparse
import gzip
import hashlib
import logging
import os
import re
import shlex
import shutil
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, IO, List, Optional, Tuple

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


def build_paths(env: ProcessingEnv) -> WindowsPaths:
  return WindowsPaths(
      zip_dir=env.windows_watch_dir,
      hayabusa_dir=env.data_root / "windows_4_hayabusa",
      plaso_dir=env.data_root / "windows_9_plaso",
      json_dir=env.data_root / "windows_10_iso_jsonl",
      state_dir=env.state_dir,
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
) -> bool:
  identifier = archive_path.stem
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
        index_name = _hayabusa_index_name_from_path(hayabusa_csv)
        _upload_timeline(
            uploader,
            hayabusa_csv,
            data_type="csv",
            timeline_name=f"{artifact_display}-hayabusa",
            description="Hayabusa detections",
            index_name=index_name,
            sketch_id=env.hayabusa_sketch_id,
        )

    if env.windows_skip_mftecmd:
      LOGGER.info("Skipping MFTECmd for %s per TS_WINDOWS_SKIP_MFTECMD.", artifact_display)
      bodyfile = None
    else:
      bodyfile = run_mftecmd(source_dir, work_dir, safe_artifact, env, runner)

    target_sketch_id: Optional[int] = None

    if env.windows_skip_plaso:
      LOGGER.info("Skipping log2timeline/psort for %s per TS_WINDOWS_SKIP_PLASO.", artifact_display)
      if not dry_run and ize_path.parent == env.temp_root and ize_path.exists():
        ize_path.unlink()
      return True

    timeline_label = f"{normalize_plaso_artifact(artifact_display)}-plaso"
    storage_path = env.temp_root / safe_artifact / f"{safe_artifact}.plaso"
    ingest_bodyfile(storage_path, bodyfile, env, runner)
    storage = run_log2timeline(
        source_dir=source_dir,
        artifact=safe_artifact,
        env=env,
        runner=runner,
        parser_filter=env.windows_parser_filter,
        filter_file=env.windows_filter_file,
        storage_path=storage_path,
    )
    if storage is None:
      return False

    run_tagging_pass(
        storage=storage,
        env=env,
        runner=runner,
        tag_file=env.tag_file_windows,
        tagging_enabled=env.tagging_windows_enabled,
    )
    backup_plaso(storage, safe_artifact, paths, dry_run)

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
        LOGGER.info("[dry-run] Would register OpenSearch timeline for %s", artifact_display)
      else:
        if api_helper is None:
          raise ValueError("TimesketchApiHelper is required for OpenSearch uploads.")
        target_sketch_id = target_sketch_id or _require_windows_sketch_id(env)
        registration = api_helper.register_opensearch_timeline(
            sketch_id=target_sketch_id,
            timeline_name=timeline_label,
        )
        run_psort_opensearch(
            storage=storage,
            env=env,
            runner=runner,
            registration=registration,
            tag_file=env.tag_file_windows,
            tagging_enabled=env.tagging_windows_enabled,
            run_tagging=False,
        )
        api_helper.mark_index_ready(registration.searchindex_id)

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
  match = re.search(r"\\([A-Za-z])\\\$MFT", str(target_mft))
  if match:
    drive_letter = match.group(1).upper()
  host_match = re.search(r"([A-Za-z0-9._-]+)\\[A-Za-z]\\\$MFT", str(target_mft))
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
  if env.l2t_logfile:
    args.extend(["--logfile", str(env.l2t_logfile)])
  if parser_filter:
    args.extend(["--parsers", parser_filter])
  if filter_file:
    args.extend(["-f", str(filter_file)])
  if env.l2t_filter_file and not filter_file:
    args.extend(["-f", str(env.l2t_filter_file)])
  args.append(str(source_dir))
  runner.run_plaso("log2timeline.py", args, proc_env=env, cwd=source_dir)
  return storage


def ingest_bodyfile(
    storage: Path,
    bodyfile: Optional[Path],
    env: ProcessingEnv,
    runner: CommandRunner,
) -> None:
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
  if env.opensearch_mappings:
    args.extend(["--opensearch-mappings", str(env.opensearch_mappings)])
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
  paths.plaso_dir.mkdir(parents=True, exist_ok=True)
  shutil.copy2(storage, final_plaso)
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
  shutil.copy2(converted_iso, final_iso)
  if iso_gz and iso_gz.exists():
    shutil.copy2(iso_gz, final_iso_gz)
  else:
    with open(final_iso, "rb") as src, gzip.open(final_iso_gz, "wb") as dst:
      shutil.copyfileobj(src, dst)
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


def _upload_timeline(
    uploader: Optional[TimesketchUploader],
    file_path: Optional[Path],
    *,
    data_type: str,
    timeline_name: str,
    description: str,
    index_name: Optional[str] = None,
    sketch_id: Optional[int] = None,
) -> None:
  if not uploader or not file_path:
    return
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

  if issues:
    raise FileNotFoundError("Windows pipeline preflight failed:\n- " + "\n- ".join(issues))


def _stage_ize_file(source: Path, env: ProcessingEnv) -> Path:
  base = _sanitize_identifier(source.stem) or "artifact"
  env.temp_root.mkdir(parents=True, exist_ok=True)
  hint = str(source.resolve())
  stage_name = _make_stage_name(base, hint)
  candidate = env.temp_root / f"{stage_name}.ize"
  if candidate.exists():
    candidate.unlink()
  shutil.copy2(source, candidate)
  return candidate


def _stage_zip_member(zf: zipfile.ZipFile, info: zipfile.ZipInfo, env: ProcessingEnv) -> Path:
  base_name = Path(info.filename).name
  base = _sanitize_identifier(Path(base_name).stem) or "artifact"
  env.temp_root.mkdir(parents=True, exist_ok=True)
  stage_name = _make_stage_name(base, info.filename)
  candidate = env.temp_root / f"{stage_name}.ize"
  if candidate.exists():
    candidate.unlink()
  with zf.open(info) as source, candidate.open("wb") as target:
    shutil.copyfileobj(source, target)
  return candidate


def _sanitize_identifier(value: str) -> str:
  safe = re.sub(r"[^A-Za-z0-9._-]", "-", value)
  return safe or "case"


def normalize_plaso_artifact(name: str) -> str:
  """Normalize artifact names for Plaso outputs."""
  cleaned = name
  if cleaned.lower().startswith("uac-"):
    cleaned = cleaned[4:]
  if cleaned.endswith(".tar"):
    cleaned = cleaned[:-4]
  cleaned = cleaned.strip("-_")
  return cleaned or name


def _make_stage_name(base: str, hint: str) -> str:
  digest = hashlib.sha1(hint.encode("utf-8")).hexdigest()[:8]
  return f"{base}-{digest}" if digest else base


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
) -> int:
  env = load_env(env_file)
  paths = build_paths(env)
  ensure_dirs(paths)
  runner = CommandRunner(dry_run=dry_run)
  upload_mode = (env.upload_mode or "opensearch_ts").lower()
  use_jsonl_upload = no_upload or dry_run or upload_mode != "opensearch_ts"
  produce_jsonl = use_jsonl_upload or env.jsonl_export_only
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
    if not tracker.claim(archive.name):
      LOGGER.info("Archive %s already claimed by another worker; skipping for now.", archive.name)
      continue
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
          produce_jsonl=produce_jsonl,
      ):
        tracker.mark_processed(archive.name)
        processed += 1
    finally:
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


def _ensure_bind_helpers() -> None:
  for helper in (FUSE_BIND_HELPER, FUSE_UNBIND_HELPER):
    if not helper.exists():
      raise FileNotFoundError(
          f"{helper} not found. Copy processing/tools/fuse_bind.sh and fuse_unbind.sh "
          "to /usr/local/bin (named fuse-bind/fuse-unbind) and configure sudo access."
      )


def prepare_ize_source(
    ize_path: Path,
    work_dir: Path,
    env: ProcessingEnv,
    runner: CommandRunner,
    dry_run: bool,
) -> tuple[Path, Callable[[], None]]:
  if dry_run:
    return work_dir, lambda: None

  password_file = getattr(env, "zip_password_file", None)
  mount_zip = shutil.which("mount-zip")
  password_available = (
      password_file and password_file.exists()
  ) or bool(env.ize_password)
  if mount_zip and password_available:
    mount_dir = Path(tempfile.mkdtemp(prefix=f"{work_dir.name}-mnt-", dir=str(env.temp_root)))
    bind_dir = work_dir / "bind"
    fusermount_cmd = shutil.which("fusermount3") or shutil.which("fusermount") or shutil.which("umount")
    try:
      def _invoke_mount(
          stdin_obj: Optional[IO[bytes]] = None, input_bytes: Optional[bytes] = None
      ) -> None:
        runner.run(
            [mount_zip, "-o", "allow_other", str(ize_path), str(mount_dir)],
            check=True,
            stdin=stdin_obj,
            input_data=input_bytes,
        )
      if password_file and password_file.exists():
        with password_file.open("rb") as cred:
          _invoke_mount(stdin_obj=cred)
      elif env.ize_password:
        _invoke_mount(input_bytes=f"{env.ize_password}\n".encode("utf-8"))

      _ensure_bind_helpers()
      bind_dir.mkdir(parents=True, exist_ok=True)
      try:
        runner.run(["sudo", str(FUSE_BIND_HELPER), str(mount_dir), str(bind_dir)], check=True)
      except CommandError:
        shutil.rmtree(bind_dir, ignore_errors=True)
        raise

      def cleanup_mount() -> None:
        try:
          try:
            runner.run(["sudo", str(FUSE_UNBIND_HELPER), str(bind_dir)], check=False)
          except CommandError:
            LOGGER.warning("Failed to unbind %s; continuing cleanup.", bind_dir)
          if fusermount_cmd:
            cmd = [fusermount_cmd]
            if Path(fusermount_cmd).name.startswith("fusermount"):
              cmd.append("-u")
            cmd.append(str(mount_dir))
            runner.run(cmd, check=False)
          shutil.rmtree(bind_dir, ignore_errors=True)
        finally:
          shutil.rmtree(mount_dir, ignore_errors=True)

      return bind_dir, cleanup_mount
    except CommandError as exc:
      shutil.rmtree(mount_dir, ignore_errors=True)
      shutil.rmtree(bind_dir, ignore_errors=True)
      LOGGER.error("mount-zip failed for %s: %s", ize_path.name, exc)
      raise
  elif mount_zip and password_file and not password_file.exists():
    LOGGER.warning("Password file %s not found; skipping mount-zip.", password_file)

  raise CommandError(
      "mount-zip is required to handle IZE archives; aborting.",
      ["mount-zip", str(ize_path)],
      None,
      None,
  )

