from __future__ import annotations

import argparse
import gzip
import os
import re
import shlex
import shutil
import tarfile
import zipfile
import logging
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path
from itertools import count
from typing import List, Optional

from .lib import CommandRunner, S3Watcher, TimesketchApiHelper, load_env
from .lib.timesketch_uploader import TimesketchUploader
from .lib.state_tracker import StateTracker
from .lib.subprocess_utils import ensure_exists
from .lib.subprocess_utils import CommandError
from .windows_pipeline import (
    backup_converted_jsonl,
    backup_plaso,
    convert_jsonl,
    gzip_jsonl,
    normalize_plaso_artifact,
    run_log2timeline,
    run_psort,
    run_psort_opensearch,
    run_tagging_pass,
)
from .parsers.teamcity.model import FileContext
from .parsers.teamcity.output import write_jsonl
from .parsers.teamcity.parse import parse_line
from .parsers.teamcity.reader import LogLine

LOGGER = logging.getLogger(__name__)

CUSTOM_PARSER_PLASO = {
    "teamcity": "teamcity_serverlog",
}


@dataclass
class CustomParserResult:
  name: str
  output_path: Path
  event_count: int


@dataclass
class LinuxPaths:
  zip_dir: Path
  plaso_dir: Path
  json_dir: Path
  state_dir: Path
  output_dir: Path


def build_paths(env, *, state_dir: Optional[Path] = None) -> LinuxPaths:
  return LinuxPaths(
      zip_dir=env.linux_watch_dir,
      plaso_dir=env.data_root / "linux_4_plaso",
      json_dir=env.data_root / "linux_5_iso_jsonl",
      state_dir=state_dir or env.state_dir,
      output_dir=env.data_root / "linux_6_output",
  )


def ensure_dirs(paths: LinuxPaths) -> None:
  for path in (
      paths.zip_dir,
      paths.plaso_dir,
      paths.json_dir,
      paths.state_dir,
      paths.output_dir,
  ):
    path.mkdir(parents=True, exist_ok=True)


def stage_from_s3(env, paths: LinuxPaths, dry_run: bool) -> List[Path]:
  if env.s3_sync_destination:
    LOGGER.info(
        "TS_S3_SYNC_DEST=%s configured; assuming external sync. Skipping Linux S3 download stage.",
        env.s3_sync_destination,
    )
    return []
  if not env.linux_bucket or not env.linux_prefix:
    return []
  watcher = S3Watcher(
      bucket=env.linux_bucket,
      prefix=env.linux_prefix,
      state_file=paths.state_dir / "linux_s3.json",
  )
  if dry_run:
    new_objs = watcher.list_new_objects()
    print(f"[dry-run] Would download {len(new_objs)} Linux objects")
    return []
  return watcher.download_new_objects(paths.zip_dir)


def list_local_archives(paths: LinuxPaths) -> List[Path]:
  candidates: List[Path] = []
  for pattern in ("*.zip", "*.tar.gz", "*.tgz"):
    candidates.extend(paths.zip_dir.rglob(pattern))
  archives = sorted({path.resolve() for path in candidates if path.is_file()})
  LOGGER.info("Found %d archive(s) under %s", len(archives), paths.zip_dir)
  return archives


def _allocate_work_dir(temp_root: Path) -> Path:
  work_root = temp_root / "work"
  work_root.mkdir(parents=True, exist_ok=True)
  for idx in count():
    candidate = work_root / str(idx)
    if not candidate.exists():
      candidate.mkdir()
      return candidate
  raise RuntimeError(f"Unable to allocate work directory under {work_root}")


def prepare_tar_inputs(archive_path: Path, work_root: Path, env, dry_run: bool) -> List[Path]:
  suffix = archive_path.suffix.lower()
  targets: List[Path] = []
  if archive_path.name.endswith((".tar.gz", ".tgz")):
    if dry_run:
      return [archive_path]
    target = env.temp_root / archive_path.name
    shutil.copy2(archive_path, target)
    # Copy a backup to linux_2_uac if not already present
    dest_dir = env.data_root / "linux_2_uac"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_backup = dest_dir / archive_path.name
    if not dest_backup.exists():
      shutil.copy2(archive_path, dest_backup)
    targets.append(target)
    return targets

  if suffix != ".zip":
    return []

  with zipfile.ZipFile(archive_path) as zf:
    # Recursively look for the first tarball; prefer entries under uploads/ if skip_velociraptor is False.
    tar_infos = []
    for info in zf.infolist():
      if info.is_dir():
        continue
      if not info.filename.lower().endswith((".tar.gz", ".tgz")):
        continue
      if not env.skip_velociraptor and "uploads/" not in info.filename.lower():
        continue
      tar_infos.append(info)
    if not tar_infos and not env.skip_velociraptor:
      # If none under uploads/, allow any tarball
      tar_infos = [info for info in zf.infolist() if info.filename.lower().endswith((".tar.gz", ".tgz"))]

    if not tar_infos:
      return []

    # Choose the first tarball (assumed single) and extract it.
    info = tar_infos[0]
    if dry_run:
      targets.append(Path(info.filename))
      return targets
    target = env.temp_root / Path(info.filename).name
    with zf.open(info) as source, target.open("wb") as dest:
      shutil.copyfileobj(source, dest)
    # Backup the extracted tarball to linux_2_uac if not already present
    dest_dir = env.data_root / "linux_2_uac"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_backup = dest_dir / Path(info.filename).name
    if not dest_backup.exists():
      shutil.copy2(target, dest_backup)
    targets.append(target)
  return targets


def extract_tarball(tarball: Path, dest_dir: Path, *, strip_top_level: bool = True) -> Path:
  """Extract tarball into dest_dir, optionally stripping the top-level component."""
  mode = "stripping top-level component" if strip_top_level else "preserving top-level component"
  LOGGER.info("Extracting %s -> %s (%s)", tarball, dest_dir, mode)
  dest_dir.mkdir(parents=True, exist_ok=True)

  def _strip_path(p: str) -> str:
    if not strip_top_level:
      return p
    parts = Path(p).parts
    return str(Path(*parts[1:])) if len(parts) > 1 else Path(p).name

  try:
    with tarfile.open(tarball) as tf:
      members = []
      for m in tf.getmembers():
        m.name = _strip_path(m.name)
        if m.linkname:
          m.linkname = _strip_path(m.linkname)
        members.append(m)
      tf.extractall(dest_dir, members=members)
  except Exception as exc:
    LOGGER.warning("tarfile extract failed (%s), falling back to tar --strip-components=1", exc)
    subprocess.run(
        ["tar", "--strip-components=1", "-xf", str(tarball), "-C", str(dest_dir)],
        check=True,
    )
  return dest_dir


def _safe_rmtree(path: Path) -> None:
  """Attempt to remove a directory tree, relaxing perms on stubborn entries."""
  if not path.exists():
    return

  def _onerror(func, p, exc_info):
    try:
      Path(p).chmod(stat.S_IWUSR | stat.S_IRUSR | stat.S_IXUSR)
      func(p)
    except Exception:
      LOGGER.warning("Failed to remove %s during cleanup", p)

  shutil.rmtree(path, ignore_errors=False, onerror=_onerror)


def _strip_archive_suffix(name: str) -> str:
  for suffix in (".tar.gz", ".tgz", ".tar"):
    if name.endswith(suffix):
      return name[: -len(suffix)]
  return name


def _uac_base_name(tarball_name: str) -> str:
  base = _strip_archive_suffix(tarball_name)
  if base.startswith("uac-"):
    base = base[len("uac-") :]
  match = re.match(r"(.+)-linux-(\d{14})$", base)
  if match:
    return f"{match.group(1)}-{match.group(2)}"
  return base


def _prepare_uac_workspace(extracted_dir: Path) -> Path:
  uac_root = extracted_dir
  bracket_root = uac_root / "[root]"
  renamed_root = uac_root / "root"
  if bracket_root.exists() and not renamed_root.exists():
    bracket_root.rename(renamed_root)
  _materialize_uac_oldlogs(renamed_root)
  return uac_root


def _materialize_uac_oldlogs(root_dir: Path) -> None:
  oldlogs_dir = root_dir / "srv" / "data" / "oldlogs"
  if not oldlogs_dir.exists():
    return
  for gzip_path in oldlogs_dir.glob("*.gz"):
    dest_path = gzip_path.with_suffix("")
    if dest_path.exists():
      continue
    try:
      with gzip.open(gzip_path, "rb") as src, dest_path.open("wb") as dst:
        shutil.copyfileobj(src, dst)
      gzip_path.unlink()
    except Exception as exc:
      LOGGER.warning("Failed to expand %s: %s", gzip_path, exc)


def _resolve_custom_parsers(env, custom_parsers: Optional[List[str]]) -> List[str]:
  parsers = custom_parsers if custom_parsers is not None else env.linux_custom_parsers
  return [p.strip().lower() for p in parsers if p.strip()]


def _find_teamcity_logs(root: Path, glob_pattern: str) -> List[Path]:
  return sorted(p for p in root.rglob(glob_pattern) if p.is_file())


def _iter_teamcity_lines(path: Path) -> List[LogLine]:
  lines: List[LogLine] = []
  with path.open("rb") as handle:
    offset = 0
    for raw in handle:
      try:
        line = raw.decode("utf-8", errors="replace").rstrip("\n")
      except Exception:
        line = str(raw)
      lines.append(LogLine(path=path, offset=offset, text=line))
      offset += len(raw)
  return lines


def run_custom_parsers(
    root_dir: Path,
    artifact_label: str,
    env,
    paths: LinuxPaths,
    *,
    custom_parsers: Optional[List[str]] = None,
) -> List[CustomParserResult]:
  results: List[CustomParserResult] = []
  selected = _resolve_custom_parsers(env, custom_parsers)
  if not selected:
    return results

  output_root = paths.output_dir / artifact_label / "custom"
  output_root.mkdir(parents=True, exist_ok=True)

  for parser_name in selected:
    if parser_name == "teamcity":
      matches = _find_teamcity_logs(root_dir, env.teamcity_glob)
      if not matches:
        LOGGER.info("TeamCity parser found no logs under %s (glob=%s)", root_dir, env.teamcity_glob)
        continue
      output_path = output_root / "teamcity.jsonl"
      count = 0
      with output_path.open("w", encoding="utf-8") as fp:
        for path in matches:
          for line in _iter_teamcity_lines(path):
            filectx = FileContext(
                log_source=env.teamcity_log_source,
                log_file=line.path.name,
                log_offset=line.offset,
            )
            event = parse_line(line.text, filectx, assume_local_tz=env.teamcity_assume_local_tz)
            write_jsonl([event], fp)
            count += 1
      LOGGER.info("TeamCity parser wrote %d events to %s", count, output_path)
      results.append(CustomParserResult(name="teamcity", output_path=output_path, event_count=count))
    else:
      LOGGER.warning("Unknown custom parser '%s' requested; skipping.", parser_name)

  return results


def _upload_custom_results(
    results: List[CustomParserResult],
    *,
    env,
    sketch_id: Optional[int],
    dry_run: bool,
) -> None:
  if not results:
    return
  target_sketch_id = sketch_id or env.linux_sketch_id or env.other_sketch_id
  if target_sketch_id is None:
    raise ValueError("Set TS_LINUX_SKETCH_ID (or TS_OTHER_SKETCH_ID) to upload custom parser outputs.")
  uploader = TimesketchUploader(env)
  for result in results:
    timeline_name = f"{result.name}-{result.output_path.parent.parent.name}"
    if dry_run:
      print(f"[dry-run] Would upload {result.output_path} to sketch {target_sketch_id} ({timeline_name})")
      continue
    uploader.upload_file(
        file_path=result.output_path,
        data_type="jsonl",
        sketch_id=target_sketch_id,
        timeline_name=timeline_name,
        force=False,
    )


def _custom_plaso_filter(env, custom_parsers: Optional[List[str]]) -> Optional[str]:
  if env.linux_custom_parser_filter:
    return env.linux_custom_parser_filter
  selected = _resolve_custom_parsers(env, custom_parsers)
  parser_names = [CUSTOM_PARSER_PLASO[p] for p in selected if p in CUSTOM_PARSER_PLASO]
  if not parser_names:
    return None
  return ",".join(parser_names)


def _cleanup_temp_plaso(temp_root: Path, base_name: str) -> None:
  plaso_dir = temp_root / f"{base_name}.plaso"
  if plaso_dir.exists():
    _safe_rmtree(plaso_dir)
  log_path = temp_root / f"{base_name}.log"
  if log_path.exists():
    log_path.unlink()
  for worker_log in temp_root.glob(f"Worker_*_{base_name}.log"):
    worker_log.unlink()


def _merge_ptt_flags(existing: str, logfile_path: Optional[Path]) -> str:
  tokens = shlex.split(existing) if existing else []
  # Drop unsupported flags for this Plaso build.
  filtered: list[str] = []
  skip_next = False
  for token in tokens:
    if skip_next:
      skip_next = False
      continue
    if token == "--logfile_size_limit":
      skip_next = True
      continue
    if token.startswith("--logfile_size_limit="):
      continue
    filtered.append(token)
  tokens = filtered
  has_logfile = any(
      token == "--logfile" or token.startswith("--logfile=") for token in tokens
  )
  if logfile_path and not has_logfile:
    tokens.extend(["--logfile", str(logfile_path)])
  return shlex.join(tokens)


def _is_uac_tarball(tarball: Path) -> bool:
  if tarball.name.startswith("uac-"):
    return True
  try:
    with tarfile.open(tarball) as tf:
      for member in tf.getmembers():
        if Path(member.name).name == "uac.log":
          return True
  except Exception:
    return False
  return False


def run_ptt(
    extracted_dir: Path,
    artifact: str,
    env,
    runner: CommandRunner,
    *,
    output_dir: Optional[Path] = None,
    ptt_flags: Optional[str] = None,
) -> Optional[Path]:
  ptt_root = ensure_exists(env.ptt_root, "ptt repository")
  script_path = ensure_exists(ptt_root / "ptt.sh", "ptt.sh")
  mountpoint = extracted_dir
  plaso_output = output_dir or (env.temp_root / f"{artifact}_ptt.plaso")
  plaso_output.parent.mkdir(parents=True, exist_ok=True)
  if plaso_output.exists():
    if plaso_output.is_dir():
      _safe_rmtree(plaso_output)
    else:
      plaso_output.unlink()
  custom_flags = ptt_flags if ptt_flags is not None else os.environ.get("TS_PTT_FLAGS", "")
  cmd = ["bash", str(script_path)]

  # Add IOC file if configured
  if env.ptt_ioc_file and env.ptt_ioc_file.exists():
    cmd.extend(["-i", str(env.ptt_ioc_file)])

  cmd.extend([str(mountpoint), str(plaso_output)])
  
  # Pass TS_LINUX_L2T_WORKERS to ptt.sh so it can use the configured worker count
  # ptt.sh will read this from the environment instead of hardcoding 34 workers
  proc_env = {}
  if env.linux_l2t_workers:
    proc_env["TS_LINUX_L2T_WORKERS"] = str(env.linux_l2t_workers)
    LOGGER.info("Running ptt.sh for %s (flags: %s, workers: %d)", 
                artifact, custom_flags or "none", env.linux_l2t_workers)
  elif "TS_LINUX_L2T_WORKERS" in os.environ:
    # Fallback: use environment variable if not in ProcessingEnv (for backwards compatibility)
    proc_env["TS_LINUX_L2T_WORKERS"] = os.environ["TS_LINUX_L2T_WORKERS"]
    LOGGER.info("Running ptt.sh for %s (flags: %s, workers: %s from env)", 
                artifact, custom_flags or "none", proc_env["TS_LINUX_L2T_WORKERS"])
  else:
    LOGGER.info("Running ptt.sh for %s (flags: %s, workers: default)", 
                artifact, custom_flags or "none")
  
  if custom_flags:
    proc_env["TS_PTT_FLAGS"] = custom_flags

  runner.run(cmd, check=True, env=proc_env if proc_env else None)
  if plaso_output.exists():
    return plaso_output
  plaso_candidates = sorted(extracted_dir.rglob("*.plaso"), key=lambda p: p.stat().st_mtime)
  if plaso_candidates:
    return plaso_candidates[-1]
  return None


def refresh_timesketch_auth(env) -> None:
  """Refresh Timesketch auth/token if reset helper is available."""
  reset_script = Path(__file__).resolve().parent / "tools" / "reset_timesketch_auth.py"
  if not reset_script.exists():
    return
  host = env.timesketch_url
  username = env.timesketch_username or os.environ.get("TS_TIMESKETCH_USERNAME") or "timesketch"
  env_vars = {}
  password_value = env.timesketch_password or os.environ.get("TS_PASSWORD_FOR_RESET")
  if not password_value:
    LOGGER.warning("Timesketch password not set; skipping auth refresh to avoid prompt.")
    return
  cmd = [
      "python3",
      str(reset_script),
      "--host-uri",
      host,
      "--username",
      username,
  ]
  cmd.extend(["--password", password_value])
  if env.verify_ssl:
    cmd.append("--verify")
  try:
    runner = CommandRunner(dry_run=False)
    runner.run(cmd, check=True, env=env_vars)
  except CommandError as exc:
    LOGGER.warning("Timesketch auth reset helper failed: %s", exc)


def export_ptt_outputs(
    ptt_dir: Path,
    paths: LinuxPaths,
    *,
    dry_run: bool,
) -> None:
  """Copy ptt.sh outputs to the retained output folder, excluding timeline-l2t."""
  if not ptt_dir or not ptt_dir.exists():
    return
  name_no_ptt = ptt_dir.name.removesuffix("_ptt.plaso")
  name_clean = name_no_ptt.removesuffix(".tar")
  dest_dir = paths.output_dir / name_clean
  if dry_run:
    print(f"[dry-run] Would copy {ptt_dir} to {dest_dir} (excluding timeline-l2t)")
    return
  if dest_dir.exists():
    shutil.rmtree(dest_dir)
  shutil.copytree(ptt_dir, dest_dir, ignore=shutil.ignore_patterns("timeline-l2t"))
  # Remove the original to keep /tmp/plaso tidy.
  shutil.rmtree(ptt_dir, ignore_errors=True)


def process_archive(
    archive_path: Path,
    env,
    paths: LinuxPaths,
    runner: CommandRunner,
    dry_run: bool,
    *,
    api_helper: Optional[TimesketchApiHelper] = None,
    upload_enabled: bool = True,
    produce_jsonl: bool = False,
    mode: str = "ptt",
    custom_parsers: Optional[List[str]] = None,
    custom_only: bool = False,
    custom_continue: bool = False,
    custom_upload: bool = False,
    parser_filter_override: Optional[str] = None,
    tracker: Optional[StateTracker] = None,
) -> bool:
  LOGGER.info("Starting archive: %s (size=%0.2f MB)", archive_path, archive_path.stat().st_size / (1024 * 1024))
  identifier = archive_path.stem
  env.temp_root.mkdir(parents=True, exist_ok=True)

  tarballs = prepare_tar_inputs(archive_path, env.temp_root, env, dry_run)
  if tarballs:
    LOGGER.info("Prepared %d tarball(s): %s", len(tarballs), ", ".join(t.name for t in tarballs))
  if dry_run:
    print(f"[dry-run] Would process {archive_path} with {len(tarballs)} tarball(s)")
    return True

  if not tarballs:
    print(f"[!] No tarballs found in {archive_path}")
    if tracker and not dry_run:
      tracker.mark_failed(archive_path.name, "no tarballs found")
    return False

  success = True

  for tarball in tarballs:
    extract_dir: Optional[Path] = None
    try:
      if _is_uac_tarball(tarball):
        extract_dir = Path("/mnt/plaso/uac")
        _safe_rmtree(extract_dir)
        extract_dir.mkdir(parents=True, exist_ok=True)
      else:
        extract_dir = _allocate_work_dir(env.temp_root)
      working_dir = extract_tarball(tarball, extract_dir, strip_top_level=False)
    except Exception as exc:
      success = False
      LOGGER.error("Extraction failed for %s: %s", tarball, exc)
      if tracker and not dry_run:
        tracker.mark_failed(f"{archive_path.name}:{tarball.name}", f"extract failed: {exc}")
      continue

    try:
      storage: Optional[Path] = None
      artifact_label = normalize_plaso_artifact(tarball.stem)
      ptt_output_dir: Optional[Path] = None
      temp_cleanup_base = None
      is_uac = (working_dir / "uac.log").exists()
      processing_root = _prepare_uac_workspace(working_dir) if is_uac else working_dir

      custom_outputs: List[CustomParserResult] = []
      if custom_parsers:
        custom_outputs = run_custom_parsers(
            root_dir=processing_root,
            artifact_label=artifact_label,
            env=env,
            paths=paths,
            custom_parsers=custom_parsers,
        )
        if custom_upload:
          _upload_custom_results(custom_outputs, env=env, sketch_id=env.linux_sketch_id, dry_run=dry_run)
        if custom_only and not custom_continue:
          continue

      if mode == "ptt":
        ptt_mount = processing_root
        ptt_output_name = tarball.stem
        output_dir = None
        ptt_flags = None
        if is_uac:
          ptt_output_name = _uac_base_name(tarball.name)
          output_dir = env.temp_root / f"{ptt_output_name}.plaso"
          logfile_path = env.temp_root / f"{ptt_output_name}.log"
          ptt_flags = _merge_ptt_flags(os.environ.get("TS_PTT_FLAGS", ""), logfile_path)
          artifact_label = normalize_plaso_artifact(ptt_output_name)
          temp_cleanup_base = ptt_output_name
        else:
          temp_cleanup_base = tarball.stem
        storage = run_ptt(
            ptt_mount,
            ptt_output_name,
            env,
            runner,
            output_dir=output_dir,
            ptt_flags=ptt_flags,
        )
        if storage and storage.is_dir():
          ptt_output_dir = storage
          candidate = storage / "timeline-l2t" / "image.plaso"
          if candidate.exists():
            storage = candidate
          else:
            LOGGER.error("PTT produced no Plaso storage file at %s", candidate)
            success = False
            if tracker and not dry_run:
              tracker.mark_failed(f"{archive_path.name}:{tarball.name}", "ptt produced no plaso storage file")
            continue
        if storage is None:
          LOGGER.error("PTT produced no Plaso output for %s; skipping.", tarball)
          success = False
          if tracker and not dry_run:
            tracker.mark_failed(f"{archive_path.name}:{tarball.name}", "ptt produced no output")
          continue
      elif mode == "log2timeline":
        storage = run_log2timeline(
            source_dir=processing_root,
            artifact=tarball.stem,
            env=env,
            runner=runner,
            parser_filter=parser_filter_override or env.linux_parser_filter,
            filter_file=env.linux_filter_file,
            # Bump Linux limits by 1GB over defaults (Process: 4->5GB, Worker: 2->3GB)
            process_memory_limit=5368709120, # 5 GiB
            worker_memory_limit=3221225472,  # 3 GiB
        )
        if storage is None:
          LOGGER.error("log2timeline failed for %s", tarball)
          success = False
          if tracker and not dry_run:
            tracker.mark_failed(f"{archive_path.name}:{tarball.name}", "log2timeline failed")
          continue
      else:
        raise ValueError(f"Unsupported processing mode '{mode}'")

      LOGGER.info("Tagging and backing up plaso for %s", tarball.stem)
      run_tagging_pass(
          storage=storage,
          env=env,
          runner=runner,
          tag_file=env.tag_file_linux,
          tagging_enabled=env.tagging_linux_enabled,
      )
      plaso_copy = backup_plaso(storage, artifact_label, paths, dry_run)

      timeline_label = artifact_label
      jsonl_path: Optional[Path] = None
      iso_gz: Optional[Path] = None
      target_sketch_id: Optional[int] = None
      json_backup: Optional[Path] = None

      if produce_jsonl:
        LOGGER.info("Running psort (json_line) for %s", tarball.stem)
        jsonl_path = run_psort(
            storage=storage,
            artifact=artifact_label,
            env=env,
            runner=runner,
            tag_file=env.tag_file_linux,
            tagging_enabled=env.tagging_linux_enabled,
            run_tagging=False,
        )
        if jsonl_path is None:
          success = False
          if tracker and not dry_run:
            tracker.mark_failed(f"{archive_path.name}:{tarball.name}", "psort json_line failed")
          continue
        LOGGER.info("Gzipping jsonl for %s", tarball.stem)
        iso_gz = gzip_jsonl(jsonl_path, dry_run)
        LOGGER.info("Backing up jsonl for %s", tarball.stem)
        json_backup = backup_converted_jsonl(jsonl_path, iso_gz, artifact_label, paths, dry_run)
        cleanup_temp(jsonl_path, None, iso_gz, dry_run)
      if upload_enabled and not dry_run:
        target_sketch_id = target_sketch_id or _require_linux_sketch_id(env)
        # Call ts_upload_plaso.py script for consistent upload handling
        _upload_via_script(storage, target_sketch_id, env, runner, dry_run)
      elif dry_run:
        print(f"[dry-run] Would upload Plaso file for {tarball.stem} using ts_upload_plaso.py")
      else:
        LOGGER.info("Skipping Timesketch upload for %s; uploads disabled.", tarball.stem)

      if ptt_output_dir:
        export_ptt_outputs(ptt_output_dir, paths, dry_run=dry_run)

      if not dry_run:
        outputs_ok = True
        if not plaso_copy or not plaso_copy.exists():
          outputs_ok = False
        if produce_jsonl and (not json_backup or not json_backup.exists()):
          outputs_ok = False
        if not outputs_ok:
          success = False
          if tracker:
            tracker.mark_failed(f"{archive_path.name}:{tarball.name}", "missing expected outputs")
        elif temp_cleanup_base:
          _cleanup_temp_plaso(env.temp_root, temp_cleanup_base)
    except Exception as exc:  # pragma: no cover - defensive
      success = False
      LOGGER.exception("Processing error for %s: %s", tarball, exc)
      if tracker and not dry_run:
        tracker.mark_failed(f"{archive_path.name}:{tarball.name}", f"processing error: {exc}")
    finally:
      if extract_dir:
        _safe_rmtree(extract_dir)
      try:
        if tarball.exists():
          tarball.unlink()
      except Exception:
        LOGGER.warning("Failed to remove tarball %s; please clean manually", tarball)

  if not success and tracker and not dry_run:
    tracker.mark_failed(archive_path.name, "one or more tarballs failed")

  return success


def cleanup_temp(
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


def _require_linux_sketch_id(env) -> int:
  sketch_id = env.linux_sketch_id or env.other_sketch_id
  if sketch_id is None:
    raise ValueError(
        "Set TS_LINUX_SKETCH_ID (or TS_OTHER_SKETCH_ID as fallback) to enable Linux uploads."
    )
  return sketch_id


def validate_linux_prereqs(
    env,
    produce_jsonl: bool,
    upload_enabled: bool,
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
        "Set TS_CONVERTER_SCRIPT (e.g., 'processing/tools/convert_plaso_timestamps.py').",
    )

  if env.tagging_linux_enabled:
    _check_path(
        env.tag_file_linux,
        "Linux tag file",
        "Set TS_LINUX_TAG_FILE to a valid tagging file.",
    )

  if upload_enabled:
    _check_path(
        env.opensearch_mappings,
        "OpenSearch mappings file",
        "Set TS_OPENSEARCH_MAPPINGS to a valid plaso.mappings file.",
    )

  if issues:
    raise FileNotFoundError("Linux pipeline preflight failed:\n- " + "\n- ".join(issues))


def run_pipeline(
    *,
    env_file: Optional[str] = None,
    sync_s3: bool = False,
    limit: Optional[int] = None,
    dry_run: bool = False,
    no_upload: bool = False,
    reset_state: bool = False,
    force_reprocess: bool = False,
    custom_parsers: Optional[List[str]] = None,
    custom_only: bool = False,
    custom_continue: bool = False,
    custom_upload: bool = False,
    use_test_state: bool = False,
) -> int:
  env = load_env(env_file)
  state_dir = env.state_dir / "test" if (use_test_state or env.use_test_state) else env.state_dir
  paths = build_paths(env, state_dir=state_dir)
  ensure_dirs(paths)
  upload_enabled = not (dry_run or no_upload)
  produce_jsonl = env.jsonl_export_only
  runner = CommandRunner(dry_run=dry_run)
  validate_linux_prereqs(env, produce_jsonl, upload_enabled)
  api_helper = None
  if upload_enabled:
    api_helper = TimesketchApiHelper(env)

  if sync_s3:
    stage_from_s3(env, paths, dry_run)

  tracker = StateTracker(paths.state_dir / "linux_pipeline.json")
  if reset_state and not dry_run:
    tracker.reset()
  archives = list_local_archives(paths)
  processed = 0
  selected_custom = _resolve_custom_parsers(env, custom_parsers)
  effective_custom_only = custom_only or env.linux_custom_only
  effective_custom_continue = custom_continue or env.linux_custom_continue
  effective_custom_upload = custom_upload or env.linux_custom_upload
  parser_filter_override = _custom_plaso_filter(env, selected_custom) if effective_custom_continue else None
  if effective_custom_continue and not parser_filter_override:
    LOGGER.warning("Custom continue requested but no parser filter resolved; defaulting to ptt.")
    effective_custom_continue = False
  effective_mode = "log2timeline" if effective_custom_continue else "ptt"
  for archive in archives:
    if limit and processed >= limit:
      break
    if not force_reprocess and tracker.is_processed(archive.name):
      continue
    if not force_reprocess and tracker.is_failed(archive.name):
      LOGGER.info("Archive %s previously failed; skipping (use --force-reprocess to retry).", archive.name)
      continue
    if force_reprocess and tracker.is_failed(archive.name) and not dry_run:
      tracker.clear_failure(archive.name)
    claimed = False
    if not dry_run:
      if not tracker.claim(archive.name):
        LOGGER.info("Archive %s already claimed by another worker; skipping for now.", archive.name)
        continue
      claimed = True
    if not dry_run:
      tracker.set_active(archive.name)
    try:
      processed_ok = process_archive(
          archive,
          env,
          paths,
          runner,
          dry_run,
          api_helper=api_helper,
          upload_enabled=upload_enabled,
          produce_jsonl=produce_jsonl,
          mode=effective_mode,
          custom_parsers=selected_custom,
          custom_only=effective_custom_only,
          custom_continue=effective_custom_continue,
          custom_upload=effective_custom_upload,
          parser_filter_override=parser_filter_override,
          tracker=None if dry_run else tracker,
      )
      if processed_ok:
        if not dry_run:
          tracker.mark_processed(archive.name)
        processed += 1
    except Exception as exc:  # pragma: no cover - defensive
      LOGGER.exception("Archive %s crashed: %s", archive, exc)
      if not dry_run:
        tracker.mark_failed(archive.name, f"unexpected error: {exc}")
    finally:
      if not dry_run:
        tracker.set_active(None)
      if claimed:
        tracker.release(archive.name)

  print(f"[*] Linux pipeline complete. Processed {processed} archive(s).")
  return processed


def main() -> None:
  if not logging.getLogger().handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
  parser = argparse.ArgumentParser(description="Process Linux UAC/UAC Velociraptor artifacts.")
  parser.add_argument("--env-file", default=None)
  parser.add_argument("--sync-s3", action="store_true")
  parser.add_argument("--limit", type=int, default=None)
  parser.add_argument("--dry-run", action="store_true")
  parser.add_argument("--no-upload", action="store_true")
  parser.add_argument("--reset-state", action="store_true", help="Clear processed/downloaded state before running.")
  parser.add_argument("--force-reprocess", action="store_true", help="Ignore processed state and reprocess all archives.")
  args = parser.parse_args()

  run_pipeline(
      env_file=args.env_file,
      sync_s3=args.sync_s3,
      limit=args.limit,
      dry_run=args.dry_run,
      no_upload=args.no_upload,
      reset_state=args.reset_state,
      force_reprocess=args.force_reprocess,
  )


def _upload_via_script(
    storage_path: Path,
    sketch_id: int,
    env,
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

  # Use Linux custom mappings if available
  if env.linux_custom_upload_map and env.linux_custom_upload_map.exists():
    cmd.append("--use-linux-mappings")

  if dry_run:
    cmd.append("--dry-run")

  try:
    runner.run(cmd, check=True)
    print(f"Successfully uploaded {storage_path} via ts_upload_plaso.py")
  except CommandError as e:
    print(f"Failed to upload {storage_path} via ts_upload_plaso.py: {e}")
    raise


if __name__ == "__main__":
  main()
