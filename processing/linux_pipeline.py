from __future__ import annotations

import argparse
import gzip
import os
import shutil
import tarfile
import zipfile
import logging
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

from .lib import CommandRunner, S3Watcher, TimesketchApiHelper, TimesketchUploader, load_env
from .lib.state_tracker import StateTracker
from .lib.subprocess_utils import ensure_exists
from .lib.subprocess_utils import CommandError
from .windows_pipeline import (
    backup_converted_jsonl,
    backup_plaso,
    convert_jsonl,
    gzip_jsonl,
    run_log2timeline,
    run_psort,
    run_psort_opensearch,
    run_tagging_pass,
)

LOGGER = logging.getLogger(__name__)


@dataclass
class LinuxPaths:
  zip_dir: Path
  plaso_dir: Path
  json_dir: Path
  state_dir: Path
  output_dir: Path


def build_paths(env) -> LinuxPaths:
  return LinuxPaths(
      zip_dir=env.linux_watch_dir,
      plaso_dir=env.data_root / "linux_4_plaso",
      json_dir=env.data_root / "linux_5_iso_jsonl",
      state_dir=env.data_root / "state",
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


def extract_tarball(tarball: Path, dest_dir: Path) -> Path:
  """Extract tarball into dest_dir, stripping the top-level component safely."""
  LOGGER.info("Extracting %s -> %s (stripping top-level component)", tarball, dest_dir)
  dest_dir.mkdir(parents=True, exist_ok=True)

  def _strip_path(p: str) -> str:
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


def mount_tarball(tarball: Path, env) -> Path:
  """Mount tarball read-only using archivemount; returns mountpoint."""
  mountpoint = env.temp_root / f"{tarball.stem}_mnt"
  mountpoint.mkdir(parents=True, exist_ok=True)
  LOGGER.info("Mounting %s at %s", tarball, mountpoint)
  subprocess.run(
      ["archivemount", str(tarball), str(mountpoint)],
      check=True,
  )
  return mountpoint


def umount_dir(mountpoint: Path) -> None:
  """Unmount a FUSE mountpoint."""
  if not mountpoint.exists():
    return
  for cmd in (["fusermount", "-u", str(mountpoint)], ["umount", str(mountpoint)]):
    try:
      subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
      if not any(mountpoint.iterdir()):
        break
    except Exception:
      continue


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


def run_ptt(extracted_dir: Path, artifact: str, env, runner: CommandRunner) -> Optional[Path]:
  ptt_root = ensure_exists(env.ptt_root, "ptt repository")
  script_path = ensure_exists(ptt_root / "ptt.sh", "ptt.sh")
  mountpoint = extracted_dir
  plaso_output = env.temp_root / f"{artifact}_ptt.plaso"
  plaso_output.parent.mkdir(parents=True, exist_ok=True)
  custom_flags = os.environ.get("TS_PTT_FLAGS", "")
  cmd = ["bash", str(script_path), str(mountpoint), str(plaso_output)]
  if custom_flags:
    cmd.extend(custom_flags.split())
  LOGGER.info("Running ptt.sh for %s (flags: %s)", artifact, custom_flags or "none")
  runner.run(cmd, check=True)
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
    uploader: Optional[TimesketchUploader],
    dry_run: bool,
    *,
    api_helper: Optional[TimesketchApiHelper] = None,
    use_jsonl_upload: bool = True,
    produce_jsonl: bool = True,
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
    return False

  success = True

  try:
    for tarball in tarballs:
      mount_dir: Optional[Path] = None
      extract_dir: Optional[Path] = None
      try:
        try:
          mount_dir = mount_tarball(tarball, env)
          working_dir = mount_dir
        except Exception as exc:
          LOGGER.warning("Mount failed for %s (%s); falling back to extract.", tarball, exc)
          extract_dir = env.temp_root / tarball.stem
          working_dir = extract_tarball(tarball, extract_dir)
        if tracker:
          tracker.mark_step(archive_path.name, "extracted")
        storage = run_ptt(working_dir, tarball.stem, env, runner)
        ptt_output_dir: Optional[Path] = None
        # ptt.sh writes to a directory named <artifact>_ptt.plaso with timeline-l2t/image.plaso inside.
        if storage and storage.is_dir():
          ptt_output_dir = storage
          candidate = storage / "timeline-l2t" / "image.plaso"
          if candidate.exists():
            storage = candidate
        if storage is None:
          storage = run_log2timeline(
              source_dir=working_dir,
              bodyfile=None,
              artifact=tarball.stem,
              env=env,
              runner=runner,
              parser_filter=env.linux_parser_filter,
              filter_file=env.linux_filter_file,
          )
        if storage is None:
          success = False
          continue

        if tracker:
          tracker.mark_step(archive_path.name, "plaso_built")
        LOGGER.info("Tagging and backing up plaso for %s", tarball.stem)
        run_tagging_pass(
            storage=storage,
            env=env,
            runner=runner,
            tag_file=env.tag_file_linux,
            tagging_enabled=env.tagging_linux_enabled,
        )
        plaso_copy = backup_plaso(storage, tarball.stem, paths, dry_run)
        if tracker and plaso_copy and plaso_copy.exists():
          tracker.mark_step(archive_path.name, "plaso_saved")

        timeline_label = f"{tarball.stem}-linux"
        converted_iso: Optional[Path] = None
        jsonl_path: Optional[Path] = None
        iso_gz: Optional[Path] = None
        target_sketch_id: Optional[int] = None
        json_backup: Optional[Path] = None

        if produce_jsonl:
          LOGGER.info("Running psort (json_line) for %s", tarball.stem)
          jsonl_path = run_psort(
              storage=storage,
              artifact=tarball.stem,
              env=env,
              runner=runner,
              tag_file=env.tag_file_linux,
              tagging_enabled=env.tagging_linux_enabled,
              run_tagging=False,
          )
          if jsonl_path is None:
            success = False
            continue
          LOGGER.info("Gzipping jsonl for %s", tarball.stem)
          iso_gz = gzip_jsonl(jsonl_path, dry_run)
          LOGGER.info("Backing up jsonl for %s", tarball.stem)
          json_backup = backup_converted_jsonl(jsonl_path, iso_gz, tarball.stem, paths, dry_run)
          if tracker and (json_backup and json_backup.exists()):
            tracker.mark_step(archive_path.name, "json_saved")
          if use_jsonl_upload and uploader and not dry_run:
            if target_sketch_id is None:
              target_sketch_id = _require_linux_sketch_id(env)
            LOGGER.info("Uploading jsonl for %s to sketch %s", tarball.stem, target_sketch_id)
            uploader.upload_file(
                iso_gz or jsonl_path,
                data_type="jsonl",
                timeline_name=timeline_label,
                description="Linux plaso timeline",
                sketch_id=target_sketch_id,
            )
            if tracker:
              tracker.mark_step(archive_path.name, "json_uploaded")
          cleanup_temp(jsonl_path, None, iso_gz, dry_run)
        if not use_jsonl_upload:
          if dry_run:
            print(f"[dry-run] Would register OpenSearch timeline for {tarball.stem}")
          else:
            if api_helper is None:
              raise ValueError("TimesketchApiHelper is required for OpenSearch uploads.")
            target_sketch_id = target_sketch_id or _require_linux_sketch_id(env)
            registration = api_helper.register_opensearch_timeline(
                sketch_id=target_sketch_id,
                timeline_name=timeline_label,
            )
            run_psort_opensearch(
                storage=storage,
                env=env,
                runner=runner,
                registration=registration,
                tag_file=env.tag_file_linux,
                tagging_enabled=env.tagging_linux_enabled,
                run_tagging=False,
            )
            api_helper.mark_index_ready(registration.searchindex_id)
            if tracker:
              tracker.mark_step(archive_path.name, "opensearch_uploaded")

        # Persist ptt.sh outputs for reference, excluding the plaso storage under timeline-l2t.
        if ptt_output_dir:
          export_ptt_outputs(ptt_output_dir, paths, dry_run=dry_run)

        # Require outputs to exist before claiming success (skip in dry-run).
        if not dry_run:
          outputs_ok = True
          if not plaso_copy or not plaso_copy.exists():
            outputs_ok = False
          if use_jsonl_upload:
            if not json_backup or not json_backup.exists():
              outputs_ok = False
          if not outputs_ok:
            success = False
      finally:
        if mount_dir:
          try:
            umount_dir(mount_dir)
          except Exception:
            LOGGER.warning("Unmount failed for %s; please clean manually if needed", mount_dir)
          _safe_rmtree(mount_dir)
        if extract_dir:
          _safe_rmtree(extract_dir)
        try:
          if tarball.exists():
            tarball.unlink()
        except Exception:
          LOGGER.warning("Failed to remove tarball %s; please clean manually", tarball)
  finally:
    if not dry_run:
      for tarball in tarballs:
        try:
          extract_dir = env.temp_root / tarball.stem
          _safe_rmtree(extract_dir)
          if tarball.exists():
            tarball.unlink()
        except Exception:
          LOGGER.warning("Cleanup of %s failed; please remove manually if needed", tarball)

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
        "Set TS_CONVERTER_SCRIPT (e.g., 'processing/tools/convert_plaso_timestamps.py').",
    )

  if env.tagging_linux_enabled:
    _check_path(
        env.tag_file_linux,
        "Linux tag file",
        "Set TS_LINUX_TAG_FILE to a valid tagging file.",
    )

  if not use_jsonl_upload:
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
) -> int:
  env = load_env(env_file)
  paths = build_paths(env)
  ensure_dirs(paths)
  upload_mode = (env.upload_mode or "opensearch_ts").lower()
  use_jsonl_upload = no_upload or dry_run or upload_mode != "opensearch_ts"
  produce_jsonl = use_jsonl_upload or env.jsonl_export_only
  runner = CommandRunner(dry_run=dry_run)
  validate_linux_prereqs(env, produce_jsonl, use_jsonl_upload)
  # uploader = None if no_upload or dry_run else TimesketchUploader(env)
  # Skip Timesketch CLI uploads for the Linux pipeline; rely on OpenSearch or JSONL backup only.
  uploader = None
  api_helper = None
  if not use_jsonl_upload:
    api_helper = TimesketchApiHelper(env)

  if sync_s3:
    stage_from_s3(env, paths, dry_run)

  tracker = StateTracker(paths.state_dir / "linux_pipeline.json")
  if reset_state:
    tracker.reset()
  archives = list_local_archives(paths)
  processed = 0
  for archive in archives:
    if limit and processed >= limit:
      break
    if not force_reprocess and tracker.is_processed(archive.name):
      continue
    if process_archive(
        archive,
        env,
        paths,
        runner,
        uploader,
        dry_run,
        api_helper=api_helper,
        use_jsonl_upload=use_jsonl_upload,
        produce_jsonl=produce_jsonl,
        tracker=tracker,
    ):
      tracker.mark_processed(archive.name)
      processed += 1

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


if __name__ == "__main__":
  main()
