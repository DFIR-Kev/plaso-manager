from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

import requests

# Ensure project roots are on sys.path when invoked from any directory
SCRIPT_PATH = Path(__file__).resolve()
PROCESSING_ROOT = SCRIPT_PATH.parents[2]  # processing/ directory (holds the real package)
PACKAGE_ROOT = PROCESSING_ROOT / "processing"  # processing/processing/ directory (actual package)
WORKSPACE_ROOT = PROCESSING_ROOT.parent  # repo root

# Verify package structure exists
if not (PACKAGE_ROOT / "__init__.py").exists():
  print(f"ERROR: Package __init__.py not found at {PACKAGE_ROOT / '__init__.py'}", file=sys.stderr)
  sys.exit(1)
if not (PACKAGE_ROOT / "lib" / "__init__.py").exists():
  print(f"ERROR: lib/__init__.py not found at {PACKAGE_ROOT / 'lib' / '__init__.py'}", file=sys.stderr)
  sys.exit(1)

# Remove any existing namespace package that might interfere
if "processing" in sys.modules:
  existing = sys.modules["processing"]
  # If it's a namespace package (no __file__), remove it so we can load the real one
  if not hasattr(existing, "__file__") or existing.__file__ is None:
    del sys.modules["processing"]
    # Also remove any submodules that might have been loaded
    for key in list(sys.modules.keys()):
      if key.startswith("processing."):
        del sys.modules[key]

package_str = str(PACKAGE_ROOT.resolve())
processing_root_str = str(PROCESSING_ROOT.resolve())

# Ensure the actual package parent (processing/) is first on sys.path so Python
# resolves `import processing` to processing/processing/__init__.py instead of
# treating the outer directory as a namespace package.
if processing_root_str in sys.path:
  sys.path = [p for p in sys.path if p != processing_root_str]
sys.path.insert(0, processing_root_str)

# Now import should work naturally
try:
  from processing.lib.env import ProcessingEnv, load_env, validate_upload_credentials  # type: ignore
except ModuleNotFoundError as e:
  # Provide helpful diagnostics if import still fails
  print(f"ERROR: Failed to import processing.lib: {e}", file=sys.stderr)
  print(f"Package root: {package_str}", file=sys.stderr)
  print(f"Package __init__.py exists: {(PACKAGE_ROOT / '__init__.py').exists()}", file=sys.stderr)
  print(f"lib/__init__.py exists: {(PACKAGE_ROOT / 'lib' / '__init__.py').exists()}", file=sys.stderr)
  print(f"sys.path[:5]: {sys.path[:5]}", file=sys.stderr)
  if "processing" in sys.modules:
    proc_mod = sys.modules["processing"]
    print(f"processing module in sys.modules: {proc_mod}", file=sys.stderr)
    print(f"  __file__: {getattr(proc_mod, '__file__', 'None')}", file=sys.stderr)
    print(f"  __path__: {getattr(proc_mod, '__path__', 'None')}", file=sys.stderr)
  raise
from processing.lib.subprocess_utils import CommandRunner  # type: ignore
from processing.lib.timesketch_api_helper import TimesketchApiHelper  # type: ignore
from processing.lib.timesketch_api_helper import (
    TimelineRegistration,
)  # type: ignore


def warm_opensearch(host: str, port: int, timeout: int = 5) -> None:
  """Best-effort GET to _cluster/health to warm connection before ingest."""
  import subprocess  # local import to avoid module-level dependency

  try:
    subprocess.run(
        [
            "curl",
            "-s",
            f"http://{host}:{port}/_cluster/health",
            "--max-time",
            str(timeout),
        ],
        check=False,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
  except Exception:  # pragma: no cover - best-effort
    pass


def tracker_key(path: Path) -> str:
  return str(path.resolve())


def load_tracker(csv_path: Path) -> Dict[str, Tuple[str, str]]:
  """Load (file -> (status, message)) entries from tracker CSV."""
  entries: Dict[str, Tuple[str, str]] = {}

  if not csv_path.exists():
    return entries

  with csv_path.open("r", encoding="utf-8", newline="") as f:
    reader = csv.DictReader(f)
    for row in reader:
      file_path = row.get("file")
      status = row.get("status")
      message = row.get("message", "")
      if file_path and status:
        entries[file_path] = (status, message)
  return entries


def write_tracker(csv_path: Path, tracker: Dict[str, Tuple[str, str]]) -> None:
  """Persist tracker entries back to disk."""
  csv_path.parent.mkdir(parents=True, exist_ok=True)
  with csv_path.open("w", encoding="utf-8", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["file", "status", "message"])
    for file_path in sorted(tracker.keys()):
      status, message = tracker[file_path]
      writer.writerow([file_path, status, message])


def should_process_file(
    tracker_entry: Optional[Tuple[str, str]],
    *,
    skip_uploaded: bool,
    retry_failed: bool,
    force_upload: bool,
) -> Tuple[bool, str]:
  """Return (should_process, reason)."""
  if force_upload:
    return True, "force-upload enabled"

  if retry_failed:
    if tracker_entry and tracker_entry[0] == "fail":
      return True, "retrying previous failure"
    return False, "retry-failed set and entry not marked fail"

  if skip_uploaded and tracker_entry and tracker_entry[0] == "success":
    return False, "already uploaded (tracker)"

  return True, "eligible"


def _build_requests_kwargs(
    env: ProcessingEnv,
    *,
    use_ssl: bool,
    verify_certs: bool,
    ca_certs: Optional[Path],
) -> Dict[str, object]:
  """Create shared kwargs for OpenSearch requests."""
  auth = None
  if env.opensearch_user and env.opensearch_password:
    auth = (env.opensearch_user, env.opensearch_password)
  if use_ssl:
    if verify_certs:
      verify = str(ca_certs) if ca_certs else True
    else:
      verify = False
  else:
    verify = False
  return {"auth": auth, "verify": verify}


def _opensearch_base_url(host: str, port: int, use_ssl: bool) -> str:
  scheme = "https" if use_ssl else "http"
  return f"{scheme}://{host}:{port}"


def _request_or_raise(method: str, url: str, **kwargs) -> requests.Response:
  resp = requests.request(method, url, timeout=30, **kwargs)
  if resp.status_code >= 400:
    raise RuntimeError(f"OpenSearch {method} {url} failed: {resp.status_code} {resp.text}")
  return resp


def ensure_ingest_preprocessor(
    *,
    base_url: str,
    pipeline_path: Path,
    pipeline_name: str,
    request_kwargs: Dict[str, object],
    dry_run: bool,
) -> None:
  """Create/update the ingest pipeline that normalizes bodyfile events."""
  if dry_run:
    print(f"[dry-run] Would ensure ingest pipeline '{pipeline_name}' from {pipeline_path}")
    return

  payload = json.loads(pipeline_path.read_text(encoding="utf-8"))
  url = f"{base_url}/_ingest/pipeline/{pipeline_name}"
  _request_or_raise("PUT", url, json=payload, **request_kwargs)


def _set_default_pipeline(
    *,
    base_url: str,
    index_name: str,
    pipeline_name: str,
    request_kwargs: Dict[str, object],
) -> None:
  payload = {"index": {"default_pipeline": pipeline_name}}
  url = f"{base_url}/{index_name}/_settings"
  _request_or_raise("PUT", url, json=payload, **request_kwargs)


def ensure_custom_index(
    *,
    base_url: str,
    index_name: str,
    mapping_path: Path,
    pipeline_name: Optional[str],
    request_kwargs: Dict[str, object],
    dry_run: bool,
) -> None:
  """Ensure the destination index exists with the provided mapping/pipeline."""
  if dry_run:
    print(f"[dry-run] Would ensure index '{index_name}' with mapping {mapping_path}")
    return

  head = requests.head(
      f"{base_url}/{index_name}",
      timeout=10,
      **request_kwargs,
  )
  if head.status_code == 200:
    if pipeline_name:
      _set_default_pipeline(
          base_url=base_url,
          index_name=index_name,
          pipeline_name=pipeline_name,
          request_kwargs=request_kwargs,
      )
    return
  if head.status_code not in (400, 404):
    head.raise_for_status()

  payload = json.loads(mapping_path.read_text(encoding="utf-8"))
  if pipeline_name:
    settings = payload.setdefault("settings", {})
    index_settings = settings.setdefault("index", {})
    index_settings["default_pipeline"] = pipeline_name

  _request_or_raise(
      "PUT",
      f"{base_url}/{index_name}",
      json=payload,
      **request_kwargs,
  )


def ensure_index_open(
    *,
    base_url: str,
    index_name: str,
    request_kwargs: Dict[str, object],
    dry_run: bool,
) -> None:
  """Force an index into the open state so Timesketch can query it immediately."""
  if dry_run:
    print(f"[dry-run] Would open index '{index_name}'")
    return

  resp = requests.post(
      f"{base_url}/{index_name}/_open",
      timeout=30,
      **request_kwargs,
  )
  if resp.status_code in (200, 404):
    return
  if resp.status_code == 400 and "already open" in resp.text.lower():
    return
  resp.raise_for_status()


def parse_args() -> argparse.Namespace:
  """Parse CLI arguments for the uploader."""
  parser = argparse.ArgumentParser(
      description="Upload existing Plaso storage files to Timesketch via OpenSearch (opensearch_ts)."
  )
  parser.add_argument(
      "--env-file",
      default=None,
      help="Path to .timesketch_env override (defaults to project root .timesketch_env).",
  )
  parser.add_argument(
      "--sketch-id",
      type=int,
      required=False,
      help="Target sketch id. If omitted, uses TS_WINDOWS_SKETCH_ID or TS_OTHER_SKETCH_ID from env.",
  )
  parser.add_argument(
      "--file",
      action="append",
      dest="files",
      help="Plaso storage file to upload (may be specified multiple times).",
  )
  parser.add_argument(
      "--dir",
      dest="directory",
      help="Directory to glob for *.plaso files (non-recursive).",
  )
  parser.add_argument(
      "--recursive",
      action="store_true",
      help="Recurse when --dir is provided.",
  )
  parser.add_argument(
      "--log-csv",
      default=None,
      help="(Deprecated) Path to persistent tracker CSV. Prefer --tracker-file.",
  )
  parser.add_argument(
      "--tracker-file",
      default=None,
      help="Path to persistent tracker CSV (defaults to env or ts_upload_plaso_log.csv).",
  )
  parser.add_argument(
      "--dry-run",
      action="store_true",
      help="Plan actions without uploading.",
  )
  parser.add_argument(
      "--status-view",
      default=None,
      help="Override psort status view (default: env value or none).",
  )
  parser.add_argument(
      "--pf-port",
      type=int,
      default=None,
      help="Port-forwarded OpenSearch port (uses 127.0.0.1:<pf-port> as primary).",
  )
  parser.add_argument(
      "--pf-fallback-host",
      type=str,
      default=None,
      help="Fallback OpenSearch host if port-forward primary fails (defaults to env host).",
  )
  parser.add_argument(
      "--pf-fallback-port",
      type=int,
      default=None,
      help="Fallback OpenSearch port if port-forward primary fails (defaults to env port).",
  )
  parser.add_argument(
      "--use-linux-mappings",
      action="store_true",
      help="Use Linux-specific custom mappings (TS_LINUX_CUSTOM_UPLOAD_MAP/TS_LINUX_CUSTOM_INGEST_PREPROCESSOR).",
  )
  parser.add_argument(
      "--use-windows-mappings",
      action="store_true",
      help="Use Windows-specific custom mappings (TS_WINDOWS_CUSTOM_UPLOAD_MAP/TS_WINDOWS_CUSTOM_INGEST_PREPROCESSOR).",
  )
  parser.add_argument(
      "--use-macos-mappings",
      action="store_true",
      help="Use macOS-specific custom mappings (TS_MACOS_CUSTOM_UPLOAD_MAP/TS_MACOS_CUSTOM_INGEST_PREPROCESSOR).",
  )
  parser.add_argument(
      "--custom-map-upload",
      help="Path to custom OpenSearch mapping JSON (alternative to platform-specific flags).",
  )
  parser.add_argument(
      "--custom-ingest-preprocessor",
      help="Path to ingest pipeline JSON applied when --custom-map-upload is used.",
  )
  parser.add_argument(
      "--skip-uploaded",
      dest="skip_uploaded",
      action="store_true",
      help="Skip files whose tracker status is success (default behavior).",
  )
  parser.add_argument(
      "--no-skip-uploaded",
      dest="skip_uploaded",
      action="store_false",
      help="Process files even if tracker marks them as success.",
  )
  parser.set_defaults(skip_uploaded=None)
  parser.add_argument(
      "--retry-failed",
      action="store_true",
      help="Only retry files previously marked as fail in the tracker.",
  )
  parser.add_argument(
      "--force-upload",
      action="store_true",
      help="Ignore tracker state entirely and upload every file.",
  )
  return parser.parse_args()


def _redact_secret(value: Optional[str]) -> str:
  """Return a redacted representation safe to print in logs."""
  if not value:
    return "<empty>"
  if len(value) <= 8:
    return "*" * len(value)
  return f"{value[:2]}...{value[-2:]}"


def _log_runtime_secret_summary(env: ProcessingEnv) -> None:
  """Print a short, redacted secret status line for operator visibility."""
  print(
      "Runtime secret state: "
      f"TS_TIMESKETCH_AUTH_MODE={env.timesketch_auth_mode}, "
      f"TS_TIMESKETCH_TOKEN={_redact_secret(env.timesketch_token)}, "
      f"TS_TIMESKETCH_USERNAME={_redact_secret(env.timesketch_username)}, "
      f"TS_TIMESKETCH_PASSWORD={'***' if env.timesketch_password else '<empty>'}, "
      f"TS_OPENSEARCH_USER={_redact_secret(env.opensearch_user)}, "
      f"TS_OPENSEARCH_PASSWORD={'***' if env.opensearch_password else '<empty>'}"
  )


def _validate_upload_runtime(env: ProcessingEnv) -> None:
  """Fail fast for missing/placeholder credentials in upload mode."""
  issues = validate_upload_credentials(env)
  if not issues:
    return
  for issue in issues:
    print(f"ERROR: {issue}", file=sys.stderr)
  raise RuntimeError("Upload preflight validation failed: missing/invalid credentials.")


def collect_files(files: Optional[List[str]], directory: Optional[str], recursive: bool) -> List[Path]:
  """Collect .plaso files from explicit paths and/or a directory (with optional recursion)."""
  results: List[Path] = []
  if files:
    for f in files:
      p = Path(f)
      if p.is_file():
        results.append(p)
  if directory:
    root = Path(directory)
    if recursive:
      results.extend(root.rglob("*.plaso"))
    else:
      results.extend(root.glob("*.plaso"))
  # De-duplicate and keep stable order
  seen = set()
  uniq: List[Path] = []
  for p in results:
    rp = p.resolve()
    if rp not in seen:
      seen.add(rp)
      uniq.append(rp)
  return uniq


def timeline_name_from_path(path: Path) -> str:
  """Derive timeline name from filename stem."""
  return path.stem


def run_psort_opensearch(
    storage: Path,
    env: ProcessingEnv,
    runner: CommandRunner,
    registration: TimelineRegistration,
    *,
    host: str,
    port: int,
    status_view_override: Optional[str] = None,
    use_ssl: bool,
    ca_certs: Optional[Path],
    mapping_override: Optional[Path] = None,
) -> None:
  """Run psort in opensearch_ts mode for the given registration."""
  args = [
      "-o",
      "opensearch_ts",
      str(storage),
      "--server",
      host,
      "--port",
      str(port),
      "--index_name",
      registration.index_name,
      "--timeline_identifier",
      str(registration.timeline_id),
  ]
  status_view = status_view_override or env.l2t_status_view or "none"
  args.extend(["--status_view", status_view])
  if env.l2t_logfile:
    args.extend(["--logfile", str(env.l2t_logfile)])
  if mapping_override:
    args.extend(["--opensearch-mappings", str(mapping_override)])
  elif env.opensearch_mappings:
    args.extend(["--opensearch-mappings", str(env.opensearch_mappings)])
  if env.opensearch_user:
    args.extend(["--opensearch_user", env.opensearch_user])
  if env.opensearch_password:
    args.extend(["--opensearch_password", env.opensearch_password])
  if use_ssl:
    args.append("--use_ssl")
    if ca_certs:
      args.extend(["--ca_certificates_file_path", str(ca_certs)])
  if env.opensearch_flush_interval:
    args.extend(["--flush_interval", str(env.opensearch_flush_interval)])
  runner.run_plaso("psort.py", args, proc_env=env, cwd=storage.parent)


def upload_file(
    storage: Path,
    *,
    timeline_name: str,
    index_name_override: Optional[str],
    env: ProcessingEnv,
    api_helper: Optional[TimesketchApiHelper],
    runner: CommandRunner,
    sketch_id: int,
    status_view_override: Optional[str],
    dry_run: bool,
    primary_host: str,
    primary_port: int,
    fallback_host: str,
    fallback_port: int,
    base_url: str,
    request_kwargs: Dict[str, object],
    use_ssl: bool,
    ca_certs: Optional[Path],
    mapping_override: Optional[Path],
) -> Tuple[bool, str]:
  """Upload a single .plaso storage file; returns (ok, message)."""
  if dry_run:
    return True, f"[dry-run] Would upload {storage} to sketch {sketch_id} as {timeline_name}"

  helper = api_helper or TimesketchApiHelper(env)
  registration = helper.register_opensearch_timeline(
      sketch_id=sketch_id,
      timeline_name=timeline_name,
      index_name=index_name_override,
  )
  try:
    ensure_index_open(
        base_url=base_url,
        index_name=registration.index_name,
        request_kwargs=request_kwargs,
        dry_run=dry_run,
    )
    run_psort_opensearch(
        storage=storage,
        env=env,
        runner=runner,
        registration=registration,
        host=primary_host,
        port=primary_port,
        status_view_override=status_view_override,
        use_ssl=use_ssl,
        ca_certs=ca_certs,
        mapping_override=mapping_override,
    )
    helper.mark_index_ready(registration.searchindex_id)
    return True, f"Uploaded {storage} to sketch {sketch_id} as {timeline_name}"
  except Exception as exc:  # pragma: no cover - defensive
    # Retry once with fallback if different from primary
    if (fallback_host, fallback_port) != (primary_host, primary_port):
      try:
        run_psort_opensearch(
            storage=storage,
            env=env,
            runner=runner,
            registration=registration,
            host=fallback_host,
            port=fallback_port,
            status_view_override=status_view_override,
            use_ssl=use_ssl,
            ca_certs=ca_certs,
            mapping_override=mapping_override,
        )
        helper.mark_index_ready(registration.searchindex_id)
        return True, (
            f"Uploaded {storage} to sketch {sketch_id} as {timeline_name} "
            f"(fallback {fallback_host}:{fallback_port})"
        )
      except Exception as exc2:  # pragma: no cover - defensive
        return False, f"Failed {storage} after fallback: {exc2}"
    return False, f"Failed {storage}: {exc}"


def main() -> int:
  """Entry point for CLI uploads."""
  args = parse_args()
  env = load_env(args.env_file)
  target_sketch = args.sketch_id or env.windows_sketch_id or env.other_sketch_id
  _log_runtime_secret_summary(env)
  if not args.dry_run:
    try:
      _validate_upload_runtime(env)
    except RuntimeError as exc:
      print(exc, file=sys.stderr)
      return 1
  if target_sketch is None:
    print("Error: provide --sketch-id or set TS_WINDOWS_SKETCH_ID/TS_OTHER_SKETCH_ID", file=sys.stderr)
    return 1

  files = collect_files(args.files, args.directory, args.recursive)
  if not files:
    print("No .plaso files found.", file=sys.stderr)
    return 1

  runner = CommandRunner(dry_run=args.dry_run)
  api_helper: Optional[TimesketchApiHelper] = None
  if not args.dry_run:
    api_helper = TimesketchApiHelper(env)

  upload_host = env.upload_opensearch_host or env.opensearch_host
  upload_port = env.upload_opensearch_port or env.opensearch_port
  upload_use_ssl = env.upload_opensearch_use_ssl if env.upload_opensearch_use_ssl is not None else env.opensearch_use_ssl
  upload_verify_certs = (
      env.upload_opensearch_verify_certs
      if env.upload_opensearch_verify_certs is not None
      else env.opensearch_verify_certs
  )
  upload_ca_certs = env.upload_opensearch_ca_certs or env.opensearch_ca_certs

  primary_host = "127.0.0.1" if args.pf_port else upload_host
  primary_port = args.pf_port or upload_port
  fallback_host = args.pf_fallback_host or upload_host
  fallback_port = args.pf_fallback_port or upload_port

  # Best-effort warm-up of OpenSearch primary endpoint to reduce first-hit timeouts.
  warm_opensearch(primary_host, primary_port)

  tracker_path_value = args.tracker_file or args.log_csv
  if tracker_path_value:
    tracker_path = Path(tracker_path_value).expanduser()
  elif env.upload_tracker:
    tracker_path = env.upload_tracker
  else:
    tracker_path = Path("ts_upload_plaso_log.csv")
  tracker_path = tracker_path if tracker_path.is_absolute() else tracker_path.resolve()

  skip_uploaded = args.skip_uploaded if args.skip_uploaded is not None else True
  tracker_entries = load_tracker(tracker_path)

  # Validate mutually exclusive platform mapping flags
  platform_flags = [args.use_linux_mappings, args.use_windows_mappings, args.use_macos_mappings]
  if sum(platform_flags) > 1:
    print(
        "Error: --use-linux-mappings, --use-windows-mappings, and --use-macos-mappings are mutually exclusive.",
        file=sys.stderr,
    )
    return 1

  if args.custom_map_upload and (args.use_linux_mappings or args.use_windows_mappings or args.use_macos_mappings):
    print(
        "Error: --custom-map-upload cannot be used with --use-linux-mappings, --use-windows-mappings, or --use-macos-mappings.",
        file=sys.stderr,
    )
    return 1

  # Determine mapping files to use
  custom_map_path: Optional[Path] = None
  custom_preprocessor: Optional[Path] = None

  if args.use_linux_mappings:
    # Use Linux-specific mappings
    if env.linux_custom_upload_map:
      custom_map_path = env.linux_custom_upload_map
    if env.linux_custom_ingest_preprocessor:
      custom_preprocessor = env.linux_custom_ingest_preprocessor
  elif args.use_windows_mappings:
    # Use Windows-specific mappings
    if env.windows_custom_upload_map:
      custom_map_path = env.windows_custom_upload_map
    if env.windows_custom_ingest_preprocessor:
      custom_preprocessor = env.windows_custom_ingest_preprocessor
  elif args.use_macos_mappings:
    # Use macOS-specific mappings
    if env.macos_custom_upload_map:
      custom_map_path = env.macos_custom_upload_map
    if env.macos_custom_ingest_preprocessor:
      custom_preprocessor = env.macos_custom_ingest_preprocessor
  elif args.custom_map_upload:
    # Use explicitly provided custom mappings
    custom_map_path = Path(args.custom_map_upload).expanduser().resolve()
    if args.custom_ingest_preprocessor:
      custom_preprocessor = Path(args.custom_ingest_preprocessor).expanduser().resolve()

  if args.use_linux_mappings:
    if not env.linux_custom_upload_map:
      print(
          "Error: --use-linux-mappings requires TS_LINUX_CUSTOM_UPLOAD_MAP to be set.",
          file=sys.stderr,
      )
      return 1
    if not env.linux_custom_upload_map.exists():
      print(
          f"Error: TS_LINUX_CUSTOM_UPLOAD_MAP not found: {env.linux_custom_upload_map}",
          file=sys.stderr,
      )
      return 1
    if env.linux_custom_upload_map.stat().st_size == 0:
      print(
          f"Error: TS_LINUX_CUSTOM_UPLOAD_MAP is empty: {env.linux_custom_upload_map}",
          file=sys.stderr,
      )
      return 1
    if not env.linux_custom_ingest_preprocessor:
      print(
          "Error: --use-linux-mappings requires TS_LINUX_CUSTOM_INGEST_PREPROCESSOR to be set.",
          file=sys.stderr,
      )
      return 1
    if not env.linux_custom_ingest_preprocessor.exists():
      print(
          "Error: TS_LINUX_CUSTOM_INGEST_PREPROCESSOR not found: "
          f"{env.linux_custom_ingest_preprocessor}",
          file=sys.stderr,
      )
      return 1
    if env.linux_custom_ingest_preprocessor.stat().st_size == 0:
      print(
          "Error: TS_LINUX_CUSTOM_INGEST_PREPROCESSOR is empty: "
          f"{env.linux_custom_ingest_preprocessor}",
          file=sys.stderr,
      )
      return 1

  if args.use_macos_mappings:
    if not env.macos_custom_upload_map:
      print(
          "Error: --use-macos-mappings requires TS_MACOS_CUSTOM_UPLOAD_MAP to be set.",
          file=sys.stderr,
      )
      return 1
    if not env.macos_custom_upload_map.exists():
      print(
          f"Error: TS_MACOS_CUSTOM_UPLOAD_MAP not found: {env.macos_custom_upload_map}",
          file=sys.stderr,
      )
      return 1
    if env.macos_custom_upload_map.stat().st_size == 0:
      print(
          f"Error: TS_MACOS_CUSTOM_UPLOAD_MAP is empty: {env.macos_custom_upload_map}",
          file=sys.stderr,
      )
      return 1
    if not env.macos_custom_ingest_preprocessor:
      print(
          "Error: --use-macos-mappings requires TS_MACOS_CUSTOM_INGEST_PREPROCESSOR to be set.",
          file=sys.stderr,
      )
      return 1
    if not env.macos_custom_ingest_preprocessor.exists():
      print(
          "Error: TS_MACOS_CUSTOM_INGEST_PREPROCESSOR not found: "
          f"{env.macos_custom_ingest_preprocessor}",
          file=sys.stderr,
      )
      return 1
    if env.macos_custom_ingest_preprocessor.stat().st_size == 0:
      print(
          "Error: TS_MACOS_CUSTOM_INGEST_PREPROCESSOR is empty: "
          f"{env.macos_custom_ingest_preprocessor}",
          file=sys.stderr,
      )
      return 1

  # Validate that requested mapping files exist
  if custom_map_path and not custom_map_path.exists():
    mapping_type = "Linux" if args.use_linux_mappings else "Windows" if args.use_windows_mappings else "macOS" if args.use_macos_mappings else "custom"
    source = (
        "TS_LINUX_CUSTOM_UPLOAD_MAP"
        if args.use_linux_mappings
        else "TS_WINDOWS_CUSTOM_UPLOAD_MAP"
        if args.use_windows_mappings
        else "TS_MACOS_CUSTOM_UPLOAD_MAP"
        if args.use_macos_mappings
        else "--custom-map-upload"
    )
    print(f"{mapping_type} mapping file not found: {custom_map_path}", file=sys.stderr)
    print(f"Please ensure the file exists or check the {source} configuration.", file=sys.stderr)
    return 1

  if custom_preprocessor and not custom_preprocessor.exists():
    preprocessor_type = (
        "Linux" if args.use_linux_mappings else "Windows" if args.use_windows_mappings else "macOS" if args.use_macos_mappings else "custom"
    )
    source = (
        "TS_LINUX_CUSTOM_INGEST_PREPROCESSOR"
        if args.use_linux_mappings
        else "TS_WINDOWS_CUSTOM_INGEST_PREPROCESSOR"
        if args.use_windows_mappings
        else "TS_MACOS_CUSTOM_INGEST_PREPROCESSOR"
        if args.use_macos_mappings
        else "--custom-ingest-preprocessor"
    )
    print(f"{preprocessor_type} ingest preprocessor file not found: {custom_preprocessor}", file=sys.stderr)
    print(f"Please ensure the file exists or check the {source} configuration.", file=sys.stderr)
    return 1

  base_os_url = _opensearch_base_url(primary_host, primary_port, upload_use_ssl)
  requests_kwargs = _build_requests_kwargs(
      env,
      use_ssl=upload_use_ssl,
      verify_certs=upload_verify_certs,
      ca_certs=upload_ca_certs,
  )
  prepared_indices: set[str] = set()
  prepared_pipelines: set[str] = set()
  pipeline_name: Optional[str] = None
  if custom_preprocessor:
    pipeline_name = custom_preprocessor.stem

  results: List[Tuple[str, str, str]] = []
  for storage in files:
    file_key = tracker_key(storage)
    tracker_entry = tracker_entries.get(file_key)
    should_process, reason = should_process_file(
        tracker_entry,
        skip_uploaded=skip_uploaded,
        retry_failed=args.retry_failed,
        force_upload=args.force_upload,
    )
    if not should_process:
      message = f"Skipped due to tracker: {reason}"
      print(f"{storage}: {message}")
      results.append((file_key, "skip", message))
      continue

    if not storage.exists():
      msg = "not found"
      print(f"Skipping {storage}: {msg}")
      results.append((file_key, "skip", msg))
      continue

    timeline_name = timeline_name_from_path(storage)
    index_override: Optional[str] = None
    if custom_map_path:
      index_override = TimesketchApiHelper._generate_index_name(timeline_name)
      index_cache_key = f"{base_os_url}/{index_override}"
      if index_cache_key not in prepared_indices:
        if pipeline_name and custom_preprocessor:
          pipeline_cache_key = f"{base_os_url}/{pipeline_name}"
          if pipeline_cache_key not in prepared_pipelines:
            ensure_ingest_preprocessor(
                base_url=base_os_url,
                pipeline_path=custom_preprocessor,
                pipeline_name=pipeline_name,
                request_kwargs=requests_kwargs,
                dry_run=args.dry_run,
            )
            prepared_pipelines.add(pipeline_cache_key)
        ensure_custom_index(
            base_url=base_os_url,
            index_name=index_override,
            mapping_path=custom_map_path,
            pipeline_name=pipeline_name,
            request_kwargs=requests_kwargs,
            dry_run=args.dry_run,
        )
        ensure_index_open(
            base_url=base_os_url,
            index_name=index_override,
            request_kwargs=requests_kwargs,
            dry_run=args.dry_run,
        )
        prepared_indices.add(index_cache_key)

    try:
      ok, msg = upload_file(
          storage=storage,
          timeline_name=timeline_name,
          index_name_override=index_override,
          env=env,
          api_helper=api_helper,
          runner=runner,
          sketch_id=target_sketch,
          status_view_override=args.status_view,
          dry_run=args.dry_run,
          primary_host=primary_host,
          primary_port=primary_port,
          fallback_host=fallback_host,
          fallback_port=fallback_port,
          base_url=base_os_url,
          request_kwargs=requests_kwargs,
          use_ssl=upload_use_ssl,
          ca_certs=upload_ca_certs,
          mapping_override=custom_map_path,
      )
      status = "success" if ok else "fail"
      print(msg)
      results.append((file_key, status, msg))
      if not args.dry_run:
        tracker_entries[file_key] = (status, msg)
    except Exception as exc:  # pragma: no cover - defensive
      err = f"Exception for {storage}: {exc}"
      print(err, file=sys.stderr)
      results.append((file_key, "fail", err))
      if not args.dry_run:
        tracker_entries[file_key] = ("fail", err)
      continue

  if not args.dry_run:
    write_tracker(tracker_path, tracker_entries)
  else:
    print("[dry-run] Tracker not updated.")

  successes = sum(1 for _, s, _ in results if s == "success")
  failures = sum(1 for _, s, _ in results if s == "fail")
  skips = sum(1 for _, s, _ in results if s == "skip")
  print(f"Done. success={successes} fail={failures} skip={skips}. Tracker: {tracker_path}")
  return 0 if failures == 0 else 1


if __name__ == "__main__":
  sys.exit(main())

