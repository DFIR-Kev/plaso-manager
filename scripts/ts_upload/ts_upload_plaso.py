from __future__ import annotations

# 10.19.160.54    dal1fr-timesketch0  (Node IP)
# 10.19.160.64    dal1fr-timesketch1  (Node IP)
# 10.42.1.7       dal1fr-timesketch1  (opensearch pod IP)
# 10.19.160.63    dal1fr-timesketch2  (Node IP)
# 10.42.2.102     dal1fr-timesketch2  (opensearch pod IP)

# Required environment (can be set in .timesketch_env or exported in shell):
#   export TS_TIMESKETCH_URL="https://timesketch.10.19.160.54.sslip.io"
#   export TS_TIMESKETCH_USERNAME="timesketch"
#   export TS_TIMESKETCH_PASSWORD="***"  # or TS_TIMESKETCH_TOKEN
#   export TS_TIMESKETCH_AUTH_MODE="userpass"         # or token
#   export TS_WINDOWS_SKETCH_ID="12"                  # or TS_OTHER_SKETCH_ID="13"; this script uploads to one sketch per run
#   export TS_OPENSEARCH_HOST="10.19.160.63"          # stable NodePort host (timesketch1)
#   export TS_OPENSEARCH_PORT="30920"                 # NodePort for OpenSearch
#   export TS_OPENSEARCH_MAPPINGS="scripts/ts_upload/opensearch.mappings"
# Optional:
#   export TS_OPENSEARCH_USE_SSL="false"
#   export TS_OPENSEARCH_VERIFY_CERTS="false"
#   export TS_OPENSEARCH_TIMEOUT="60"
#   export TS_OPENSEARCH_FLUSH_INTERVAL="5000"
#   export TS_L2T_STATUS_VIEW="linear"
#   export TS_L2T_LOGFILE="/tmp/plaso/log2timeline.log"
# Port-forward overrides (if set, these take priority):
#   export TS_OPENSEARCH_PF_PORT="19200"             # uses 127.0.0.1:PF_PORT as primary
#   export TS_OPENSEARCH_FALLBACK_HOST="10.42.2.102" # fallback if PF endpoint fails
#   export TS_OPENSEARCH_FALLBACK_PORT="9200"
#
# Usage:
#   python scripts/ts_upload/ts_upload_plaso.py --sketch-id 7 --file /path/to/file.plaso
#   python scripts/ts_upload/ts_upload_plaso.py --sketch-id 7 --dir /path/to/dir --recursive
#   python scripts/ts_upload/ts_upload_plaso.py --dry-run --file /path/to/file.plaso
#   # With port-forward primary and fallback to cluster IP:
#   python scripts/ts_upload/ts_upload_plaso.py --pf-port 19200 --pf-fallback-host 10.42.1.7 --pf-fallback-port 9200 --dir /path/to/plaso_dir

import argparse
import csv
import sys
from pathlib import Path
from typing import Iterable, List, Optional, Tuple

# Ensure project root is on sys.path when invoked as a script (works when run from anywhere)
ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
  sys.path.insert(0, str(ROOT))

from processing.lib.env import ProcessingEnv, load_env  # type: ignore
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
      default="ts_upload_plaso_log.csv",
      help="Path to CSV log for successes/failures.",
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
  return parser.parse_args()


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


def upload_file(
    storage: Path,
    env: ProcessingEnv,
    api_helper: Optional[TimesketchApiHelper],
    runner: CommandRunner,
    sketch_id: int,
    status_view_override: Optional[str],
    dry_run: bool,
    *,
    primary_host: str,
    primary_port: int,
    fallback_host: str,
    fallback_port: int,
) -> Tuple[bool, str]:
  """Upload a single .plaso storage file; returns (ok, message)."""
  name = timeline_name_from_path(storage)
  if dry_run:
    return True, f"[dry-run] Would upload {storage} to sketch {sketch_id} as {name}"

  helper = api_helper or TimesketchApiHelper(env)
  registration = helper.register_opensearch_timeline(
      sketch_id=sketch_id,
      timeline_name=name,
  )
  try:
    run_psort_opensearch(
        storage=storage,
        env=env,
        runner=runner,
        registration=registration,
        host=primary_host,
        port=primary_port,
        status_view_override=status_view_override,
    )
    helper.mark_index_ready(registration.searchindex_id)
    return True, f"Uploaded {storage} to sketch {sketch_id} as {name}"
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
        )
        helper.mark_index_ready(registration.searchindex_id)
        return True, (
            f"Uploaded {storage} to sketch {sketch_id} as {name} "
            f"(fallback {fallback_host}:{fallback_port})"
        )
      except Exception as exc2:  # pragma: no cover - defensive
        return False, f"Failed {storage} after fallback: {exc2}"
    return False, f"Failed {storage}: {exc}"


def write_csv_log(rows: Iterable[Tuple[str, str, str]], csv_path: Path) -> None:
  """Write per-file status rows to a CSV log."""
  csv_path.parent.mkdir(parents=True, exist_ok=True)
  with csv_path.open("w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["file", "status", "message"])
    writer.writerows(rows)


def main() -> int:
  """Entry point for CLI uploads."""
  args = parse_args()
  env = load_env(args.env_file)
  target_sketch = args.sketch_id or env.windows_sketch_id or env.other_sketch_id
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

  primary_host = "127.0.0.1" if args.pf_port else env.opensearch_host
  primary_port = args.pf_port or env.opensearch_port
  fallback_host = args.pf_fallback_host or env.opensearch_host
  fallback_port = args.pf_fallback_port or env.opensearch_port

  # Best-effort warm-up of OpenSearch primary endpoint to reduce first-hit timeouts.
  warm_opensearch(primary_host, primary_port)

  results: List[Tuple[str, str, str]] = []
  for storage in files:
    if not storage.exists():
      results.append((str(storage), "skip", "not found"))
      continue
    try:
      ok, msg = upload_file(
          storage=storage,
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
      )
      status = "success" if ok else "fail"
      print(msg)
      results.append((str(storage), status, msg))
    except Exception as exc:  # pragma: no cover - defensive
      err = f"Exception for {storage}: {exc}"
      print(err, file=sys.stderr)
      results.append((str(storage), "fail", err))
      continue

  write_csv_log(results, Path(args.log_csv))
  successes = sum(1 for _, s, _ in results if s == "success")
  failures = sum(1 for _, s, _ in results if s == "fail")
  skips = sum(1 for _, s, _ in results if s == "skip")
  print(f"Done. success={successes} fail={failures} skip={skips}. Log: {args.log_csv}")
  return 0 if failures == 0 else 1


if __name__ == "__main__":
  sys.exit(main())

