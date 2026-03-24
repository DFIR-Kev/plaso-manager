from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional
import os
import shlex
import stat
import sys


ENV_FILE_DEFAULT = ".timesketch_env"
PROCESSING_DIR = Path(__file__).resolve().parent.parent
PROJECT_ROOT = PROCESSING_DIR.parent.parent


def _get_default_converter_script() -> Path:
  """Resolve converter script path at runtime, checking processing/tools/ first."""
  candidate1 = PROCESSING_DIR / "tools" / "convert_plaso_timestamps.py"
  if candidate1.exists():
    return candidate1
  candidate2 = PROJECT_ROOT / "tools" / "convert_plaso_timestamps.py"
  if candidate2.exists():
    return candidate2
  # Fallback to processing/tools/ even if it doesn't exist (will error later with clearer message)
  return candidate1


@dataclass
class ProcessingEnv:
  """Container for shared environment variables."""

  timesketch_url: str
  timesketch_token: str
  data_root: Path
  temp_root: Path
  windows_watch_dir: Path
  linux_watch_dir: Path
  state_dir: Path
  converter_script: Path
  ize_password: Optional[str]
  log2timeline_image: str
  hayabusa_path: Optional[Path]
  hayabusa_rules: Optional[Path]
  ptt_root: Optional[Path]
  ptt_ioc_file: Optional[Path]
  mftecmd_path: Optional[str]
  tag_file_windows: Optional[Path]
  tag_file_linux: Optional[Path]
  tagging_windows_enabled: bool
  tagging_linux_enabled: bool
  skip_velociraptor: bool
  verify_ssl: bool
  windows_bucket: Optional[str]
  windows_prefix: Optional[str]
  linux_bucket: Optional[str]
  linux_prefix: Optional[str]
  windows_sketch_id: Optional[int]
  linux_sketch_id: Optional[int]
  macos_sketch_id: Optional[int]
  other_sketch_id: Optional[int]
  l2t_timezone: str
  l2t_status_view: Optional[str]
  l2t_logfile: Optional[Path]
  l2t_filter_file: Optional[Path]
  windows_filter_file: Optional[Path]
  linux_filter_file: Optional[Path]
  windows_parser_filter: Optional[str]
  linux_parser_filter: Optional[str]
  zip_exclude_patterns: list[str] = field(default_factory=list)
  windows_skip_hayabusa: bool = False
  windows_skip_mftecmd: bool = False
  windows_skip_plaso: bool = False
  zip_password_file: Optional[Path] = None
  timesketch_username: Optional[str] = None
  timesketch_password: Optional[str] = None
  timesketch_auth_mode: str = "http-basic"
  timesketch_client_id: Optional[str] = None
  timesketch_client_secret: Optional[str] = None
  hayabusa_sketch_id: Optional[int] = None
  timesketch_cli: str = "timesketch_importer"
  timesketch_cli_quick: bool = True
  timesketch_cli_debug: bool = False
  timesketch_cli_extra_args: list[str] = field(default_factory=list)
  upload_mode: str = "opensearch_ts"
  opensearch_host: str = "timesketch-poc-opensearch-cluster"
  opensearch_port: int = 9200
  opensearch_use_ssl: bool = False
  opensearch_verify_certs: bool = False
  opensearch_user: Optional[str] = None
  opensearch_password: Optional[str] = None
  opensearch_mappings: Optional[Path] = None
  opensearch_ca_certs: Optional[Path] = None
  opensearch_flush_interval: Optional[int] = None
  opensearch_timeout: Optional[int] = None
  upload_opensearch_host: Optional[str] = None
  upload_opensearch_port: Optional[int] = None
  upload_opensearch_use_ssl: Optional[bool] = None
  upload_opensearch_verify_certs: Optional[bool] = None
  upload_opensearch_ca_certs: Optional[Path] = None
  jsonl_export_only: bool = False
  s3_sync_bucket: Optional[str] = None
  s3_sync_prefix: Optional[str] = None
  s3_sync_destination: Optional[Path] = None
  s3_sync_state_file: Optional[Path] = None
  linux_custom_upload_map: Optional[Path] = None
  linux_custom_ingest_preprocessor: Optional[Path] = None
  windows_custom_upload_map: Optional[Path] = None
  windows_custom_ingest_preprocessor: Optional[Path] = None
  macos_custom_upload_map: Optional[Path] = None
  macos_custom_ingest_preprocessor: Optional[Path] = None
  hayabusa_custom_upload_map: Optional[Path] = None
  hayabusa_custom_ingest_preprocessor: Optional[Path] = None
  hayabusa_unified_timeline: Optional[str] = None
  upload_tracker: Optional[Path] = None
  windows_l2t_workers: Optional[int] = None
  linux_l2t_workers: Optional[int] = None
  linux_custom_parsers: list[str] = field(default_factory=list)
  linux_custom_only: bool = False
  linux_custom_continue: bool = False
  linux_custom_upload: bool = False
  linux_custom_parser_filter: Optional[str] = None
  teamcity_glob: str = "teamcity-server.log*"
  teamcity_log_source: str = "teamcity-server"
  teamcity_assume_local_tz: bool = True
  use_test_state: bool = False

  @property
  def headers(self) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {self.timesketch_token}",
        "Content-Type": "application/json",
    }


def _parse_bool(value: Optional[str], default: bool = False) -> bool:
  if value is None:
    return default
  return value.strip().lower() in {"1", "true", "yes", "on"}


def _parse_optional_bool(value: Optional[str]) -> Optional[bool]:
  if value is None or value == "":
    return None
  return value.strip().lower() in {"1", "true", "yes", "on"}


def _is_placeholder_secret(value: Optional[str]) -> bool:
  """Return true when a secret value is missing or clearly placeholder-like."""
  if value is None:
    return False
  stripped = value.strip()
  if not stripped:
    return True
  lowered = stripped.lower()
  return lowered in {
      "changeme",
      "change-me",
      "change_me",
      "placeholder",
      "password",
      "token",
      "your_password",
      "your_token",
      "your_secret",
  }


def validate_upload_credentials(env: ProcessingEnv) -> List[str]:
  """Return user-facing validation issues for upload-time credentials."""
  issues: List[str] = []
  auth_mode = (env.timesketch_auth_mode or "userpass").lower()

  if auth_mode in {"userpass", "http-basic"}:
    has_token = bool(env.timesketch_token and not _is_placeholder_secret(env.timesketch_token))
    has_user = bool(
      env.timesketch_username and not _is_placeholder_secret(env.timesketch_username)
    )
    has_pass = bool(
      env.timesketch_password and not _is_placeholder_secret(env.timesketch_password)
    )
    if not has_token and not (has_user and has_pass):
      issues.append(
          "Provide either TS_TIMESKETCH_TOKEN or both TS_TIMESKETCH_USERNAME and TS_TIMESKETCH_PASSWORD."
      )
    if env.timesketch_username and not has_user:
      issues.append("TS_TIMESKETCH_USERNAME appears to be a placeholder.")
    if env.timesketch_password and not has_pass:
      issues.append("TS_TIMESKETCH_PASSWORD appears to be a placeholder.")
    if env.timesketch_token and not has_token:
      issues.append("TS_TIMESKETCH_TOKEN appears to be a placeholder.")
  elif auth_mode == "oauth":
    has_client = bool(
      env.timesketch_client_id and not _is_placeholder_secret(env.timesketch_client_id)
      and env.timesketch_client_secret
      and not _is_placeholder_secret(env.timesketch_client_secret)
    )
    if not has_client:
      issues.append(
          "TS_TIMESKETCH_CLIENT_ID and TS_TIMESKETCH_CLIENT_SECRET are required for oauth mode."
      )
  else:
    issues.append(f"Unsupported TS_TIMESKETCH_AUTH_MODE '{env.timesketch_auth_mode}'.")

  if env.opensearch_user and _is_placeholder_secret(env.opensearch_user):
    issues.append("TS_OPENSEARCH_USER appears to be a placeholder.")
  if env.opensearch_password and _is_placeholder_secret(env.opensearch_password):
    issues.append("TS_OPENSEARCH_PASSWORD appears to be a placeholder.")
  if bool(env.opensearch_user) != bool(env.opensearch_password):
    issues.append("TS_OPENSEARCH_USER and TS_OPENSEARCH_PASSWORD must be configured together.")

  return issues


def warn_on_insecure_env_file(path: Path) -> None:
  """Warn if the loaded env file has weak filesystem permissions."""
  if not path.exists():
    return
  mode = path.stat().st_mode
  if mode & (stat.S_IRWXG | stat.S_IRWXO):
    print(
        f"WARNING: {path} is not restricted to owner-only access (chmod 600 recommended).",
        file=sys.stderr,
    )


def _strip_quotes(value: str) -> str:
  value = value.strip()
  if len(value) >= 2 and value[0] == value[-1] and value.startswith(("'", '"')):
    return value[1:-1]
  return value


def _load_file(path: Path) -> Dict[str, str]:
  values: Dict[str, str] = {}
  if not path.exists():
    return values
  for raw_line in path.read_text().splitlines():
    line = raw_line.strip()
    if not line or line.startswith("#"):
      continue
    if "=" not in line:
      continue
    key, val = line.split("=", 1)
    values[key.strip()] = _strip_quotes(val)
  return values


def _parse_int(value: Optional[str]) -> Optional[int]:
  if value is None or value == "":
    return None
  return int(value)


def _coalesce(*values: Optional[int]) -> Optional[int]:
  for value in values:
    if value is not None:
      return value
  return None


def load_env(env_file: Optional[str] = None) -> ProcessingEnv:
  """Load configuration from .timesketch_env (if present) and env vars."""
  env_path = Path(env_file or os.environ.get("TS_ENV_FILE", ENV_FILE_DEFAULT))
  # Resolve relative paths against the repository root so relative entries in
  # .timesketch_env work no matter where the CLI is invoked from.
  if not env_path.is_absolute():
    env_path = (PROJECT_ROOT / env_path).resolve()
  else:
    env_path = env_path.resolve()
  config_dir = env_path.parent
  warn_on_insecure_env_file(env_path)
  file_values = _load_file(env_path)

  def get(key: str, default: Optional[str] = None) -> Optional[str]:
    return os.environ.get(key, file_values.get(key, default))

  data_root = Path(get("TS_DATA_ROOT", "/mnt/timesketch_data"))
  temp_root = Path(get("TS_TEMP_ROOT", "/tmp/plaso"))
  windows_watch = Path(get("TS_WINDOWS_WATCH_DIR", str(data_root / "windows_1_zip")))
  linux_watch = Path(get("TS_LINUX_WATCH_DIR", str(data_root / "linux_1_zip")))
  state_dir = Path(get("TS_STATE_DIR", str(data_root / "state")))
  s3_sync_bucket = get("TS_S3_SYNC_BUCKET")
  s3_sync_prefix = get("TS_S3_SYNC_PREFIX")
  s3_sync_destination = _optional_path(get("TS_S3_SYNC_DEST"))
  s3_sync_state = _optional_path(get("TS_S3_SYNC_STATE"))
  legacy_tag = _optional_path(get("TS_TAG_FILE"))
  windows_tag = _optional_path(get("TS_WINDOWS_TAG_FILE")) or legacy_tag
  linux_tag = _optional_path(get("TS_LINUX_TAG_FILE"))
  exclude_raw = get("TS_ZIP_EXCLUDES", "")
  exclude_patterns = [item.strip() for item in exclude_raw.split(",") if item.strip()]
  custom_parsers_raw = get("TS_LINUX_CUSTOM_PARSERS", "") or ""
  custom_parsers = [item.strip() for item in custom_parsers_raw.split(",") if item.strip()]

  timesketch_url = get("TS_TIMESKETCH_URL", "timesketch.local") or "timesketch.local"
  if "://" not in timesketch_url:
    timesketch_url = f"https://{timesketch_url}"

  legacy_default_sketch_id = _parse_int(get("TS_DEFAULT_SKETCH_ID"))
  windows_sketch_id = _coalesce(_parse_int(get("TS_WINDOWS_SKETCH_ID")), legacy_default_sketch_id)
  linux_sketch_id = _coalesce(_parse_int(get("TS_LINUX_SKETCH_ID")), legacy_default_sketch_id)
  macos_sketch_id = _coalesce(_parse_int(get("TS_MACOS_SKETCH_ID")), legacy_default_sketch_id)
  other_sketch_id = _coalesce(_parse_int(get("TS_OTHER_SKETCH_ID")), legacy_default_sketch_id)
  hayabusa_sketch_id = _parse_int(get("TS_HAYABUSA_SKETCH_ID"))
  extra_cli_args = shlex.split(get("TS_TIMESKETCH_CLI_EXTRA_ARGS", "") or "")

  return ProcessingEnv(
      timesketch_url=timesketch_url,
      timesketch_token=get("TS_TIMESKETCH_TOKEN", ""),
      timesketch_username=get("TS_TIMESKETCH_USERNAME"),
      timesketch_password=get("TS_TIMESKETCH_PASSWORD"),
      timesketch_auth_mode=get("TS_TIMESKETCH_AUTH_MODE", "http-basic"),
      timesketch_client_id=get("TS_TIMESKETCH_CLIENT_ID"),
      timesketch_client_secret=get("TS_TIMESKETCH_CLIENT_SECRET"),
      data_root=data_root,
      temp_root=temp_root,
      windows_watch_dir=windows_watch,
      linux_watch_dir=linux_watch,
      state_dir=state_dir,
      converter_script=_resolve_path(get("TS_CONVERTER_SCRIPT"), config_dir) or _get_default_converter_script(),
      ize_password=get("TS_IZE_PASSWORD"),
      log2timeline_image=get("TS_LOG2TIMELINE_IMAGE", "log2timeline/plaso:20260119"),
      hayabusa_path=_optional_path(get("TS_HAYABUSA_ZIP")),
      hayabusa_rules=_optional_path(get("TS_HAYABUSA_RULES")),
      ptt_root=_optional_path(get("TS_PTT_ROOT")),
      ptt_ioc_file=_optional_path(get("TS_PTT_IOC_FILE")),
      mftecmd_path=get("TS_MFTECMD_PATH"),
      tag_file_windows=windows_tag,
      tag_file_linux=linux_tag,
      tagging_windows_enabled=_parse_bool(get("TS_WINDOWS_TAGGING_ENABLED"), True),
      tagging_linux_enabled=_parse_bool(get("TS_LINUX_TAGGING_ENABLED"), True),
      skip_velociraptor=_parse_bool(get("TS_SKIP_VELOCIRAPTOR"), False),
      verify_ssl=_parse_bool(get("TS_TIMESKETCH_VERIFY_SSL"), True),
      windows_bucket=get("TS_WINDOWS_BUCKET"),
      windows_prefix=get("TS_WINDOWS_PREFIX"),
      linux_bucket=get("TS_LINUX_BUCKET"),
      linux_prefix=get("TS_LINUX_PREFIX"),
      windows_sketch_id=windows_sketch_id,
      linux_sketch_id=linux_sketch_id,
      macos_sketch_id=macos_sketch_id,
      other_sketch_id=other_sketch_id,
      l2t_timezone=get("TS_L2T_TIMEZONE", "UTC"),
      l2t_status_view=get("TS_L2T_STATUS_VIEW", "linear"),
      l2t_logfile=_optional_path(get("TS_L2T_LOGFILE")),
      l2t_filter_file=_optional_path(get("TS_L2T_FILTER_FILE")),
      windows_filter_file=_optional_path(get("TS_WINDOWS_FILTER_FILE")),
      linux_filter_file=_optional_path(get("TS_LINUX_FILTER_FILE")),
      windows_parser_filter=get("TS_WINDOWS_PARSER_FILTER"),
      linux_parser_filter=get("TS_LINUX_PARSER_FILTER"),
      zip_exclude_patterns=exclude_patterns,
      windows_skip_hayabusa=_parse_bool(get("TS_WINDOWS_SKIP_HAYABUSA"), False),
      windows_skip_mftecmd=_parse_bool(get("TS_WINDOWS_SKIP_MFTECMD"), False),
      windows_skip_plaso=_parse_bool(get("TS_WINDOWS_SKIP_PLASO"), False),
      zip_password_file=_optional_path(get("TS_ZIP_PASSWORD_FILE")),
      hayabusa_sketch_id=hayabusa_sketch_id,
      timesketch_cli=get("TS_TIMESKETCH_CLI", "timesketch_importer"),
      timesketch_cli_quick=_parse_bool(get("TS_TIMESKETCH_CLI_QUICK"), True),
      timesketch_cli_debug=_parse_bool(get("TS_TIMESKETCH_CLI_DEBUG"), False),
      timesketch_cli_extra_args=extra_cli_args,
      upload_mode=(get("TS_UPLOAD_MODE", "opensearch_ts") or "opensearch_ts").lower(),
      opensearch_host=get("TS_OPENSEARCH_HOST", "timesketch-poc-opensearch-cluster"),
      opensearch_port=int(get("TS_OPENSEARCH_PORT", "9200") or 9200),
      opensearch_use_ssl=_parse_bool(get("TS_OPENSEARCH_USE_SSL"), False),
      opensearch_verify_certs=_parse_bool(get("TS_OPENSEARCH_VERIFY_CERTS"), False),
      opensearch_user=get("TS_OPENSEARCH_USER"),
      opensearch_password=get("TS_OPENSEARCH_PASSWORD"),
      opensearch_mappings=_optional_path(get("TS_OPENSEARCH_MAPPINGS")),
      opensearch_ca_certs=_resolve_path(get("TS_OPENSEARCH_CA_CERTS"), config_dir),
      opensearch_flush_interval=_parse_int(get("TS_OPENSEARCH_FLUSH_INTERVAL")),
      opensearch_timeout=_parse_int(get("TS_OPENSEARCH_TIMEOUT")),
      upload_opensearch_host=get("TS_UPLOAD_OPENSEARCH_HOST"),
      upload_opensearch_port=_parse_int(get("TS_UPLOAD_OPENSEARCH_PORT")),
      upload_opensearch_use_ssl=_parse_optional_bool(get("TS_UPLOAD_OPENSEARCH_USE_SSL")),
      upload_opensearch_verify_certs=_parse_optional_bool(get("TS_UPLOAD_OPENSEARCH_VERIFY_CERTS")),
      upload_opensearch_ca_certs=_resolve_path(get("TS_UPLOAD_OPENSEARCH_CA_CERTS"), config_dir),
      jsonl_export_only=_parse_bool(get("TS_JSONL_EXPORT_ONLY"), False),
      s3_sync_bucket=s3_sync_bucket,
      s3_sync_prefix=s3_sync_prefix,
      s3_sync_destination=s3_sync_destination,
      s3_sync_state_file=s3_sync_state,
      linux_custom_upload_map=_resolve_path(get("TS_LINUX_CUSTOM_UPLOAD_MAP"), config_dir),
      linux_custom_ingest_preprocessor=_resolve_path(get("TS_LINUX_CUSTOM_INGEST_PREPROCESSOR"), config_dir),
      windows_custom_upload_map=_resolve_path(get("TS_WINDOWS_CUSTOM_UPLOAD_MAP"), config_dir),
      windows_custom_ingest_preprocessor=_resolve_path(get("TS_WINDOWS_CUSTOM_INGEST_PREPROCESSOR"), config_dir),
      macos_custom_upload_map=_resolve_path(get("TS_MACOS_CUSTOM_UPLOAD_MAP"), config_dir),
      macos_custom_ingest_preprocessor=_resolve_path(get("TS_MACOS_CUSTOM_INGEST_PREPROCESSOR"), config_dir),
      hayabusa_custom_upload_map=_resolve_path(get("TS_HAYABUSA_CUSTOM_UPLOAD_MAP"), config_dir),
      hayabusa_custom_ingest_preprocessor=_resolve_path(get("TS_HAYABUSA_CUSTOM_INGEST_PREPROCESSOR"), config_dir),
      hayabusa_unified_timeline=get("TS_HAYABUSA_UNIFIED_TIMELINE"),
      upload_tracker=_resolve_path(get("TS_UPLOAD_TRACKER"), config_dir),
      windows_l2t_workers=_parse_int(get("TS_WINDOWS_L2T_WORKERS")),
      linux_l2t_workers=_parse_int(get("TS_LINUX_L2T_WORKERS")),
      linux_custom_parsers=custom_parsers,
      linux_custom_only=_parse_bool(get("TS_LINUX_CUSTOM_ONLY"), False),
      linux_custom_continue=_parse_bool(get("TS_LINUX_CUSTOM_CONTINUE"), False),
      linux_custom_upload=_parse_bool(get("TS_LINUX_CUSTOM_UPLOAD"), False),
      linux_custom_parser_filter=get("TS_LINUX_CUSTOM_PARSER_FILTER"),
      teamcity_glob=get("TS_TEAMCITY_GLOB", "teamcity-server.log*") or "teamcity-server.log*",
      teamcity_log_source=get("TS_TEAMCITY_LOG_SOURCE", "teamcity-server") or "teamcity-server",
      teamcity_assume_local_tz=_parse_bool(get("TS_TEAMCITY_ASSUME_LOCAL_TZ"), True),
      use_test_state=_parse_bool(get("TS_USE_TEST_STATE"), False),
  )


def _optional_path(value: Optional[str]) -> Optional[Path]:
  if value:
    return Path(value).expanduser()
  return None


def _resolve_path(value: Optional[str], base_dir: Optional[Path] = None) -> Optional[Path]:
  """Resolve a path string, handling relative paths relative to base_dir."""
  if not value:
    return None
  path = Path(value).expanduser()
  if path.is_absolute():
    return path
  base = base_dir or PROJECT_ROOT
  return (base / path).resolve()

