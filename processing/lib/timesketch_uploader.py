from __future__ import annotations

import csv
import logging
import shlex
import shutil
import subprocess
from pathlib import Path
from typing import Dict, Optional, Set, Tuple

from .env import ProcessingEnv


LOGGER = logging.getLogger(__name__)

# Sketch ID mapping: sketch_id -> (timeline_name, relative_path)
# relative_path can be None if not yet sorted/organized
# All paths are relative to /mnt/timesketch_data
SKETCH_MAPPING: Dict[int, Tuple[str, Optional[str]]] = {
    29: ("AudIT - linux", "/mnt/timesketch_data/linux_4_plaso/AudIT"),
    30: ("AudIT - windows", None),
    31: ("Autotask - linux", "/mnt/timesketch_data/linux_4_plaso/Autotask"),
    32: ("Autotask - windows", None),
    33: ("BMS-Vorex - linux", "/mnt/timesketch_data/linux_4_plaso/BMS-Vorex"),
    34: ("BMS-Vorex - windows", None),
    35: ("ConnectBooster - linux", "/mnt/timesketch_data/linux_4_plaso/ConnectBooster"),
    36: ("ConnectBooster - windows", None),
    37: ("Datto_AV-EDR - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_AV-EDR"),
    38: ("Datto_AV-EDR - windows", None),
    39: ("Datto_BCDR - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_BCDR"),
    40: ("Datto_BCDR - windows", None),
    41: ("Datto_DFP - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_DFP"),
    42: ("Datto_DFP - windows", None),
    43: ("Datto_DNET - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_DNET"),
    44: ("Datto_DNET - windows", None),
    45: ("Datto_DWP - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_DWP"),
    46: ("Datto_DWP - windows", None),
    47: ("Datto_other - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_other"),
    48: ("Datto_other - windows", None),
    49: ("Datto_RMM - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_RMM"),
    50: ("Datto_RMM - windows", None),
    51: ("Datto_SaaS - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_SaaS"),
    52: ("Datto_SaaS - windows", None),
    53: ("Datto_Unified - linux", "/mnt/timesketch_data/linux_4_plaso/Datto_Unified"),
    54: ("Datto_Unified - windows", None),
    55: ("Fusion-K1_Mobile - linux", "/mnt/timesketch_data/linux_4_plaso/Fusion-K1_Mobile"),
    56: ("Fusion-K1_Mobile - windows", None),
    57: ("Graphus - linux", "/mnt/timesketch_data/linux_4_plaso/Graphus"),
    58: ("Graphus - windows", None),
    59: ("ID_Agent_Bullphish-DarkWeb - linux", "/mnt/timesketch_data/linux_4_plaso/ID_Agent_Bullphish-DarkWeb"),
    60: ("ID_Agent_Bullphish-DarkWeb - windows", None),
    61: ("Inky - linux", "/mnt/timesketch_data/linux_4_plaso/Inky"),
    62: ("Inky - windows", None),
    63: ("IT-Glue_unified_client_portal - linux", "/mnt/timesketch_data/linux_4_plaso/IT-Glue_unified_client_portal"),
    64: ("IT-Glue_unified_client_portal - windows", None),
    65: ("K1 - linux", "/mnt/timesketch_data/linux_4_plaso/K1"),
    66: ("K1 - windows", None),
    67: ("K1_store - linux", "/mnt/timesketch_data/linux_4_plaso/K1_store"),
    68: ("K1_store - windows", None),
    69: ("Linux_01 - linux", "/mnt/timesketch_data/linux_4_plaso/Linux_01"),
    70: ("Linux_01 - windows", None),
    71: ("Linux_02 - linux", "/mnt/timesketch_data/linux_4_plaso/Linux_02"),
    72: ("Linux_02 - windows", None),
    73: ("Linux_03 - linux", "/mnt/timesketch_data/linux_4_plaso/Linux_03"),
    74: ("Linux_03 - windows", None),
    75: ("Linux_04 - linux", "/mnt/timesketch_data/linux_4_plaso/Linux_04"),
    76: ("Linux_04 - windows", None),
    77: ("Linux_05 - linux", "/mnt/timesketch_data/linux_4_plaso/Linux_05"),
    78: ("Linux_05 - windows", None),
    79: ("Linux_06 - linux", "/mnt/timesketch_data/linux_4_plaso/Linux_06"),
    80: ("Linux_06 - windows", None),
    81: ("M365-Clound-AZGS - linux", "/mnt/timesketch_data/linux_4_plaso/M365-Clound-AZGS"),
    82: ("M365-Clound-AZGS - windows", None),
    83: ("MDM-MAC - linux", "/mnt/timesketch_data/linux_4_plaso/MDM-MAC"),
    84: ("MDM-MAC - windows", None),
    85: ("MyITP - linux", "/mnt/timesketch_data/linux_4_plaso/MyITP"),
    86: ("MyITP - windows", None),
    87: ("OneAPI - linux", "/mnt/timesketch_data/linux_4_plaso/OneAPI"),
    88: ("OneAPI - windows", None),
    89: ("PartnerPortal - linux", "/mnt/timesketch_data/linux_4_plaso/PartnerPortal"),
    90: ("PartnerPortal - windows", None),
    91: ("Passly - linux", "/mnt/timesketch_data/linux_4_plaso/Passly"),
    92: ("Passly - windows", None),
    93: ("QAAutomation - linux", "/mnt/timesketch_data/linux_4_plaso/QAAutomation"),
    94: ("QAAutomation - windows", None),
    95: ("Quote_Manager - linux", "/mnt/timesketch_data/linux_4_plaso/Quote_Manager"),
    96: ("Quote_Manager - windows", None),
    97: ("Rapid_Fire_Tools - linux", "/mnt/timesketch_data/linux_4_plaso/Rapid_Fire_Tools"),
    98: ("Rapid_Fire_Tools - windows", None),
    99: ("RMM_Networking - linux", "/mnt/timesketch_data/linux_4_plaso/RMM_Networking"),
    100: ("RMM_Networking - windows", None),
    101: ("RockertCyber - linux", "/mnt/timesketch_data/linux_4_plaso/RockertCyber"),
    102: ("RockertCyber - windows", None),
    103: ("SaaS_alerts-SIEM - linux", "/mnt/timesketch_data/linux_4_plaso/SaaS_alerts-SIEM"),
    104: ("SaaS_alerts-SIEM - windows", None),
    105: ("SecurePayments - linux", "/mnt/timesketch_data/linux_4_plaso/SecurePayments"),
    106: ("SecurePayments - windows", None),
    107: ("SoftwareCatalog-SMPM - linux", "/mnt/timesketch_data/linux_4_plaso/SoftwareCatalog-SMPM"),
    108: ("SoftwareCatalog-SMPM - windows", None),
    109: ("Spanning - linux", "/mnt/timesketch_data/linux_4_plaso/Spanning"),
    110: ("Spanning - windows", None),
    111: ("Traverse - linux", "/mnt/timesketch_data/linux_4_plaso/Traverse"),
    112: ("Traverse - windows", None),
    113: ("Unitrends - linux", "/mnt/timesketch_data/linux_4_plaso/unitrends"),
    114: ("Unitrends - windows", None),
    115: ("Uniview - linux", "/mnt/timesketch_data/linux_4_plaso/Uniview"),
    116: ("Uniview - windows", None),
    117: ("vPenTest_vonahisec - linux", "/mnt/timesketch_data/linux_4_plaso/vPenTest_vonahisec"),
    118: ("vPenTest_vonahisec - windows", None),
    119: ("VSA10-Pulseway - linux", "/mnt/timesketch_data/linux_4_plaso/vsa-other"),
    120: ("VSA10-Pulseway - windows", None),
    121: ("VSA9 - linux", "/mnt/timesketch_data/linux_4_plaso/VSA10-Pulseway"),
    122: ("VSA9 - windows", None),
    123: ("vsa-other - linux", "/mnt/timesketch_data/linux_4_plaso/VSA9"),
    124: ("vsa-other - windows", None),
}


class TimesketchUploader:
  """Runs the official timesketch_importer CLI for uploads with CSV tracking."""

  def __init__(self, proc_env: ProcessingEnv) -> None:
    self.env = proc_env
    self.cli_path = self._resolve_cli(proc_env.timesketch_cli)
    self.tracker_csv = Path("timesketch_uploads.csv")
    self.uploaded_files: Set[str] = self._load_uploaded_files()

  def _load_uploaded_files(self) -> Set[str]:
    """Load set of already uploaded file paths from CSV."""
    uploaded = set()
    if self.tracker_csv.exists():
      try:
        with self.tracker_csv.open('r', newline='', encoding='utf-8') as f:
          reader = csv.DictReader(f)
          for row in reader:
            uploaded.add(row['relative_path'])
      except (IOError, csv.Error) as e:
        LOGGER.warning(f"Could not read upload tracker {self.tracker_csv}: {e}")
    return uploaded

  def _record_upload(self, relative_path: str, timeline_name: str, sketch_id: int, from_expected_location: bool = None) -> None:
    """Record a successful upload in the CSV tracker."""
    file_exists = self.tracker_csv.exists()
    try:
      with self.tracker_csv.open('a', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=['relative_path', 'timeline_name', 'sketch_id', 'from_expected_location'])
        if not file_exists:
          writer.writeheader()

        # Determine if file was from expected location
        expected_location = "unknown"
        if from_expected_location is not None:
          expected_location = "yes" if from_expected_location else "no"

        writer.writerow({
          'relative_path': relative_path,
          'timeline_name': timeline_name,
          'sketch_id': sketch_id,
          'from_expected_location': expected_location
        })
      self.uploaded_files.add(relative_path)
    except IOError as e:
      LOGGER.error(f"Could not write to upload tracker {self.tracker_csv}: {e}")

  def _clean_timeline_name(self, filename: str) -> str:
    """Clean up timeline name according to specified rules."""
    name = filename

    # Strip "uac-" prefix
    if name.startswith('uac-'):
      name = name[4:]

    # Strip ".tar" from ".tar.plaso" files
    if name.endswith('.tar'):
      name = name[:-4]

    return name or "unnamed_timeline"

  def _is_in_project_root(self, path_str: str) -> bool:
    """Check if file is in a project root directory (should not be uploaded)."""
    # Project roots that should not be uploaded from
    project_roots = ["/mnt/timesketch_data/linux_4_plaso", "/mnt/timesketch_data/windows_9_plaso"]

    for root in project_roots:
      # Check if file is directly in the root (e.g., /mnt/timesketch_data/linux_4_plaso/file.plaso)
      # Should be in subdirectory (e.g., /mnt/timesketch_data/linux_4_plaso/AudIT/file.plaso)
      if path_str.startswith(root + "/"):
        # Count path separators after the root
        path_after_root = path_str[len(root) + 1:]  # Remove root + "/"
        if "/" not in path_after_root:  # No subdirectory
          return True
    return False

  def upload_file(
    self,
    file_path: Path,
    *,
    data_type: str,
    sketch_id: Optional[int] = None,
    timeline_name: Optional[str] = None,
    index_name: Optional[str] = None,
    description: Optional[str] = None,
    force: bool = False,
  ) -> bool:
    """Upload a file, checking tracking first. Returns True if uploaded."""
    print(f"[DEBUG UPLOAD] Starting upload_file for {file_path}", flush=True)
    # Get a consistent path identifier for tracking
    try:
      relative_path = str(file_path.relative_to(Path.cwd()))
      print(f"[DEBUG UPLOAD] Using relative path: {relative_path}", flush=True)
    except ValueError:
      # File is not relative to cwd, use absolute path as identifier
      relative_path = str(file_path.resolve())
      print(f"[DEBUG UPLOAD] Using absolute path: {relative_path}", flush=True)

    # Skip files in project root directories (need to be sorted first)
    print(f"[DEBUG UPLOAD] Checking if in project root: {relative_path}", flush=True)
    if self._is_in_project_root(relative_path):
      print(f"[DEBUG UPLOAD] SKIPPING - in project root: {relative_path}", flush=True)
      LOGGER.info(f"Skipping file in project root (needs sorting): {relative_path}")
      return False
    print(f"[DEBUG UPLOAD] Not in project root, continuing", flush=True)

    # Check if already uploaded (unless force=True)
    print(f"[DEBUG UPLOAD] Checking if already uploaded: {relative_path in self.uploaded_files}", flush=True)
    if not force and relative_path in self.uploaded_files:
      print(f"[DEBUG UPLOAD] SKIPPING - already uploaded: {relative_path}", flush=True)
      LOGGER.info(f"Skipping already uploaded file: {relative_path}")
      return False
    print(f"[DEBUG UPLOAD] Not already uploaded, continuing", flush=True)

    sketch = self._require_sketch_id(sketch_id)
    clean_name = self._clean_timeline_name(file_path.name)

    # Use sketch mapping for timeline name if available and no explicit name provided
    mapped_tuple = SKETCH_MAPPING.get(sketch) if not timeline_name else None
    mapped_name = mapped_tuple[0] if mapped_tuple else None
    name = timeline_name or mapped_name or clean_name

    cmd = [self.cli_path]
    if self.env.timesketch_cli_debug:
      cmd.extend(["--debug", "--verbose"])
    if self.env.timesketch_cli_quick:
      cmd.append("--quick")
    if self.env.timesketch_cli_extra_args:
      cmd.extend(self.env.timesketch_cli_extra_args)

    cmd.extend(
        [
            "--sketch_id",
            str(sketch),
            "--timeline_name",
            name,
            "--data_label",
            data_type,
        ]
    )
    if index_name:
      cmd.extend(["--index_name", index_name])
    context = description or f"{data_type} upload"
    cmd.extend(["--context", context])
    cmd.append(str(file_path))

    print("[cmd] " + " ".join(shlex.quote(part) for part in cmd))
    try:
      subprocess.run(cmd, check=True)
      print(f"[+] Timesketch upload completed for {file_path.name}", flush=True)

      try:
        # Check if file was uploaded from expected location
        print(f"[+] Checking location validation...", flush=True)
        from_expected = None
        sketch_info = self.get_sketch_info(sketch)
        print(f"[+] Sketch info: {sketch_info}", flush=True)
        if sketch_info and sketch_info[1]:
          from_expected = relative_path.startswith(sketch_info[1])
          print(f"[+] Location check: {relative_path} starts with {sketch_info[1]} -> {'yes' if from_expected else 'no'}", flush=True)

        print(f"[+] Calling _record_upload...", flush=True)
        self._record_upload(relative_path, name, sketch, from_expected)
        print(f"[+] Recorded upload in tracking file", flush=True)
        return True
      except Exception as inner_e:
        print(f"[!] Exception in post-upload logic: {inner_e}", flush=True)
        import traceback
        traceback.print_exc()
        raise
    except subprocess.CalledProcessError as exc:  # pragma: no cover
      LOGGER.error("Timesketch CLI upload failed for %s", file_path)
      raise RuntimeError(
          f"timesketch_importer failed (exit={exc.returncode}). See terminal output."
      ) from exc
    except Exception as e:
      print(f"[!] Unexpected error after upload: {e}", flush=True)
      raise

  def upload_directory(
    self,
    directory: Path,
    *,
    data_type: str,
    sketch_id: Optional[int] = None,
    recursive: bool = True,
    force: bool = False,
  ) -> int:
    """Upload all .plaso files in a directory. Returns count of uploaded files."""
    if not directory.exists() or not directory.is_dir():
      raise ValueError(f"Directory does not exist: {directory}")

    # Check if this matches expected path for the sketch
    if sketch_id:
      sketch_info = self.get_sketch_info(sketch_id)
      if sketch_info and sketch_info[1]:
        expected_path = Path(sketch_info[1])
        try:
          actual_relative = directory.relative_to(Path.cwd())
          if str(actual_relative) != sketch_info[1].lstrip('/'):
            LOGGER.info(f"Note: Uploading from {actual_relative}, expected path for sketch {sketch_id} is {sketch_info[1]}")
        except ValueError:
          # directory is not relative to cwd, show absolute paths
          LOGGER.info(f"Note: Uploading from {directory}, expected path for sketch {sketch_id} is {expected_path}")

    uploaded_count = 0

    # Find all .plaso files
    pattern = "**/*.plaso" if recursive else "*.plaso"
    for plaso_file in directory.glob(pattern):
      if plaso_file.is_file():
        try:
          # Check if file is in project root before attempting upload
          try:
            relative_path = str(plaso_file.relative_to(Path.cwd()))
          except ValueError:
            relative_path = str(plaso_file.resolve())

          if self._is_in_project_root(relative_path):
            LOGGER.info(f"Skipping file in project root (needs sorting): {relative_path}")
            continue

          if self.upload_file(
            plaso_file,
            data_type=data_type,
            sketch_id=sketch_id,
            force=force
          ):
            uploaded_count += 1
        except Exception as e:
          LOGGER.error(f"Failed to upload {plaso_file}: {e}")
          continue

    LOGGER.info(f"Directory upload complete. Uploaded {uploaded_count} new files from {directory}")
    return uploaded_count

  def upload_sketch_directory(
    self,
    sketch_id: int,
    *,
    data_type: str,
    recursive: bool = True,
    force: bool = False,
  ) -> int:
    """Upload all .plaso files from the expected directory for a sketch."""
    sketch_info = self.get_sketch_info(sketch_id)
    if not sketch_info or not sketch_info[1]:
      raise ValueError(f"No relative path defined for sketch {sketch_id}")

    directory = Path(sketch_info[1])
    if not directory.exists():
      LOGGER.warning(f"Expected directory {directory} for sketch {sketch_id} does not exist")
      return 0

    return self.upload_directory(
      directory,
      data_type=data_type,
      sketch_id=sketch_id,
      recursive=recursive,
      force=force
    )

  @classmethod
  def update_sketch_mapping(cls, mapping: Dict[int, Tuple[str, Optional[str]]]) -> None:
    """Update the sketch ID to (timeline_name, relative_path) mapping."""
    global SKETCH_MAPPING
    SKETCH_MAPPING.update(mapping)

  @classmethod
  def get_sketch_info(cls, sketch_id: int) -> Optional[Tuple[str, Optional[str]]]:
    """Get the timeline name and relative path for a sketch ID."""
    return SKETCH_MAPPING.get(sketch_id)

  def _require_sketch_id(self, preferred: Optional[int]) -> int:
    candidates = (
        preferred,
        self.env.windows_sketch_id,
        self.env.linux_sketch_id,
        self.env.macos_sketch_id,
        self.env.other_sketch_id,
    )
    for candidate in candidates:
      if candidate:
        return candidate
    raise ValueError(
        "Specify --sketch-id or set one of TS_WINDOWS_SKETCH_ID, TS_LINUX_SKETCH_ID, "
        "TS_MACOS_SKETCH_ID, or TS_OTHER_SKETCH_ID."
    )

  @staticmethod
  def _resolve_cli(candidate: str) -> str:
    path = Path(candidate)
    if path.exists():
      return str(path)
    resolved = shutil.which(candidate)
    if resolved:
      return resolved
    raise FileNotFoundError(
        f"timesketch importer CLI '{candidate}' not found. "
        "Install it or set TS_TIMESKETCH_CLI."
    )

