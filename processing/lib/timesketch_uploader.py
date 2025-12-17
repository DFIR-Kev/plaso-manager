from __future__ import annotations

import logging
import shlex
import shutil
import subprocess
from pathlib import Path
from typing import Optional

from .env import ProcessingEnv


LOGGER = logging.getLogger(__name__)


class TimesketchUploader:
  """Runs the official timesketch_importer CLI for uploads."""

  def __init__(self, proc_env: ProcessingEnv) -> None:
    self.env = proc_env
    self.cli_path = self._resolve_cli(proc_env.timesketch_cli)

  def upload_file(
      self,
      file_path: Path,
      *,
      data_type: str,
      sketch_id: Optional[int] = None,
      timeline_name: Optional[str] = None,
      index_name: Optional[str] = None,
      description: Optional[str] = None,
  ) -> None:
    sketch = self._require_sketch_id(sketch_id)
    name = timeline_name or file_path.stem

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
    except subprocess.CalledProcessError as exc:  # pragma: no cover
      LOGGER.error("Timesketch CLI upload failed for %s", file_path)
      raise RuntimeError(
          f"timesketch_importer failed (exit={exc.returncode}). See terminal output."
      ) from exc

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

