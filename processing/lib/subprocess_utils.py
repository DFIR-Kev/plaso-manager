from __future__ import annotations

import os
import shlex
import subprocess
from pathlib import Path
from typing import IO, Iterable, List, Optional, Sequence, Union

import shutil
from .env import ProcessingEnv

Command = Union[str, Sequence[str]]


class CommandError(RuntimeError):
  pass


class CommandRunner:
  """Utility wrapper for invoking external tools with optional dry-run mode."""

  def __init__(self, dry_run: bool = False, env: Optional[dict] = None) -> None:
    self.dry_run = dry_run
    self.base_env = env or os.environ.copy()

  def run(
      self,
      cmd: Command,
      *,
      cwd: Optional[Union[str, Path]] = None,
      env: Optional[dict] = None,
      capture_output: bool = False,
      check: bool = True,
      stdin: Optional[Union[int, IO[bytes]]] = None,
      input_data: Optional[bytes] = None,
  ) -> subprocess.CompletedProcess:
    args = self._normalize(cmd)
    merged_env = self.base_env.copy()
    if env:
      merged_env.update(env)

    print(f"[cmd] {' '.join(shlex.quote(str(a)) for a in args)}")
    if self.dry_run:
      return subprocess.CompletedProcess(args=args, returncode=0, stdout=b"", stderr=b"")

    if stdin is not None and input_data is not None:
      raise ValueError("Cannot provide both stdin and input_data.")

    result = subprocess.run(
        args,
        cwd=str(cwd) if cwd else None,
        env=merged_env,
        capture_output=capture_output,
        text=False,
        check=False,
        stdin=stdin,
        input=input_data,
    )
    if check and result.returncode != 0:
      raise CommandError(
          f"Command failed ({result.returncode}): {' '.join(args)}\n"
          f"stdout: {result.stdout}\n"
          f"stderr: {result.stderr}"
      )
    return result

  def run_plaso(
      self,
      tool: str,
      args: Iterable[str],
      *,
      proc_env: ProcessingEnv,
      cwd: Optional[Union[str, Path]] = None,
  ) -> None:
    wrapper = os.environ.get("PLASO_WRAPPER", "plaso-docker.sh")
    if not shutil.which(wrapper):
      raise CommandError(
          f"{wrapper} not found in PATH. Run processing/install_prereqs.sh first."
      )
    plaso_cmd: List[str] = [wrapper, tool]
    plaso_cmd.extend(args)
    extra_env = {
        "TS_LOG2TIMELINE_IMAGE": proc_env.log2timeline_image,
        "TS_DATA_ROOT": str(proc_env.data_root),
        "TS_TEMP_ROOT": str(proc_env.temp_root),
    }
    self.run(plaso_cmd, cwd=cwd, env=extra_env)

  def _normalize(self, cmd: Command) -> List[str]:
    if isinstance(cmd, str):
      return shlex.split(cmd)
    return [str(part) for part in cmd]


def ensure_exists(path: Optional[Union[str, Path]], description: str) -> Path:
  if not path:
    raise FileNotFoundError(f"{description} path not provided.")
  candidate = Path(path)
  if not candidate.exists():
    raise FileNotFoundError(f"{description} not found at {candidate}")
  return candidate


