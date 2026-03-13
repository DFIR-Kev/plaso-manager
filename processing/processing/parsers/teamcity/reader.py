from __future__ import annotations

from dataclasses import dataclass
import glob
from pathlib import Path
from typing import Iterator, List, Tuple


@dataclass(frozen=True)
class LogLine:
    path: Path
    offset: int
    text: str


def _sort_teamcity_logs(paths: List[Path], chronological: bool) -> List[Path]:
    def key(path: Path) -> Tuple[int, str]:
        name = path.name
        parts = name.rsplit(".", 1)
        if len(parts) == 2 and parts[1].isdigit():
            return (int(parts[1]), name)
        return (-1, name)

    with_suffix = sorted(paths, key=key)
    if chronological:
        numbered = [p for p in with_suffix if key(p)[0] != -1]
        current = [p for p in with_suffix if key(p)[0] == -1]
        return list(reversed(numbered)) + current
    return _current_first(with_suffix)


def _current_first(paths: List[Path]) -> List[Path]:
    current = [p for p in paths if p.name.endswith("teamcity-server.log")]
    numbered = [p for p in paths if p not in current]
    return current + numbered


def iter_log_lines(
    input_path: Path,
    glob_pattern: str = "teamcity-server.log*",
    chronological: bool = True,
) -> Iterator[LogLine]:
    if input_path.is_dir():
        paths = [Path(p) for p in glob.glob(str(input_path / glob_pattern))]
    else:
        paths = [input_path]

    paths = [p for p in paths if p.is_file()]
    if not paths:
        return

    if input_path.is_dir():
        paths = _sort_teamcity_logs(paths, chronological=chronological)

    for path in paths:
        with path.open("rb") as handle:
            offset = 0
            for raw in handle:
                try:
                    line = raw.decode("utf-8", errors="replace").rstrip("\n")
                except Exception:
                    line = str(raw)
                yield LogLine(path=path, offset=offset, text=line)
                offset += len(raw)
