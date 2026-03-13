from __future__ import annotations

from pathlib import Path
from typing import Iterable

from processing.parsers.teamcity.model import FileContext
from processing.parsers.teamcity.output import write_jsonl
from processing.parsers.teamcity.parse import parse_line
from processing.parsers.teamcity.reader import iter_log_lines


def _generate_events(
    input_path: Path,
    *,
    glob_pattern: str,
    chronological: bool,
    assume_local_tz: bool,
    log_source: str,
) -> Iterable[dict]:
    for log_line in iter_log_lines(
        input_path, glob_pattern=glob_pattern, chronological=chronological
    ):
        filectx = FileContext(
            log_source=log_source,
            log_file=log_line.path.name,
            log_offset=log_line.offset,
        )
        yield parse_line(log_line.text, filectx, assume_local_tz=assume_local_tz)


def parse_logs(
    *,
    input_path: Path,
    output_path: Path,
    glob_pattern: str = "teamcity-server.log*",
    chronological: bool = True,
    assume_local_tz: bool = True,
    log_source: str = "teamcity-server",
) -> int:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output_path.open("w", encoding="utf-8") as fp:
        for event in _generate_events(
            input_path,
            glob_pattern=glob_pattern,
            chronological=chronological,
            assume_local_tz=assume_local_tz,
            log_source=log_source,
        ):
            write_jsonl([event], fp)
            count += 1
    return count
