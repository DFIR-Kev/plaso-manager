from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional


@dataclass(frozen=True)
class FileContext:
    log_source: str
    log_file: str
    log_offset: int
    parser: str = "teamcity_serverlog"
    parser_version: str = "1.0"


def base_event(
    *,
    datetime_iso: str,
    datetime_raw: str,
    timestamp_desc: str,
    message: str,
    level: Optional[str],
    logger: Optional[str],
    thread: Optional[str],
    filectx: FileContext,
) -> Dict[str, Any]:
    return {
        "datetime": datetime_iso,
        "datetime_raw": datetime_raw,
        "timestamp_desc": timestamp_desc,
        "message": message,
        "log_source": filectx.log_source,
        "log_file": filectx.log_file,
        "log_offset": filectx.log_offset,
        "parser": filectx.parser,
        "parser_version": filectx.parser_version,
        "level": level,
        "logger": logger,
        "thread": thread,
        "event_type": "UNPARSED",
    }
