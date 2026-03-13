from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Dict

from processing.parsers.teamcity.extractors.teamcity_server_v1 import (
    build_registry,
    postprocess_fields,
)
from processing.parsers.teamcity.model import FileContext, base_event

BASE_RE = re.compile(
    r"""
^\[
(?P<dt>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2},\d{3})
\]\s+
(?P<level>[A-Z]+)
\s+-\s+
(?P<logger>.+?)
\s+-\s+
(?P<msg>.*)
$
""",
    re.VERBOSE,
)

_REGISTRY = build_registry()


def _parse_teamcity_dt(dt_raw: str, assume_local_tz: bool = True) -> str:
    dt = datetime.strptime(dt_raw, "%Y-%m-%d %H:%M:%S,%f")
    if dt.tzinfo is None:
        if assume_local_tz:
            local_tz = datetime.now().astimezone().tzinfo
            dt = dt.replace(tzinfo=local_tz)
        else:
            dt = dt.replace(tzinfo=timezone.utc)
    dt_utc = dt.astimezone(timezone.utc)
    return dt_utc.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_line(
    raw_line: str,
    filectx: FileContext,
    *,
    assume_local_tz: bool = True,
) -> Dict[str, Any]:
    raw_line = raw_line.rstrip("\n")
    match = BASE_RE.match(raw_line)
    if not match:
        evt = base_event(
            datetime_iso=datetime.now(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            datetime_raw="",
            timestamp_desc="TeamCity Server Log Entry",
            message=raw_line,
            level=None,
            logger=None,
            thread=None,
            filectx=filectx,
        )
        evt["event_type"] = "UNPARSED"
        evt["parse_error"] = "header_regex_no_match"
        return evt

    dt_raw = match.group("dt")
    level = match.group("level")
    logger = match.group("logger").strip()
    msg = match.group("msg")

    dt_iso = _parse_teamcity_dt(dt_raw, assume_local_tz=assume_local_tz)

    evt = base_event(
        datetime_iso=dt_iso,
        datetime_raw=dt_raw,
        timestamp_desc="TeamCity Server Log Entry",
        message=msg,
        level=level,
        logger=logger,
        thread=None,
        filectx=filectx,
    )

    result = _REGISTRY.match(msg)
    if not result:
        return evt

    evt["event_type"] = result.event_type
    fields = postprocess_fields(result.fields)

    for key in (
        "build_id",
        "build_number",
        "task_id",
        "agent_id",
        "build_promotion_id",
        "queue_item_id",
        "related_build_id",
    ):
        if key in fields:
            try:
                fields[key] = int(fields[key])
            except Exception:
                pass

    for key in ("finish_date", "start_date"):
        if key in fields and isinstance(fields[key], str):
            try:
                fields[key] = _parse_teamcity_dt(
                    fields[key].strip(), assume_local_tz=assume_local_tz
                )
            except Exception:
                pass

    evt.update(fields)
    return evt
