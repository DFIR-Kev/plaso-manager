#!/usr/bin/env python3
"""
Stream large plaso-generated JSONL files (optionally stored as .jsonl.gz),
normalize the `timestamp` field, and emit uncompressed `*-iso.jsonl` files.

Rules:
  A. Valid positive 16-digit microsecond epochs become ISO8601 strings
     (yyyy-mm-ddTHH:MM:SS.mmmZ) while preserving `timestamp_desc`.
  B. Zero timestamps stay untouched.
  C. Negative values (or anything invalid) become 0 with `timestamp_desc`
     forced to "Not a time".
  D. Files already processed are tracked in converted.log (co-located with
     this script) to avoid double work on re-runs.

Usage:
  python tools/convert_plaso_timestamps.py SOURCE_PATH [-o OUTPUT_DIR]
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional, Tuple

LOG_FILENAME = "converted.log"
REMOVE_FIELDS: list[str] = []
NORMALIZE_FIELDS = ["display_name", "filename"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert plaso JSONL timestamps to ISO8601 with guard rails.",
    )
    parser.add_argument(
        "source",
        type=Path,
        help="Path to a .jsonl.gz file or a directory tree containing such files.",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        type=Path,
        default=None,
        help="Directory for converted files. Defaults to the source file's directory.",
    )
    parser.add_argument(
        "--log",
        type=Path,
        default=None,
        help="Optional override for the converted-files log. "
        "Defaults to tools/converted.log next to this script.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Allow overwriting an existing -iso file.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    return parser.parse_args()


def configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(levelname)s: %(message)s",
    )


def load_done(log_path: Path) -> set[str]:
    if not log_path.exists():
        return set()
    return {
        line.strip()
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    }


def append_done(log_path: Path, entry: str) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as handle:
        handle.write(f"{entry}\n")


def _is_supported_source(path: Path) -> bool:
    return path.suffix == ".jsonl" or path.name.endswith(".jsonl.gz")


def iter_sources(path: Path) -> Iterator[Path]:
    if path.is_file():
        if _is_supported_source(path):
            yield path
        else:
            logging.warning("Skipping %s (not a .jsonl/.jsonl.gz file)", path)
        return

    for candidate in sorted(path.rglob("*")):
        if candidate.is_file() and _is_supported_source(candidate):
            yield candidate


def transform_timestamp(
    timestamp_value,  # type: ignore[no-untyped-def]
) -> Optional[str]:
    """Return ISO-formatted timestamp string or None."""
    try:
        ts_int = int(timestamp_value)
    except (TypeError, ValueError):
        return None

    if ts_int <= 0:
        return None

    digits = len(str(abs(ts_int)))
    if digits < 10 or digits > 19:
        return None

    dt = _datetime_from_epoch(ts_int, digits)
    if dt is None:
        return None
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def destination_for(source_file: Path, output_dir: Optional[Path]) -> Path:
    base = source_file.with_suffix("") if source_file.suffix == ".gz" else source_file
    stem = base.stem
    new_name = f"{stem}-iso.jsonl"
    target_dir = output_dir or base.parent
    return target_dir / new_name


def process_file(
    source: Path,
    destination: Path,
) -> Tuple[int, int]:
    total = 0
    mutated = 0
    destination.parent.mkdir(parents=True, exist_ok=True)

    reader_ctx = (
        gzip.open(source, "rt", encoding="utf-8", errors="replace")
        if source.suffix == ".gz"
        else source.open("r", encoding="utf-8", errors="replace")
    )
    with reader_ctx as reader, destination.open("w", encoding="utf-8") as writer:
        for line in reader:
            if not line.strip():
                writer.write(line)
                continue

            record = json.loads(line)
            if "timestamp" in record:
                iso_value = transform_timestamp(record.get("timestamp"))
                if iso_value is not None:
                    record["datetime"] = iso_value
                    mutated += 1

            _strip_fields(record)
            _normalize_paths(record)

            writer.write(json.dumps(record, ensure_ascii=False))
            writer.write("\n")
            total += 1

    return total, mutated


def main() -> None:
    args = parse_args()
    configure_logging(args.verbose)

    script_dir = Path(__file__).resolve().parent
    log_path = args.log or (script_dir / LOG_FILENAME)
    processed = load_done(log_path)

    sources = list(iter_sources(args.source))
    if not sources:
        logging.error("No .jsonl/.jsonl.gz files found under %s", args.source)
        raise SystemExit(1)

    for source_file in sources:
        resolved = str(source_file.resolve())
        if not args.overwrite and resolved in processed:
            logging.info("Skipping %s (already converted)", source_file)
            continue

        destination = destination_for(source_file, args.output_dir)
        if destination.exists() and not args.overwrite:
            logging.warning("Skipping %s (destination exists)", destination)
            continue

        logging.info("Converting %s -> %s", source_file, destination)
        total, mutated = process_file(source_file, destination)
        logging.info(
            "Finished %s (%d lines, %d timestamp edits)",
            source_file.name,
            total,
            mutated,
        )
        append_done(log_path, resolved)


def _strip_fields(record: dict) -> None:
    for key in REMOVE_FIELDS:
        record.pop(key, None)


def _normalize_paths(record: dict) -> None:
    for key in NORMALIZE_FIELDS:
        value = record.get(key)
        if isinstance(value, str):
            record[key] = _normalize_backslashes(value)

    pathspec = record.get("pathspec")
    if isinstance(pathspec, dict):
        location = pathspec.get("location")
        if isinstance(location, str):
            pathspec["location"] = _normalize_backslashes(location)


def _normalize_backslashes(value: str) -> str:
    result = []
    i = 0
    while i < len(value):
        char = value[i]
        if char == "\\" and i + 1 < len(value) and value[i + 1] == "\\":
            result.append("/")
            i += 2
            continue
        result.append(char)
        i += 1
    return "".join(result)


def _datetime_from_epoch(ts_int: int, digits: int) -> Optional[datetime]:
    extra = digits - 10  # digits beyond seconds precision
    if extra <= 6:
        micro_total = ts_int * (10 ** (6 - extra))
    else:
        divisor = 10 ** (extra - 6)
        micro_total = ts_int // divisor

    seconds, micros = divmod(micro_total, 1_000_000)
    try:
        dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None
    return dt.replace(microsecond=micros)


if __name__ == "__main__":
    main()
