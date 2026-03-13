from __future__ import annotations

import json
from typing import Any, Dict, Iterable, TextIO


def write_jsonl(events: Iterable[Dict[str, Any]], fp: TextIO) -> None:
    for event in events:
        fp.write(json.dumps(event, ensure_ascii=False) + "\n")
