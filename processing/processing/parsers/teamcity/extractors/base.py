from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional, Pattern


@dataclass(frozen=True)
class ExtractorResult:
    event_type: str
    fields: Dict[str, Any]


@dataclass(frozen=True)
class Extractor:
    name: str
    event_type: str
    pattern: Pattern[str]

    def try_extract(self, message: str) -> Optional[ExtractorResult]:
        match = self.pattern.search(message)
        if not match:
            return None
        fields = {key: value for key, value in match.groupdict().items() if value}
        return ExtractorResult(event_type=self.event_type, fields=fields)
