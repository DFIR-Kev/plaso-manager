from __future__ import annotations

from typing import List, Optional

from processing.parsers.teamcity.extractors.base import Extractor, ExtractorResult


class ExtractorRegistry:
    def __init__(self) -> None:
        self._extractors: List[Extractor] = []

    def register(self, extractor: Extractor) -> None:
        self._extractors.append(extractor)

    def match(self, message: str) -> Optional[ExtractorResult]:
        for extractor in self._extractors:
            result = extractor.try_extract(message)
            if result:
                return result
        return None
