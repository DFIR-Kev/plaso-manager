from __future__ import annotations

import logging
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from typing import Callable, Optional

from .env import PROCESSING_DIR, ProcessingEnv

try:  # pragma: no cover - optional dependency is validated at runtime
  from timesketch_api_client import client as ts_client  # type: ignore[import-untyped]
  from timesketch_api_client import config as ts_config  # type: ignore[import-untyped]
except ImportError as exc:  # pragma: no cover
  ts_client = None
  ts_config = None
  _IMPORT_ERROR = exc


LOGGER = logging.getLogger(__name__)
RESET_SCRIPT = PROCESSING_DIR / "tools" / "reset_timesketch_auth.py"
RESET_PASSWORD_ENV = "TS_PASSWORD_FOR_RESET"
AUTH_FAILURE_STRINGS = (
    "Unable to JSON decode the Timesketch API response",
    "Not able to determine encryption key from config",
    "The CSRF token has expired",
    "CSRF token has expired",
    "Unknown format code 's'",
)


@dataclass
class TimelineRegistration:
  """Return value for newly created Timesketch timelines."""

  sketch_id: int
  timeline_id: int
  timeline_name: str
  index_name: str
  searchindex_id: int
  datasource_id: Optional[int]


class TimesketchApiHelper:
  """Wrapper around timesketch_api_client for OpenSearch uploads."""


  def __init__(self, env: ProcessingEnv) -> None:
    if ts_client is None or ts_config is None:  # pragma: no cover - handled during execution
      raise RuntimeError(
          "timesketch-api-client is required for OpenSearch uploads. "
          "Install it via processing/install_prereqs.sh."
      ) from _IMPORT_ERROR

    self.env = env
    self._client: Optional[ts_client.TimesketchApi] = None


  def get_client(self):
    """Return an authenticated Timesketch API client."""
    return self._ensure_client()

  def register_opensearch_timeline(
      self,
      *,
      sketch_id: int,
      timeline_name: str,
      index_name: Optional[str] = None,
      provider: str = "Timesketch processing pipeline",
      context: str = "plaso opensearch ingestion",
      data_label: str = "OpenSearch",
  ) -> TimelineRegistration:
    """Create a Timesketch searchindex/timeline for a future psort ingest."""
    if not sketch_id:
      raise ValueError("sketch_id is required.")

    def _operation() -> TimelineRegistration:
      client = self._ensure_client()
      sketch = client.get_sketch(sketch_id)
      safe_index_name = index_name or self._generate_index_name(timeline_name)

      LOGGER.info(
          "Registering OpenSearch index '%s' for sketch %s (timeline=%s)",
          safe_index_name,
          sketch_id,
          timeline_name,
      )

      try:
        timeline = sketch.generate_timeline_from_es_index(
            es_index_name=safe_index_name,
            name=timeline_name,
            index_name=safe_index_name,
            provider=provider,
            context=context,
            data_label=data_label,
            status="processing",
        )
        datasource_id = self._extract_datasource_id(timeline)
        searchindex_id = timeline.index.id
        return TimelineRegistration(
            sketch_id=sketch_id,
            timeline_id=timeline.id,
            timeline_name=timeline_name,
            index_name=safe_index_name,
            searchindex_id=searchindex_id,
            datasource_id=datasource_id,
        )
      except ValueError as exc:
        if "missing required fields" not in str(exc):
          raise
        LOGGER.warning(
            "OpenSearch index %s is empty; skipping field validation and "
            "registering timeline manually.",
            safe_index_name,
        )
        return self._manual_registration(
            client=client,
            sketch=sketch,
            timeline_name=timeline_name,
            display_index_name=timeline_name,
            es_index_name=safe_index_name,
            provider=provider,
            context=context,
            data_label=data_label,
        )

    return self._call_with_retry(_operation)

  def _manual_registration(
      self,
      *,
      client,
      sketch,
      timeline_name: str,
      display_index_name: str,
      es_index_name: str,
      provider: str,
      context: str,
      data_label: str,
  ) -> TimelineRegistration:
    searchindex = client.create_searchindex(display_index_name, es_index_name)
    searchindex_obj = client.get_searchindex(searchindex.id)
    searchindex_obj.status = "processing"
    timeline = sketch.create_timeline(searchindex.id, timeline_name)
    datasource = sketch.create_datasource(
        timeline.id,
        provider=provider,
        context=context,
        data_label=data_label,
    )
    datasource_id = datasource.get("id") if isinstance(datasource, dict) else None
    return TimelineRegistration(
        sketch_id=sketch.id,
        timeline_id=timeline.id,
        timeline_name=timeline_name,
        index_name=es_index_name,
        searchindex_id=searchindex.id,
        datasource_id=datasource_id,
    )

  @staticmethod
  def _extract_datasource_id(timeline) -> Optional[int]:
    try:
      data_sources = timeline.data_sources
    except Exception:  # pragma: no cover - defensive logging
      return None
    if not data_sources:
      return None
    return data_sources[-1].get("id")

  def mark_index_ready(self, searchindex_id: int) -> None:
    """Set the SearchIndex status to ready after ingestion completes."""
    if not searchindex_id:
      return

    def _operation() -> None:
      client = self._ensure_client()
      index_obj = client.get_searchindex(searchindex_id)
      LOGGER.info("Marking searchindex %s as ready", searchindex_id)
      index_obj.status = "ready"

    self._call_with_retry(_operation)

  @staticmethod
  def _generate_index_name(timeline_name: str) -> str:
    base = (timeline_name or "").strip().lower()
    if base.startswith("uac-"):
      base = base[4:]
    base = re.sub(r"[^a-z0-9]+", "-", base).strip("-")
    if not base:
      base = "timeline"
    # Keep names reasonably short for OpenSearch while remaining deterministic.
    return base[:80]

  def refresh_auth(self) -> None:
    """Previously forced an auth reset; now a no-op to avoid prompts."""
    LOGGER.info("Skipping Timesketch auth refresh; using existing credentials.")

  def _ensure_client(self):
    if self._client is None:
      # Avoid invoking auth reset helper to prevent interactive prompts; rely on existing token/rc.
      self._client = self._call_with_retry(self._new_client)
    return self._client

  def _new_client(self):
    return ts_config.get_client()

  def _call_with_retry(self, func: Callable):
    attempts = 0
    while True:
      try:
        return func()
      except Exception as exc:  # pragma: no cover - defensive logging
        attempts += 1
        if attempts > 1 or not self._should_reset_auth(exc):
          raise
        LOGGER.warning(
            "Timesketch API error detected (%s); not running auth reset helper to avoid prompts.",
            exc,
        )
        raise

  def _should_reset_auth(self, exc: Exception) -> bool:
    message = str(exc)
    return any(token in message for token in AUTH_FAILURE_STRINGS)

  def _reset_auth(self) -> None:
    # Disabled to avoid interactive prompts; rely on existing token/config.
    raise RuntimeError("Timesketch auth reset helper disabled in this pipeline to avoid prompts.")

