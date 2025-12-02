from __future__ import annotations

import logging
import re
import secrets
from dataclasses import dataclass
from typing import Optional

from .env import ProcessingEnv

try:  # pragma: no cover - optional dependency is validated at runtime
  from timesketch_api_client import client as ts_client
except ImportError as exc:  # pragma: no cover
  ts_client = None
  _IMPORT_ERROR = exc


LOGGER = logging.getLogger(__name__)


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
    if ts_client is None:  # pragma: no cover - handled during execution
      raise RuntimeError(
          "timesketch-api-client is required for OpenSearch uploads. "
          "Install it via processing/install_prereqs.sh."
      ) from _IMPORT_ERROR

    self.env = env
    password = (env.timesketch_password or env.timesketch_token or "").strip()
    username = (env.timesketch_username or "").strip()

    if env.timesketch_auth_mode in {"userpass", "oauth"} and not username:
      raise ValueError(
          "TS_TIMESKETCH_USERNAME must be set when TS_TIMESKETCH_AUTH_MODE "
          f"is {env.timesketch_auth_mode}."
      )

    if not password:
      raise ValueError(
          "TS_TIMESKETCH_PASSWORD (or TS_TIMESKETCH_TOKEN) is required for "
          "Timesketch API interactions."
      )

    self._api = ts_client.TimesketchApi(
        host_uri=env.timesketch_url,
        username=username,
        password=password,
        verify=env.verify_ssl,
        auth_mode=env.timesketch_auth_mode,
        client_id=env.timesketch_client_id or "",
        client_secret=env.timesketch_client_secret or "",
    )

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

    sketch = self._api.get_sketch(sketch_id)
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
          sketch=sketch,
          timeline_name=timeline_name,
          display_index_name=timeline_name,
          es_index_name=safe_index_name,
          provider=provider,
          context=context,
          data_label=data_label,
      )

  def _manual_registration(
      self,
      *,
      sketch,
      timeline_name: str,
      display_index_name: str,
      es_index_name: str,
      provider: str,
      context: str,
      data_label: str,
  ) -> TimelineRegistration:
    searchindex = self._api.create_searchindex(display_index_name, es_index_name)
    searchindex_obj = self._api.get_searchindex(searchindex.id)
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
    index_obj = self._api.get_searchindex(searchindex_id)
    LOGGER.info("Marking searchindex %s as ready", searchindex_id)
    index_obj.status = "ready"

  @staticmethod
  def _generate_index_name(timeline_name: str) -> str:
    base = timeline_name.lower()
    base = re.sub(r"[^a-z0-9]+", "-", base).strip("-")
    if not base:
      base = "timeline"
    suffix = secrets.token_hex(4)
    candidate = f"{base[:40]}-{suffix}"
    return candidate

