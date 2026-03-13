"""Plaso text plugin skeleton for TeamCity server logs.

This module reuses the TeamCity parser logic to keep the extraction consistent
with JSONL exports. Wire this into your Plaso environment to emit events.
"""

from __future__ import annotations

try:
    from plaso.parsers import text_parser
    from plaso.parsers.text_plugins import interface
except Exception:  # pragma: no cover
    text_parser = None
    interface = object

from processing.parsers.teamcity.model import FileContext
from processing.parsers.teamcity.parse import parse_line


class TeamCityServerLogEventData(object):
    """EventData container (Plaso-style). Adjust base class for your version."""

    DATA_TYPE = "teamcity:serverlog:entry"

    def __init__(self):
        super().__init__()
        self.level = None
        self.logger = None
        self.message = None
        self.event_type = None

        self.build_id = None
        self.build_number = None
        self.build_type_id = None
        self.bt_id = None
        self.branch = None
        self.agent_name = None
        self.agent_id = None
        self.trigger_id = None
        self.vcs_name = None
        self.trigger_type = None


class TeamCityServerLogTextPlugin(interface.TextPlugin):
    """Plaso text plugin for teamcity-server.log*."""

    NAME = "teamcity_serverlog"
    DATA_FORMAT = "TeamCity Server Log"
    _LINE_START = "["

    def Process(self, parser_mediator, text_reader):  # pylint: disable=invalid-name
        file_entry = getattr(parser_mediator, "file_entry", None)
        log_file = getattr(file_entry, "name", "teamcity-server.log") if file_entry else "teamcity-server.log"

        for idx, line in enumerate(text_reader.lines):
            if not line or not line.startswith(self._LINE_START):
                continue

            filectx = FileContext(
                log_source="teamcity-server",
                log_file=str(log_file),
                log_offset=idx,
            )
            evt = parse_line(line, filectx)
            dt_iso = evt.get("datetime")
            if not dt_iso:
                continue

            # TODO: Convert dt_iso to a Plaso timestamp for your version.
            # TODO: Create event object and emit via parser_mediator.
            _ = dt_iso
            _ = evt


if text_parser:
    text_parser.TextLogParser.RegisterTextPlugin(TeamCityServerLogTextPlugin)
