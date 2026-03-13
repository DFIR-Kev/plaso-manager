from __future__ import annotations

import re

from processing.parsers.teamcity.extractors.base import Extractor
from processing.parsers.teamcity.extractors.registry import ExtractorRegistry


def build_registry() -> ExtractorRegistry:
    registry = ExtractorRegistry()

    registry.register(
        Extractor(
            name="finish_build_task_created",
            event_type="BUILD_FINISH_TASK_CREATED",
            pattern=re.compile(
                r"finish build task for the build:\s+#(?P<build_number>\d+)\s+"
                r"\{build id=(?P<build_id>\d+),\s*buildTypeId=(?P<build_type_id>[^}]+)\}.*?"
                r"SubmittedTaskImpl\{myId=(?P<task_id>\d+),\s*myTaskType=(?P<task_type>[^,]+),\s*"
                r"myTaskIdentity=(?P<task_identity>[^,]+).*?myTaskState=\d+\s+\((?P<task_state>[^)]+)\)",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="build_finish_scheduled",
            event_type="BUILD_FINISH_SCHEDULED",
            pattern=re.compile(
                r"Build scheduled for finishing:\s+#(?P<build_number>\d+)\s+"
                r"\{build id=(?P<build_id>\d+),\s*buildTypeId=(?P<build_type_id>[^}]+)\}",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="build_finish_started",
            event_type="BUILD_FINISH_STARTED",
            pattern=re.compile(
                r"Start execution of build finishing:\s+#(?P<build_number>\d+)\s+"
                r"\{build id=(?P<build_id>\d+),\s*buildTypeId=(?P<build_type_id>[^}]+)\}",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="build_finish_indexing",
            event_type="BUILD_FINISH_INDEXING",
            pattern=re.compile(
                r"Indexing finishing build:\s+#(?P<build_number>\d+)\s+"
                r"\{build id=(?P<build_id>\d+),\s*buildTypeId=(?P<build_type_id>[^}]+)\}",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="build_history_created",
            event_type="BUILD_HISTORY_CREATED",
            pattern=re.compile(
                r"Created build history entry;\s*build id:\s*(?P<build_id>\d+),\s*"
                r"finish date:\s*(?P<finish_date>[\d\-:\.\s]+)",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="build_promotion_stored",
            event_type="BUILD_PROMOTION_STORED",
            pattern=re.compile(
                r"Build promotion\s+\{id=(?P<build_promotion_id>\d+),\s*"
                r"configuration=\{id=(?P<build_type_path>[^}]+)\}\}\s+stored in the database",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="queue_item_inserted",
            event_type="BUILD_QUEUED",
            pattern=re.compile(
                r"New item\s+Queued build\s+\{item id=(?P<queue_item_id>\d+),\s*"
                r"promotion=Build promotion\s+\{id=(?P<build_promotion_id>\d+),\s*"
                r"configuration=\{id=(?P<build_type_path>[^}]+)\}\}\}",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="build_added_to_queue",
            event_type="QUEUE_ADD",
            pattern=re.compile(
                r"Build added to queue;.*Build promotion\s+\{id=(?P<build_promotion_id>\d+),\s*"
                r"configuration=\{id=(?P<build_type_path>[^}]+)\},\s*branch=(?P<branch>[^,]+),"
                r".*?creatorNodeId=\"(?P<creator_node_id>[^\"]+)\".*?\}"
                r".*?triggerId='(?P<trigger_id>[^']+)'.*?vcsName='(?P<vcs_name>[^']+)'.*?"
                r"buildId='(?P<related_build_id>\d+)'.*?type='(?P<trigger_type>[^']+)'",
                re.IGNORECASE,
            ),
        )
    )

    registry.register(
        Extractor(
            name="build_finished",
            event_type="BUILD_FINISHED",
            pattern=re.compile(
                r"Finished build\s+(?P<build_name>.+?)\s+\{id=(?P<build_type_path>[^}]+)\}\s+"
                r"#(?P<build_number>\d+)\s+\{id=(?P<build_id>\d+),\s*branch=(?P<branch>[^,]+),\s*"
                r"agent=\"(?P<agent_name>[^\"]+)\"\s+\{id=(?P<agent_id>\d+)\}.*?"
                r"triggerId='(?P<trigger_id>[^']+)'\s+vcsName='(?P<vcs_name>[^']+)'\s+"
                r"type='(?P<trigger_type>[^']+)'\).*?Started\s+(?P<start_date>[\d\-:\. ]+),"
                r".*?Status\s+\"(?P<status_text>[^\"]+)\"",
                re.IGNORECASE,
            ),
        )
    )

    return registry


def postprocess_fields(fields: dict) -> dict:
    out = dict(fields)
    build_type_path = out.get("build_type_path")
    if build_type_path and "/" in build_type_path:
        left, right = build_type_path.split("/", 1)
        out.setdefault("build_type_id", left)
        out.setdefault("bt_id", right)
    return out
