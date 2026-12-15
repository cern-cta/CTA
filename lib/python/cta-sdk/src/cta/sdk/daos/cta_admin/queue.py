# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, override

from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import QueueDao
from cta.sdk.models import Queue, RequestType

# cta-admin mount types a queue can have; the others (`NO_MOUNT`, `LABEL`, ...) are rejected.
_REQUEST_TYPES: dict[str, RequestType] = {
    "ARCHIVE_FOR_USER": RequestType.ARCHIVE,
    "ARCHIVE_FOR_REPACK": RequestType.ARCHIVE,
    "ARCHIVE_ALL_TYPES": RequestType.ARCHIVE,
    "RETRIEVE": RequestType.RETRIEVE,
}


class QueueDaoCtaAdmin(QueueDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "queue"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> Queue:
        """Convert a cta-admin queue record.

        Raises:
            KeyError: If the mount type is not one of a queue.
        """
        return Queue(
            _REQUEST_TYPES[raw_data["mountType"]],
            tape_pool_name=raw_data["tapepool"],
            vid=r if (r := raw_data["vid"]) else None,
            virtual_organization_name=raw_data["vo"],
            logical_library_name=raw_data["logicalLibrary"],
            queued_file_count=int(raw_data["queuedFiles"]),
            queued_byte_count=int(raw_data["queuedBytes"]),
            oldest_age=timedelta(seconds=int(raw_data["oldestAge"])),
            priority=int(raw_data["priority"]),
            min_age=timedelta(seconds=int(raw_data["minAge"])),
            mount_count=int(raw_data["curMounts"]),
            transferred_file_count=int(raw_data["curFiles"]),
            transferred_byte_count=int(raw_data["curBytes"]),
            is_sleeping_for_space=raw_data["sleepingForSpace"],
            sleep_start_time=(
                datetime.fromtimestamp(int(raw_data["sleepStartTime"]), tz=UTC)
                if raw_data["sleepStartTime"] not in ("", "0")
                else None
            ),
            scheduler_backend_name=raw_data["schedulerBackendName"],
            tapes_byte_count=int(raw_data["tapesBytes"]),
            tapes_file_count=int(raw_data["tapesFiles"]),
            tapes_capacity=int(raw_data["tapesCapacity"]),
        )

    @override
    def list(self, *, request_type: RequestType | None = None) -> Iterator[Queue]:
        queues = (
            self.raw_data_to_resource(json.loads(line))
            for line in self._wrapper.run_streaming_command([*self._wrapper.base_command, "showqueues"])
        )
        yield from (queue for queue in queues if request_type is None or queue.request_type is request_type)
