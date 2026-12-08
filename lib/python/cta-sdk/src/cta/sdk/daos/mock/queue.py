# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from typing import override

from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.daos.protocols import QueueDao
from cta.sdk.models import Queue, RequestType


class QueueDaoMock(QueueDao):
    """Mock implementation of the user request Dao.

    Note:
        `QueueDao` only exposes `list` (plus the shared static `summary`): user requests are
        queued by the scheduler. Seed them through `CtaMockHandler.create`.
    """

    resource_type = Queue

    def __init__(self, mock_handler: CtaMockHandler):
        self._handler = mock_handler

    @override
    def list(self, *, request_type: RequestType | None = None) -> Iterator[Queue]:
        yield from (
            queue
            for queue in self._handler.iter(self.resource_type)
            if request_type is None or queue.request_type == request_type
        )
