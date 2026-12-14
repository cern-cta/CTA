# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Queue Dao protocol.

This module defines operations for managing scheduler requests (archive and retrieve operations),
which represent jobs queued for execution by the CTA scheduler. Provides methods to list and
summarize requests with support for grouping by various attributes.
"""

import builtins
from abc import ABC, abstractmethod
from collections.abc import Iterator, Sequence

from cta.sdk.models import GroupBy, OrderBy, Queue, QueueSummary, RequestType
from cta.sdk.models.queue import summarize


class QueueDao(ABC):
    """Data access object protocol for scheduler request management.

    Provides operations for querying archive and retrieve requests queued in the scheduler,
    including detailed request information and summary statistics with grouping support.

    Note:
        This class uses ``ABC`` rather than ``Protocol`` because ``summary()`` provides a
        concrete static implementation shared by all implementations.
    """

    @abstractmethod
    def list(self, *, request_type: RequestType | None = None) -> Iterator[Queue]:
        """List scheduler requests with optional type filtering.

        Args:
            request_type: Filter by request type (ARCHIVE or RETRIEVE, optional).

        Yields:
            Queue: Request objects matching the specified criteria.
        """
        ...

    @staticmethod
    def summary(
        queues: Sequence[Queue],
        group_by: GroupBy,
        order_by: OrderBy = "queued_byte_count",
    ) -> builtins.list[QueueSummary]:
        """Sum up queues sharing a value of `group_by`, sorted by `order_by` (ascending).

        Shortcut for [summarize][cta.sdk.models.queue.summarize], which does the computation
        and documents the arguments.

        Raises:
            ValueError: If archive and retrieve queues are mixed.
        """
        return summarize(queues, group_by, order_by)
