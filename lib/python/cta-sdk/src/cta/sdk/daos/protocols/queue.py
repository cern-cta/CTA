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
from itertools import groupby
from typing import Any, Literal, overload

from cta.sdk.models import (
    Queue,
    QueueSummary,
    QueueSummaryByLogicalLibrary,
    QueueSummaryByTapePool,
    QueueSummaryByVirtualOrganization,
    RequestType,
)

GroupBy = Literal["logical_library_name", "tape_pool_name", "virtual_organization_name"]

OrderBy = Literal[
    "min_age",
    "oldest_age",
    "queued_file_count",
    "queued_byte_count",
    "mount_count",
    "transferred_file_count",
    "transferred_byte_count",
    "tapes_count",
    "tapes_file_count",
    "tapes_byte_count",
    "tapes_capacity",
    "highest_priority",
]


class QueueDao(ABC):
    """Data access object protocol for scheduler request management.

    Provides operations for querying archive and retrieve requests queued in the scheduler,
    including detailed request information and summary statistics with grouping support.

    Note:
        This class uses ``ABC`` rather than ``Protocol`` because ``summary()`` provides a
        concrete static implementation shared by all implementations. The aggregation logic
        operates entirely on already-fetched data and has no reason to vary between backends.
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

    @overload
    @staticmethod
    def summary(
        queues: Sequence[Queue],
        group_by: Literal["tape_pool_name"],
        order_by: OrderBy = ...,
    ) -> builtins.list[QueueSummaryByTapePool]: ...
    @overload
    @staticmethod
    def summary(
        queues: Sequence[Queue],
        group_by: Literal["logical_library_name"],
        order_by: OrderBy = ...,
    ) -> builtins.list[QueueSummaryByLogicalLibrary]: ...
    @overload
    @staticmethod
    def summary(
        queues: Sequence[Queue],
        group_by: Literal["virtual_organization_name"],
        order_by: OrderBy = ...,
    ) -> builtins.list[QueueSummaryByVirtualOrganization]: ...
    @staticmethod
    def summary(
        queues: Sequence[Queue],
        group_by: GroupBy,
        order_by: OrderBy = "queued_byte_count",
    ) -> builtins.list[Any]:  # each overload names the subclass of its `group_by`
        """Generate a summary of requests grouped by specified criteria.

        This is a static utility method that aggregates request statistics and provides
        summary information grouped by the specified attribute. All requests must be of the
        same type (ARCHIVE or RETRIEVE).

        Args:
            queues: A list of requests to summarize (all of same type).
            group_by: The attribute to group by (logical_library_name, tape_pool_name,
                     or virtual_organization_name).

        Returns:
            The aggregated statistics of each group, as the
                [QueueSummary][cta.sdk.models.queue.QueueSummary] subclass of `group_by`
                (e.g. `QueueSummaryByTapePool` for `"tape_pool_name"`).

        Raises:
            ValueError: If requests in the queues list have mixed request types (both ARCHIVE
                       and RETRIEVE).
        """
        if not queues:
            return []

        first_request = queues[0]

        if any(first_request.request_type != q.request_type for q in queues):
            raise ValueError("Only treat same type of queues, RETRIEVE or ARCHIVE")

        grouped_requests: list[QueueSummary] = []
        cls = QueueSummary.grouped_by(group_by)

        for k, elts in groupby(sorted(queues, key=lambda q: getattr(q, group_by)), key=lambda q: getattr(q, group_by)):
            tapes = set()
            group_request = cls(group_id=k)

            for e in elts:
                group_request.queued_file_count += e.queued_file_count
                group_request.queued_byte_count += e.queued_byte_count
                group_request.mount_count += e.mount_count
                group_request.transferred_file_count += e.transferred_file_count
                group_request.transferred_byte_count += e.transferred_byte_count
                group_request.tapes_file_count += e.tapes_file_count
                group_request.tapes_byte_count += e.tapes_byte_count
                group_request.tapes_capacity += e.tapes_capacity
                group_request.min_age = min(e.min_age, group_request.min_age)
                group_request.oldest_age = max(e.oldest_age, group_request.oldest_age)
                group_request.highest_priority = max(e.priority, group_request.highest_priority)

                if first_request.request_type == RequestType.RETRIEVE:
                    tapes.add(e.vid)

            if first_request.request_type == RequestType.RETRIEVE:
                group_request.tapes_count = len(tapes)

            grouped_requests.append(group_request)

        return sorted(grouped_requests, key=lambda gr: getattr(gr, order_by))
