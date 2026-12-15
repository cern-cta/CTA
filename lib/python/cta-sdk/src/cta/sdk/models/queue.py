# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import groupby
from typing import Annotated, Any, Final, Literal, override

from cta.sdk.units import Byte

from .request_type import RequestType


@dataclass(eq=False)
class Queue:
    """A queue of the scheduler: the pending requests for one tape pool (archives) or one tape (retrieves).

    Attributes:
        request_type: Archive or retrieve queue
        tape_pool_name: Tape pool name
        vid: Tape volume identifier
        virtual_organization_name: Virtual organization name
        logical_library_name: Logical library name
        queued_file_count: Number of files queued
        queued_byte_count: Number of bytes queued
        oldest_age: Age of the oldest file in request
        priority: Queue priority
        min_age: Minimum age for files in request
        mount_count: Current number of mounts
        transferred_file_count: Current number of files mounted
        transferred_byte_count: Current number of bytes mounted
        is_sleeping_for_space: Whether request is sleeping for space
        sleep_start_time: Time when request started sleeping
        scheduler_backend_name: Scheduler backend name
        tapes_file_count: Total file count on tapes
        tapes_byte_count: Total byte count on tapes
        tapes_capacity: Total capacity of tapes
    """

    request_type: Final[RequestType]
    tape_pool_name: Final[str]
    vid: Final[str | None]
    virtual_organization_name: str
    logical_library_name: str
    queued_file_count: int
    queued_byte_count: Annotated[int, Byte]
    oldest_age: timedelta
    priority: int
    min_age: timedelta
    mount_count: int
    transferred_file_count: int
    transferred_byte_count: Annotated[int, Byte]
    is_sleeping_for_space: bool
    sleep_start_time: datetime | None
    scheduler_backend_name: str
    tapes_file_count: int
    tapes_byte_count: Annotated[int, Byte]
    tapes_capacity: Annotated[int, Byte]

    @override
    def __hash__(self) -> int:
        return hash((self.request_type, self.tape_pool_name, self.vid))

    @override
    def __eq__(self, other: object):
        if not isinstance(other, Queue):
            return False
        return (
            self.request_type == other.request_type
            and self.tape_pool_name == other.tape_pool_name
            and self.vid == other.vid
        )

    @override
    def __str__(self):
        return f"Queue({self.request_type},{self.tape_pool_name if self.vid is None else self.vid})"


GroupBy = Literal["logical_library_name", "tape_pool_name", "virtual_organization_name"]
"""The [Queue][cta.sdk.models.queue.Queue] field the queues are grouped by in a summary."""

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
"""The [QueueSummary][cta.sdk.models.queue.QueueSummary] field the summaries are sorted by."""


@dataclass
class QueueSummary:
    """The queues sharing a value of a field, summed up (see [summarize][cta.sdk.models.queue.summarize]).

    Attributes:
        group_by: The [Queue][cta.sdk.models.queue.Queue] field the queues are grouped by
        group_value: Value of the `group_by` field shared by the group
        min_age: Minimum age for files in grouped request
        oldest_age: Age of the oldest file in grouped request
        queued_file_count: Total queued file count in group
        queued_byte_count: Total queued byte count in group
        mount_count: Total current mount count in group
        transferred_file_count: Total current file count in group
        transferred_byte_count: Total current byte count in group
        tapes_count: Distinct tapes the requests are for (retrieve queues only, `None` for archive queues)
        tapes_file_count: Total file count on tapes in group
        tapes_byte_count: Total byte count on tapes in group
        tapes_capacity: Total capacity of tapes in group
        highest_priority: Highest priority in group
    """

    group_by: GroupBy
    group_value: str
    min_age: timedelta = timedelta(seconds=1_000_000_000)
    oldest_age: timedelta = timedelta()
    queued_file_count: int = 0
    queued_byte_count: Annotated[int, Byte] = 0
    mount_count: int = 0
    transferred_file_count: int = 0
    transferred_byte_count: Annotated[int, Byte] = 0
    tapes_count: int | None = None
    tapes_file_count: int = 0
    tapes_byte_count: Annotated[int, Byte] = 0
    tapes_capacity: Annotated[int, Byte] = 0
    highest_priority: int = 0


def summarize(
    queues: Sequence[Queue],
    group_by: GroupBy,
    order_by: OrderBy = "queued_byte_count",
) -> list[QueueSummary]:
    """Sum up the queues sharing a value of `group_by`, sorted by `order_by` (ascending).

    The queues must all have the same request type; the distinct tapes are counted for retrieve queues only.

    Args:
        queues: The queues to summarize (all of the same request type).
        group_by: The queue attribute to group by.
        order_by: The summary attribute to sort by.

    Returns:
        The aggregated statistics of each group.

    Raises:
        ValueError: If archive and retrieve queues are mixed.
    """
    if not queues:
        return []

    request_type = queues[0].request_type

    if any(request_type != q.request_type for q in queues):
        raise ValueError("Only treat same type of queues, RETRIEVE or ARCHIVE")

    summaries: list[QueueSummary] = []

    for value, members in groupby(
        sorted(queues, key=lambda q: getattr(q, group_by)), key=lambda q: getattr(q, group_by)
    ):
        summary = QueueSummary(group_by, value)
        tapes = set()

        for q in members:
            summary.queued_file_count += q.queued_file_count
            summary.queued_byte_count += q.queued_byte_count
            summary.mount_count += q.mount_count
            summary.transferred_file_count += q.transferred_file_count
            summary.transferred_byte_count += q.transferred_byte_count
            summary.tapes_file_count += q.tapes_file_count
            summary.tapes_byte_count += q.tapes_byte_count
            summary.tapes_capacity += q.tapes_capacity
            summary.min_age = min(q.min_age, summary.min_age)
            summary.oldest_age = max(q.oldest_age, summary.oldest_age)
            summary.highest_priority = max(q.priority, summary.highest_priority)
            tapes.add(q.vid)

        if request_type == RequestType.RETRIEVE:
            summary.tapes_count = len(tapes)

        summaries.append(summary)

    def sort_key(summary: QueueSummary) -> Any:
        value = getattr(summary, order_by)
        # `tapes_count` is None for archive queues: sort it as 0, like the Rust client.
        return 0 if value is None else value

    return sorted(summaries, key=sort_key)
