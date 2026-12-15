# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Annotated, Final, override

from cta.sdk.units import Byte

from .archive_file import ArchiveFile
from .request_type import RequestType
from .tape_file import TapeFile


@dataclass(frozen=True)
class FailedRequestDiskFile:
    """The disk file of a failed request, as the scheduler reports it.

    Unlike the disk file of a catalogue file it has no owner. Its fields are empty when the scheduler records no
    value for them.

    Attributes:
        disk_instance_name: Disk instance name.
        id: Disk file id on the disk instance.
        path: Path of the file on the disk instance.
    """

    disk_instance_name: str
    id: str
    path: str


@dataclass(eq=False)
class FailedRequest:
    """Represent a failed request within CTA.

    Attributes:
        id: Failed request unique identifier
        request_type: Archive or retrieve request
        requester_name: Name of the requester
        requester_group: Group of the requester
        archive_file: The archived file (for archive requests, its creation time is when the request was made).
        disk_file: The disk file concerned.
        tape_file: The tape copy concerned, when the request is for a file on tape (retrieve requests).
        tape_pool_name: Name of the tape pool the file is archived to (archive requests)
        total_retries: Total number of retries attempted
        logs: Failure logs, one entry per line
    """

    id: Final[str]
    request_type: RequestType
    requester_name: str
    requester_group: str
    archive_file: ArchiveFile
    disk_file: FailedRequestDiskFile
    tape_file: TapeFile | None
    tape_pool_name: str
    total_retries: int
    logs: list[str]

    @override
    def __str__(self):
        return f"FailedRequest({self.id})"

    @override
    def __hash__(self) -> int:
        return hash(self.id)

    @override
    def __eq__(self, other: object):
        if not isinstance(other, FailedRequest):
            return False
        return self.id == other.id


@dataclass
class FailedRequestSummary:
    """Summary information for failed requests.

    Attributes:
        request_type: Archive or retrieve request
        total_file_count: Total count of failed files
        total_byte_count: Total byte count of failed files
        scheduler_backend_name: Name of the scheduler backend
    """

    request_type: RequestType
    total_file_count: int
    total_byte_count: Annotated[int, Byte]
    scheduler_backend_name: str
