# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Final, override

from cta.sdk.units import Byte

from .request_type import RequestType


@dataclass(frozen=True)
class FailedRequestDiskFile:
    """The disk file of a failed request, as the scheduler reports it.

    Unlike the disk file of a catalogue tape file it has no owner. Its fields are empty when the scheduler records no
    value for them.

    Attributes:
        disk_instance_name: Disk instance name.
        id: Disk file id on the disk instance.
        path: Path of the file on the disk instance.
    """

    disk_instance_name: str
    id: str
    path: str


@dataclass(frozen=True)
class FailedRequestTapeFile:
    """The tape copy concerned by a failed request.

    Attributes:
        vid: Volume id of the tape.
        fseq: File position on the tape.
        block_id: Block id on the tape.
    """

    vid: str
    fseq: int
    block_id: int


@dataclass(eq=False)
class FailedRequest:
    """Represent a failed request within CTA.

    Attributes:
        id: Failed request unique identifier
        request_type: Archive or retrieve request
        requester_name: Name of the requester
        requester_group: Group of the requester
        archive_id: Archive file id, unique in CTA.
        storage_class_name: Name of the storage class of the file.
        creation_time: When the file was archived (archive requests: when the request was made).
        size: Number of bytes of the file.
        disk_file: The disk file concerned.
        tape_file: The tape copy concerned, when the request is for a file on tape (retrieve requests).
        tape_pool_name: Name of the tape pool the file is archived to (archive requests)
        total_retries: Total number of retries attempted
        logs: UserRequest logs
    """

    id: Final[str]
    request_type: RequestType
    requester_name: str
    requester_group: str
    archive_id: int
    storage_class_name: str
    creation_time: datetime
    size: Annotated[int, Byte]
    disk_file: FailedRequestDiskFile
    tape_file: FailedRequestTapeFile | None
    tape_pool_name: str
    total_retries: int
    logs: str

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
