# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Subpackage holding all dataclass models.

Dataclass models represents CTA resource or sub information of CTA resource.
Most of resources are mapped one to one with what is present in the catalogue
but some of them represent object store resource like RepackQueue.

Warning:
    The attributes typed with Final keyword represents the primary (composite or not) key of
    the object. These attributes are the one used to compute the hash of the object and to
    the equality method. So technically, two objects can be different in terms of all their
    attributes but still equals through `==` operator. A Final attribute holding a dataclass contributes that
    dataclass's own Final attributes to the key (e.g. a [File][cta.sdk.models.file.File] is identified by the
    archive id of its archive file and the tape and position of its tape file).

Info:
    Most of dataclasses are not supposed to be instanciate manually, but being created
    or retrieved through its corresponding dao. So the situation describe aboved should not
    happen.
"""

from .activity_mount_rule import ActivityMountRule
from .admin_user import AdminUser
from .archive_file import ArchiveFile, Checksum, ChecksumAlgorithm, DiskFile, Owner
from .archive_route import ArchiveRoute, ArchiveRouteType
from .cta_version import ComponentVersion, CtaVersion
from .disk_instance import DiskInstance
from .disk_instance_space import DiskInstanceSpace
from .disk_system import DiskSystem
from .drive import Drive, DriveConfig, DriveMetadata, DriveOperatingState
from .failed_request import FailedRequest, FailedRequestDiskFile, FailedRequestSummary
from .file import File
from .group_mount_rule import GroupMountRule
from .library_state import LibraryState
from .logical_library import LogicalLibrary
from .media_type import MediaType
from .metadata import EntryLog, Metadata
from .mount_policy import MountPolicy
from .mount_type import MountType
from .physical_library import PhysicalLibrary
from .queue import (
    GroupBy,
    OrderBy,
    Queue,
    QueueSummary,
)
from .recycle_bin_tape_file import RecycleBinTapeFile
from .repack_queue import (
    RepackDestination,
    RepackOperation,
    RepackQueue,
    RepackStartInfo,
    RepackState,
    RepackStatistics,
)
from .request_type import RequestType
from .storage_class import StorageClass
from .tape import LabelFormat, Tape, TapeLog, TapeMetadata, TapeState, TapeStatistics, VerificationStatus
from .tape_file import TapeFile
from .tape_pool import TapePool, TapePoolStatistics
from .tape_session import TapeSession, TapeSessionState
from .user_mount_rule import UserMountRule
from .virtual_organization import VirtualOrganization

__all__ = [
    "ActivityMountRule",
    "AdminUser",
    "ArchiveFile",
    "ArchiveRoute",
    "ArchiveRouteType",
    "Checksum",
    "ChecksumAlgorithm",
    "ComponentVersion",
    "CtaVersion",
    "DiskFile",
    "DiskInstance",
    "DiskInstanceSpace",
    "DiskSystem",
    "Drive",
    "DriveConfig",
    "DriveMetadata",
    "DriveOperatingState",
    "EntryLog",
    "FailedRequest",
    "FailedRequestDiskFile",
    "FailedRequestSummary",
    "File",
    "GroupBy",
    "GroupMountRule",
    "LabelFormat",
    "LibraryState",
    "LogicalLibrary",
    "MediaType",
    "Metadata",
    "MountPolicy",
    "MountType",
    "OrderBy",
    "Owner",
    "PhysicalLibrary",
    "Queue",
    "QueueSummary",
    "RecycleBinTapeFile",
    "RepackDestination",
    "RepackOperation",
    "RepackQueue",
    "RepackStartInfo",
    "RepackState",
    "RepackStatistics",
    "RequestType",
    "StorageClass",
    "Tape",
    "TapeFile",
    "TapeLog",
    "TapeMetadata",
    "TapePool",
    "TapePoolStatistics",
    "TapeSession",
    "TapeSessionState",
    "TapeState",
    "TapeStatistics",
    "UserMountRule",
    "VerificationStatus",
    "VirtualOrganization",
]
