# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Subpackage holding all models.

Models represent CTA resource or sub information of CTA resource.
Most of resources are mapped one to one with what is present in the catalogue
but some of them represent object store resource like RepackQueue.

They are native classes shared with the Rust client, which work with `dataclasses.fields`, `asdict` and `replace` as
dataclasses do, and check the types of their attributes.

The attributes typed with the `Final` keyword are the primary key (composite or not) of the object, which its `key()`
method returns: a single value, or a tuple for a composite key. A `Final` attribute holding a dataclass contributes
that dataclass's own `Final` attributes to the key (e.g. a [File][cta.sdk.models.File] is identified by the
archive ID of its archive file and the tape and position of its tape file).

Warning:
    The `==` operator compares all the attributes. Two objects can represent the same resource and still differ, e.g.
    the same tape listed before and after a change: compare their `key()` to know whether they are the same resource.
    Most models are mutable and therefore not hashable: use `key()` in sets and as a dictionary key.

Info:
    Most of the models are not meant to be instantiated manually, but created or retrieved through their
    corresponding DAO.
"""

from cta.sdk._native import (
    ActivityMountRule,
    AdminUser,
    ArchiveFile,
    ArchiveRoute,
    ArchiveRouteType,
    Checksum,
    ChecksumAlgorithm,
    ComponentVersion,
    CtaVersion,
    DiskFile,
    DiskInstance,
    DiskInstanceSpace,
    DiskSystem,
    Drive,
    DriveMetadata,
    DriveOperatingState,
    EntryLog,
    FailedRequest,
    FailedRequestDiskFile,
    FailedRequestSummary,
    File,
    GroupMountRule,
    LabelFormat,
    LibraryState,
    LogicalLibrary,
    MediaType,
    Metadata,
    MountPolicy,
    MountType,
    Owner,
    PhysicalLibrary,
    Queue,
    RecycleBinTapeFile,
    RepackDestination,
    RepackOperation,
    RepackQueue,
    RepackStartInfo,
    RepackState,
    RepackStatistics,
    RequestType,
    StorageClass,
    Tape,
    TapeFile,
    TapeLog,
    TapeMetadata,
    TapePool,
    TapePoolStatistics,
    TapeSession,
    TapeSessionState,
    TapeState,
    TapeStatistics,
    UserMountRule,
    VerificationStatus,
    VirtualOrganization,
)

from .queue import GroupBy, OrderBy, QueueSummary, summarize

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
    "summarize",
]
