# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Conversions of the parts shared by several cta-admin records and commands."""

from datetime import UTC, datetime
from typing import Any

from cta.sdk.daos.protocols._file_identity import ArchiveFileIdentity, DiskFileIdentity, file_identity
from cta.sdk.models import EntryLog


def entry_log(raw_log: dict[str, Any]) -> EntryLog:
    """Convert a cta-admin log (`creationLog`, `lastModificationLog`, ...)."""
    return EntryLog(raw_log["username"], raw_log["host"], datetime.fromtimestamp(int(raw_log["time"]), tz=UTC))


def file_options(args: tuple[object, ...]) -> dict[str, Any]:
    """Build the cta-admin options designating a file from the arguments of the file identity overloads.

    Raises:
        TypeError: If `args` matches neither overload (see `file_identity`).
    """
    match file_identity(args):
        case ArchiveFileIdentity(archive_id):
            return {"id": archive_id}
        case DiskFileIdentity(disk_file_id, disk_instance_name):
            return {"diskfileid": disk_file_id, "instance": disk_instance_name}
