# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Recycle bin tape file Dao protocol.

This module defines operations for managing recycle bin tape files, which are files that have
been deleted and placed in a recycle bin for recovery. Supports querying deleted files by
various criteria including volume, archive ID, virtual organization, and deletion time ranges.
"""

from collections.abc import Iterable, Iterator
from datetime import datetime
from typing import Protocol, overload

from cta.sdk.models import File, RecycleBinTapeFile


class RecycleBinTapeFileDao(Protocol):
    """Data access object protocol for recycle bin tape file management.

    Provides operations for accessing deleted tape files in the recycle bin, including
    retrieval of all copies, filtering by virtual organization and deletion time, and
    streaming support for large result sets.
    """

    @overload
    def get_all_copies(self, disk_file_id: str, disk_instance_name: str, /) -> tuple[RecycleBinTapeFile, ...]: ...

    @overload
    def get_all_copies(self, archive_id: int, /) -> tuple[RecycleBinTapeFile, ...]: ...

    def get_all_copies(self, *args, **kwargs) -> tuple[RecycleBinTapeFile, ...]:
        """Retrieve all recycle bin copies of a deleted file.

        This method supports two calling conventions:
        1. By archive ID: get_all_copies(archive_id)
        2. By disk file ID and disk instance: get_all_copies(disk_file_id, disk_instance_name)

        Args:
            archive_id: The unique archive identifier (overload 1).
            disk_file_id: The disk file identifier (overload 2).
            disk_instance_name: The disk instance name (overload 2).

        Returns:
            tuple[RecycleBinTapeFile, ...]: A tuple of all recycle bin copies of the deleted file.

        Raises:
            ResourceNotFoundError: If the file has no copy.
            TypeError: If the arguments match neither calling convention.
        """
        ...

    @overload
    def get(self, archive_id: int, /, *, vid: str) -> RecycleBinTapeFile: ...

    @overload
    def get(self, disk_file_id: str, disk_instance_name: str, /, *, vid: str) -> RecycleBinTapeFile: ...

    def get(self, *args, **kwargs) -> RecycleBinTapeFile:
        """Retrieve a specific recycle bin file copy.

        This method supports two calling conventions:
        1. By archive ID and VID: get(archive_id, vid=vid)
        2. By disk file ID, disk instance, and VID: get(disk_file_id, disk_instance_name, vid=vid)

        Args:
            archive_id: The unique archive identifier (overload 1).
            disk_file_id: The disk file identifier (overload 2).
            disk_instance_name: The disk instance name (overload 2).
            vid: The tape volume ID (VID).

        Returns:
            RecycleBinTapeFile: The recycle bin tape file object.
        """
        ...

    def list(
        self,
        *,
        vid: str | None = None,
        archive_id: int | None = None,
        copy_number: int | None = None,
        disk_file_ids: Iterable[str] | None = None,
        disk_instance_name: str | None = None,
        virtual_organization_name: str | None = None,
        min_deletion_time: datetime | int | None = None,
        max_deletion_time: datetime | int | None = None,
    ) -> Iterator[RecycleBinTapeFile]:
        """List the recycle bin files matching all the given filters.

        At least one filter other than the disk file IDs and the copy number is required; the backend rejects other
        calls. Without `disk_instance_name`, disk file IDs match the files of every disk instance.

        Args:
            vid: Only the files deleted from this tape (optional).
            archive_id: Only the copies of the file with this archive file ID (optional).
            copy_number: Only the copies with this copy number (optional).
            disk_file_ids: Only the files with these disk file IDs, as stored in the catalogue (optional).
            disk_instance_name: Only the files of this disk instance (optional).
            virtual_organization_name: Only the files of this virtual organization (optional).
            min_deletion_time: Only the files deleted at or after this time (datetime or epoch seconds) (optional).
            max_deletion_time: Only the files deleted at or before this time (datetime or epoch seconds) (optional).

        Yields:
            RecycleBinTapeFile: Recycle bin file objects matching the criteria.
        """
        ...

    def restore(self, file: File, /) -> str:
        """Restore a deleted tape copy in the catalogue.

        The copy is identified by the tape, the disk instance, the archive file ID and the copy number of `file`. It is
        attached to the disk file ID of `file`, which must be the new one if the disk file was created again.

        The CTA_ADMIN backend does not support this operation.

        Args:
            file: The tape copy to restore, usually the `file` of a recycle bin entry.

        Returns:
            str: The message of the frontend.

        Raises:
            UserError: If the frontend rejects the command.
            NotImplementedError: If the backend does not support this operation.
        """
        ...
