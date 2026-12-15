# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tape file Dao protocol.

This module defines operations for managing tape files, which are archived files stored on tape.
Tape files can be accessed via multiple identifiers (archive ID, disk file ID, or volume ID) and
support retrieval, listing, and deletion operations with streaming support for large result sets.
"""

from collections.abc import Iterable, Iterator
from typing import Protocol, overload

from cta.sdk.models import File


class TapeFileDao(Protocol):
    """Data access object protocol for tape file management.

    Provides operations for accessing archived files on tape, including retrieval of all
    copies of a file, listing files on specific tapes or from file lists, and deletion
    of archived files. Supports both standard list and streaming list operations.
    """

    @overload
    def get_all_copies(self, disk_file_id: str, disk_instance_name: str, /) -> tuple[File, ...]: ...

    @overload
    def get_all_copies(self, archive_id: int, /) -> tuple[File, ...]: ...

    def get_all_copies(self, *args, **kwargs) -> tuple[File, ...]:
        """Retrieve all tape copies of a file.

        This method supports two calling conventions:
        1. By archive ID: get_all_copies(archive_id)
        2. By disk file ID and disk instance: get_all_copies(disk_file_id, disk_instance_name)

        Args:
            archive_id: The unique archive identifier (overload 1).
            disk_file_id: The disk file identifier (overload 2).
            disk_instance_name: The disk instance name (overload 2).

        Returns:
            tuple[File, ...]: All the tape copies of the archived file.

        Raises:
            ResourceNotFoundError: If the file has no copy.
            TypeError: If the arguments match neither calling convention.
        """
        ...

    @overload
    def get(self, archive_id: int, /, *, vid: str) -> File: ...

    @overload
    def get(self, disk_file_id: str, disk_instance_name: str, /, *, vid: str) -> File: ...

    def get(self, *args, **kwargs) -> File:
        """Retrieve a specific tape file copy.

        This method supports two calling conventions:
        1. By archive ID and VID: get(archive_id, vid=vid)
        2. By disk file ID, disk instance, and VID: get(disk_file_id, disk_instance_name, vid=vid)

        Args:
            archive_id: The unique archive identifier (overload 1).
            disk_file_id: The disk file identifier (overload 2).
            disk_instance_name: The disk instance name (overload 2).
            vid: The tape volume ID (VID).

        Returns:
            File: The tape copy, with the archive and disk metadata of the file.
        """
        ...

    def list(
        self,
        *,
        vid: str | None = None,
        disk_file_ids: Iterable[str] | None = None,
        disk_instance_name: str | None = None,
    ) -> Iterator[File]:
        """List the tape files matching all the given filters.

        At least one filter is required, and disk file IDs need `disk_instance_name`; the backend rejects other calls.

        Args:
            vid: Only the files on this tape (optional).
            disk_file_ids: Only the files with these disk file IDs, as stored in the catalogue (optional).
            disk_instance_name: Only the files of this disk instance (optional).

        Yields:
            File: The tape copies matching the criteria.
        """
        ...

    @overload
    def delete(self, archive_id: int, /, *, vid: str, reason: str) -> None: ...

    @overload
    def delete(self, disk_file_id: str, disk_instance_name: str, /, *, vid: str, reason: str) -> None: ...

    def delete(self, *args, **kwargs) -> None:
        """Delete a tape file.

        This method supports two calling conventions:
        1. By archive ID: delete(archive_id, vid=vid, reason=reason)
        2. By disk file ID: delete(disk_file_id, disk_instance_name, vid=vid, reason=reason)

        Args:
            archive_id: The unique archive identifier (overload 1).
            disk_file_id: The disk file identifier (overload 2).
            disk_instance_name: The disk instance name (overload 2).
            vid: The tape volume ID containing the file.
            reason: The reason for deleting the file.

        Returns:
            None

        Raises:
            UserError: If the frontend rejects the command.
        """
        ...
