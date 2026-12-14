# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Repack request Dao protocol.

This module defines operations for managing repack requests, which are operations that
consolidate or reorganize data on tape cartridges. Repack requests support various custom
operations and configuration options for tape data optimization.
"""

from collections.abc import Iterator
from typing import Protocol

from cta.sdk.models import RepackOperation, RepackQueue


class RepackQueueDao(Protocol):
    """Data access object protocol for repack request management.

    Provides CRUD operations for repack requests that consolidate or reorganize tape data,
    including custom move and add copies operations.
    """

    def get(self, vid: str, /) -> RepackQueue:
        """Retrieve a specific repack request by volume ID.

        Args:
            vid: The tape volume ID to retrieve repack status for.

        Returns:
            RepackQueue: The repack request object containing operation details.

        Raises:
            ResourceNotFoundError: If no resource matches.
        """
        ...

    def list(self) -> Iterator[RepackQueue]:
        """List all repack requests.

        Yields:
            RepackQueue: A repack request in the system.
        """
        ...

    def delete(self, vid: str, /) -> None:
        """Delete a repack request.

        Args:
            vid: The tape volume ID of the repack request to delete.

        Returns:
            None

        Raises:
            UserError: If the frontend rejects the command.
        """
        ...

    def create(
        self,
        vid: str,
        /,
        *,
        mount_policy_name: str,
        no_recall: bool = False,
        buffer_url: str | None = None,
        max_files_to_select: int | None = None,
        operation: RepackOperation = RepackOperation.BOTH,
    ) -> None:
        """Create a new repack request.

        Args:
            vid: The tape volume ID to repack.
            mount_policy_name: The mount policy for repack operations.
            no_recall: If True, do not recall archived files during repack (default: False).
            buffer_url: Optional buffer location for temporary data staging.
            max_files_to_select: Maximum number of files to include in repack operation (optional).
            operation: Move the files, add their missing copies, or both (default).

        Returns:
            None

        Raises:
            UserError: If the frontend rejects the command.
        """
        ...
