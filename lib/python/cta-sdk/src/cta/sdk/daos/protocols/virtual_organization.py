# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Virtual organization Dao protocol.

This module defines operations for managing virtual organizations, which are logical
containers for CTA resources including storage classes, tape pools, and tape media.
Virtual organizations control resource isolation and operational policies.
"""

from collections.abc import Iterator
from typing import Protocol

from cta.sdk.models import VirtualOrganization


class VirtualOrganizationDao(Protocol):
    """Data access object protocol for virtual organization management.

    Provides CRUD operations for virtual organizations that serve as logical containers
    for archival resources and control tape drive allocation for archive and retrieve operations.
    """

    def get(self, name: str, /) -> VirtualOrganization:
        """Retrieve a specific virtual organization by name.

        Args:
            name: The virtual organization name.

        Returns:
            VirtualOrganization: The virtual organization object containing configuration details.

        Raises:
            ResourceNotFoundError: If no resource matches.
        """
        ...

    def list(self) -> Iterator[VirtualOrganization]:
        """List all virtual organizations.

        Yields:
            VirtualOrganization: A virtual organization in the system.
        """
        ...

    def delete(self, name: str, /) -> None:
        """Delete a virtual organization.

        Args:
            name: The name of the virtual organization to delete.

        Returns:
            None

        Raises:
            UserError: If the frontend rejects the command.
        """
        ...

    def create(
        self,
        name: str,
        /,
        *,
        disk_instance_name: str,
        is_repack_vo: bool = False,
        max_read_drives: int = 1,
        max_write_drives: int = 1,
        max_file_size: int = 1_000_000_000_000,
        comment: str,
    ) -> None:
        """Create a new virtual organization.

        Args:
            name: The name of the new virtual organization.
            disk_instance_name: The disk instance to associate with this virtual organization.
            is_repack_vo: Whether this is a repack virtual organization (default: False).
            max_read_drives: Maximum number of drives for retrieve operations (default: 1).
            max_write_drives: Maximum number of drives for archive operations (default: 1).
            max_file_size: Maximum single file size allowed in bytes (default: 1 TB).
            comment: Description of the virtual organization.

        Returns:
            None

        Raises:
            UserError: If the frontend rejects the command.
        """
        ...

    def update(
        self,
        name: str,
        /,
        *,
        disk_instance_name: str | None = None,
        is_repack_vo: bool | None = None,
        max_read_drives: int | None = None,
        max_write_drives: int | None = None,
        max_file_size: int | None = None,
        comment: str | None = None,
    ) -> None:
        """Update an existing virtual organization.

        Args:
            name: The name of the virtual organization to update.
            disk_instance_name: The new disk instance association (optional).
            is_repack_vo: Whether this should be a repack organization (optional).
            max_read_drives: The new maximum retrieve drives (optional).
            max_write_drives: The new maximum archive drives (optional).
            max_file_size: The new maximum file size in bytes (optional).
            comment: The new virtual organization comment (optional).

        Returns:
            None

        Raises:
            UserError: If the frontend rejects the command.
        """
        ...
