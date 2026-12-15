# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Storage class Dao protocol.

This module defines operations for managing storage classes, which define archival policies
including replica counts and virtual organization assignments. Storage classes determine
how many copies of archived data are maintained on tape.
"""

from collections.abc import Iterator
from typing import Protocol

from cta.sdk.models import StorageClass


class StorageClassDao(Protocol):
    """Data access object protocol for storage class management.

    Provides CRUD operations for storage classes that define archival policies including
    the number of tape replicas to maintain and virtual organization assignment.
    """

    def get(self, name: str, /) -> StorageClass:
        """Retrieve a specific storage class by name.

        Args:
            name: The storage class name.

        Returns:
            StorageClass: The storage class object containing policy configuration.

        Raises:
            ResourceNotFoundError: If no resource matches.
        """
        ...

    def list(self, *, vid: str | None = None) -> Iterator[StorageClass]:
        """List the storage classes: all of them, or those of the files on a tape.

        Args:
            vid: Only the storage classes with at least one file on this tape. An unknown or empty tape gives no
                storage classes.

        Yields:
            StorageClass: A storage class in the system.
        """
        ...

    def delete(self, name: str, /) -> None:
        """Delete a storage class.

        Args:
            name: The name of the storage class to delete.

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
        virtual_organization_name: str,
        replica_count: int = 1,
        comment: str,
    ) -> None:
        """Create a new storage class.

        Args:
            name: The name of the new storage class.
            virtual_organization_name: The virtual organization this storage class belongs to.
            replica_count: The number of tape replicas to maintain (default: 1).
            comment: Description of the storage class.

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
        virtual_organization_name: str | None = None,
        replica_count: int | None = None,
        comment: str | None = None,
    ) -> None:
        """Update an existing storage class.

        Args:
            name: The name of the storage class to update.
            virtual_organization_name: The new virtual organization assignment (optional).
            replica_count: The new replica count (optional).
            comment: The new storage class comment (optional).

        Returns:
            None

        Raises:
            UserError: If the frontend rejects the command.
        """
        ...
