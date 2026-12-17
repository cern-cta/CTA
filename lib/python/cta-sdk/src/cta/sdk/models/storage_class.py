# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Final, override

from cta.sdk._native import Metadata


@dataclass
class StorageClass:
    """
    Used to separate archive workflow (file location on tapes) within a virtual organization.

    Attributes:
        name: Unique name of the storage class.
        virtual_organization_name: Name of the virtual organization this storage class belongs to.
        replica_count: Number of file copies on distinct tapes (specify number of archive routes needed for this storage
            class).
        metadata: Metadata about creation and updates.
    """

    name: Final[str]
    virtual_organization_name: str
    replica_count: int
    metadata: Metadata

    @override
    def __str__(self) -> str:
        return f"StorageClass({self.name})"

    def key(self) -> str:
        """Return the key identifying the resource."""
        return self.name
