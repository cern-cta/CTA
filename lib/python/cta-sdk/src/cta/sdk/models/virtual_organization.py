# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Annotated, Final, override

from cta.sdk._native import Metadata
from cta.sdk.units import Byte


@dataclass
class VirtualOrganization:
    """Logical organization used to seperate clients within CTA.

    Attributes:
        name: Unique name/identifier for the virtual organization.
        disk_instance_name: Name of the parent disk instance.
        is_repack_vo: Indicate if the VO is used for Repack workflow.
        max_read_drives: Maximum number of drives to use for this VO for reading workflow.
        max_write_drives: Maximum number of drives to use for this VO for archiving workflow.
        max_file_size: Maximum data file size allowed to archive in bytes.
        metadata: Metadata about creation and updates.
    """

    name: Final[str]
    disk_instance_name: str
    is_repack_vo: bool
    max_read_drives: int
    max_write_drives: int
    max_file_size: Annotated[int, Byte]
    metadata: Metadata

    @override
    def __str__(self) -> str:
        return f"VirtualOrganization({self.name})"

    def key(self) -> str:
        """Return the key identifying the resource."""
        return self.name
