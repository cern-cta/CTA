# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Final, override

from cta.sdk._native import Metadata

from .library_state import LibraryState


@dataclass
class PhysicalLibrary:
    """Physical tape library.

    Attributes:
        name: Unique name of the physical library.
        manufacturer: The Manufacturer name.
        model: The model of the library.
        type: Cartridge technology.
        gui_url: Graphical user interface web link.
        webcam_url: Webcam URL.
        location: Building location.
        physical_cartridge_slots: Number of slots for cartridges.
        available_cartridge_slots: Number of available slots for cartridges.
        physical_drive_slots: Number of drive slots.
        state: Whether the tapes of the library can be mounted.
        state_reason: Optional reason why the library is disabled.
        metadata: Metadata about creation and updates.
    """

    name: Final[str]
    manufacturer: str
    model: str
    type: str
    gui_url: str
    webcam_url: str
    location: str
    physical_cartridge_slots: int
    available_cartridge_slots: int
    physical_drive_slots: int
    state: LibraryState
    state_reason: str | None
    metadata: Metadata

    @override
    def __str__(self) -> str:
        return f"PhysicalLibrary({self.name})"

    def key(self) -> str:
        """Return the key identifying the resource."""
        return self.name
