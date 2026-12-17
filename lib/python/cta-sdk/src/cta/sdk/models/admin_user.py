# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Final, override

from cta.sdk._native import Metadata


@dataclass
class AdminUser:
    """Administrator user of CTA, allowed to run Admin commands.

    Attributes:
        name: The administrator's user name.
        metadata: Metadata about creation and updates.
    """

    name: Final[str]
    metadata: Metadata

    @override
    def __str__(self):
        return f"AdminUser({self.name})"

    def key(self) -> str:
        """Return the key identifying the resource."""
        return self.name
