# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Final, override

from cta.sdk._native import Metadata


@dataclass
class ActivityMountRule:
    """Used to map a client and mount policy based on activity xattr of the file.

    Attributes:
        user_name: Client user name on disk system.
        disk_instance_name: Disk instance where the activity is evaluated.
        regex: The activity matching regex for mapping the file to the mount policy.
        mount_policy_name: Name of the mount policy to apply.
        metadata: Metadata about creation and updates.
    """

    user_name: Final[str]
    disk_instance_name: Final[str]
    regex: Final[str]
    mount_policy_name: str
    metadata: Metadata

    @override
    def __str__(self):
        return f"ActivityMountRule({self.user_name}, {self.disk_instance_name}, {self.regex})"

    def key(self) -> tuple[str, str, str]:
        """Return the key identifying the resource."""
        return (self.user_name, self.disk_instance_name, self.regex)
