# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from enum import Enum


class LibraryState(Enum):
    """Whether a (logical or physical) library is available for mounts.

    Attributes:
        DISABLED: Tapes of the library cannot be mounted
        ENABLED: Tapes of the library can be mounted
    """

    DISABLED = "disabled"
    ENABLED = "enabled"
