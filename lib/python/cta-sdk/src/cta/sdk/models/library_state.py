# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from enum import auto

from .named_enum import NamedEnum


class LibraryState(NamedEnum):
    """Whether a (logical or physical) library is available for mounts.

    Attributes:
        DISABLED: Tapes of the library cannot be mounted
        ENABLED: Tapes of the library can be mounted
    """

    DISABLED = auto()
    ENABLED = auto()
