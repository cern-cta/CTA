# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from enum import Enum


class MountType(Enum):
    """What a drive has mounted a tape for.

    Attributes:
        ARCHIVE: Data is being written to tape
        RETRIEVE: Data is being written to disk
        LABEL: The tape is being labeled
    """

    ARCHIVE = "archive"
    RETRIEVE = "retrieve"
    LABEL = "label"
