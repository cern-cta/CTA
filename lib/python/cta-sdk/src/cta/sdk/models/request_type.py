# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from enum import Enum


class RequestType(Enum):
    """The direction of a request, or of the requests of a queue.

    Attributes:
        ARCHIVE: Data is being written to tape
        RETRIEVE: Data is being written to disk
    """

    ARCHIVE = "archive"
    RETRIEVE = "retrieve"
