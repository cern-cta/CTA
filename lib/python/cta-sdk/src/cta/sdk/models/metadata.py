# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from datetime import datetime
from typing import Annotated

from cta.sdk.units import FreeText


@dataclass(frozen=True)
class EntryLog:
    """Who did something, from where and when (the `EntryLog` of the catalogue).

    Attributes:
        user_name: User name.
        host_name: Host name.
        time: When.
    """

    user_name: str
    host_name: str
    time: datetime


@dataclass
class Metadata:
    """The creation and modification logs of a resource, and its comment.

    Attributes:
        creation: Who created the resource, from where and when.
        update: Who last modified the resource, from where and when.
        comment: Free-text comment of the operators.
    """

    creation: EntryLog
    update: EntryLog
    comment: Annotated[str, FreeText]
