# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from enum import Enum
from typing import Any, override


class NamedEnum(Enum):
    """An enum whose `auto()` values are the member names (`ACTIVE = auto()` has the value `"ACTIVE"`)."""

    @staticmethod
    @override
    def _generate_next_value_(name: str, start: int, count: int, last_values: list[Any]) -> str:
        return name
