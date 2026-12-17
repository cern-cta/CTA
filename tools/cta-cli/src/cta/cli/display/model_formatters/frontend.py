# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import override

from cta.cli.display.formatters import ModelBaseFormatter
from cta.cli.models.frontend import Availability, ProbeResult


class ProbeResultFormatter(ModelBaseFormatter[ProbeResult], model_type=ProbeResult):
    """Custom Dataclass Formatter for [ProbeResult][cta.cli.models.frontend.ProbeResult]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            "backend.service.name",
            "backend.service.port",
            "backend.address",
            "hostname",
            "up",
            "duration",
        ]


class AvailabilityFormatter(ModelBaseFormatter[Availability], model_type=Availability):
    """Custom Dataclass Formatter for [Availability][cta.cli.models.frontend.Availability]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            "service.name",
            "service.port",
            "family",
            "total",
            "up",
            "percent",
        ]
