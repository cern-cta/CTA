# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import Any, override

from cta.cli.display.formatters import DataClassBaseFormatter
from cta.sdk.models import Tape


class TapeFormatter(DataClassBaseFormatter[Tape], dataclass_type=Tape):
    """Custom Dataclass Formatter for [Tape][cta.sdk.models.tape.Tape]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            "vid",
            "media_type_name",
            "logical_library_name",
            "tape_pool_name",
            "virtual_organization_name",
            "encryption_key_name",
            "capacity",
            "usage_ratio",
            "statistics.last_fseq",
            "statistics.file_count",
            "statistics.is_full",
            "state",
            "state_reason",
        ]

    @override
    def _json_object(self, obj: Tape) -> dict[str, Any]:
        return super()._json_object(obj) | {"usage_ratio": obj.usage_ratio}
