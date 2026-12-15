# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import override

from cta.cli.display.encoders import encode_table_header
from cta.cli.display.formatters import DataClassBaseFormatter, TableHeaders
from cta.sdk.models import QueueSummary


class QueueSummaryFormatter(DataClassBaseFormatter[QueueSummary], dataclass_type=QueueSummary):
    """Custom Dataclass Formatter for [QueueSummary][cta.sdk.models.queue.QueueSummary]."""

    @override
    def _default_raw_columns_names(
        self,
    ) -> list[str]:
        return [
            "group_value",
            "mount_count",
            "queued_byte_count",
            "queued_file_count",
            "transferred_byte_count",
            "transferred_file_count",
            "min_age",
            "oldest_age",
            "highest_priority",
            "tapes_count",
        ]

    @override
    def table_headers(self, sample: QueueSummary | None = None) -> TableHeaders:
        """Get Rich-formatted column definitions for table display.

        Returns:
            List of tuples (column_name, formatting_options_dict).
        """
        headers = super().table_headers(sample)
        if sample is None:
            return headers
        return [encode_table_header(sample.group_by, str), *headers[1:]]
