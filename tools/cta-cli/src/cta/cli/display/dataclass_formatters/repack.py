# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import override

from cta.cli.display.formatters import DataClassBaseFormatter
from cta.sdk.models import RepackQueue


class RepackQueueFormatter(DataClassBaseFormatter[RepackQueue], dataclass_type=RepackQueue):
    """Custom Dataclass Formatter for [RepackQueue][cta.sdk.models.repack_queue.RepackQueue]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            "start_info.creation.time",
            "duration",
            "vid",
            "tape_pool_name",
            "start_info.file_count",
            "start_info.byte_count",
            "retrieve_statistics.total_file_count",
            "retrieve_statistics.remaining_file_count",
            "archive_statistics.remaining_file_count",
            "progress",
            "failed_file_count",
            "state",
        ]
