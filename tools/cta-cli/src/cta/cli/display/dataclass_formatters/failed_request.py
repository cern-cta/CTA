# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import override

from cta.cli.display.formatters import DataClassBaseFormatter
from cta.sdk.models import FailedRequest


class FailedRequestFormatter(DataClassBaseFormatter[FailedRequest], dataclass_type=FailedRequest):
    """Custom Dataclass Formatter for [FailedRequest][cta.sdk.models.failed_request.FailedRequest]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            "id",
            "request_type",
            "requester_name",
            "requester_group",
            "archive_file.archive_id",
            "archive_file.storage_class_name",
            "archive_file.creation_time",
            "archive_file.size",
            "tape_pool_name",
            "total_retries",
            "logs",
        ]
