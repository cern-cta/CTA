# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import override

from cta.cli.display.formatters import DataClassBaseFormatter
from cta.sdk.models import File, RecycleBinTapeFile

FILE_COLUMNS = [
    "archive_file.archive_id",
    "tape_file.vid",
    "archive_file.size",
    "tape_file.fseq",
    "tape_file.block_id",
    "archive_file.storage_class_name",
    "archive_file.creation_time",
]
"""The default columns of a [File][cta.sdk.models.file.File] table."""


class FileFormatter(DataClassBaseFormatter[File], dataclass_type=File):
    """Custom Dataclass Formatter for [File][cta.sdk.models.file.File]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return FILE_COLUMNS


class RecycleBinTapeFileFormatter(DataClassBaseFormatter[RecycleBinTapeFile], dataclass_type=RecycleBinTapeFile):
    """Custom Dataclass Formatter for [RecycleBinTapeFile][cta.sdk.models.recycle_bin_tape_file.RecycleBinTapeFile]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [f"file.{column}" for column in FILE_COLUMNS]
