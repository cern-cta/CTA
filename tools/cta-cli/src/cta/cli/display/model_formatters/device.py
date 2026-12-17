# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import override

from cta.cli.display.formatters import ModelBaseFormatter
from cta.common.models import flatten_model_type
from cta.tapeserver.sdk.repositories.protocols.drive import LocatedNamedDrive
from cta.tapeserver.sdk.repositories.protocols.library import NamedLibrary


class LocatedNamedDriveFormatter(ModelBaseFormatter[LocatedNamedDrive], model_type=LocatedNamedDrive):
    """Custom Dataclass Formatter for [Drive][cta.sdk.models.drive.Drive]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            name
            for name, _ in flatten_model_type(
                self.model_type,
                max_depth=None,
                include_properties=True,
            )
        ]


class NamedLibraryFormatter(ModelBaseFormatter[NamedLibrary], model_type=NamedLibrary):
    """Custom Dataclass Formatter for [Drive][cta.sdk.models.drive.Drive]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            name
            for name, _ in flatten_model_type(
                self.model_type,
                max_depth=None,
                include_properties=True,
            )
        ]
