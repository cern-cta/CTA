# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from typing import Any, override

from cta.cli.display.encoders import TableFieldEncoder, encode_table_field
from cta.cli.display.formatters import DataClassBaseFormatter, TableEntry
from cta.cli.models.drive import EnrichedDrive
from cta.sdk.models import Drive, DriveOperatingState
from rich.text import Text


def add_session_speed(json_object: dict[str, Any], drive: Drive) -> dict[str, Any]:
    """Add the speed, a property of the tape session, to the JSON object of a drive."""
    if drive.tape_session is not None:
        json_object["tape_session"]["speed"] = drive.tape_session.speed
    return json_object


class DriveFormatter(DataClassBaseFormatter[Drive], dataclass_type=Drive):
    """Custom Dataclass Formatter for [Drive][cta.sdk.models.drive.Drive]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            "name",
            "host_name",
            "logical_library_name",
            "state",
            "tape_session.mount_type",
            "tape_session.state",
            "tape_session.vid",
            "tape_session.tape_pool_name",
            "tape_session.virtual_organization_name",
            "tape_session.file_transferred_count",
            "tape_session.speed",
            "state_change_age",
            "metadata.last_refresh_age",
            "state_reason",
        ]

    @override
    def _json_object(self, obj: Drive) -> dict[str, Any]:
        return add_session_speed(super()._json_object(obj), obj)

    @override
    def table_entry(self, obj: Drive) -> TableEntry:
        custom_field_encoders: dict[str, TableFieldEncoder] = {
            "tape_session.mount_type": lambda value, *col_types: Text(
                encode_table_field(value, *col_types).plain.replace("RING", "").replace("ING", "")
            ),
            "state": lambda value, *col_types: encode_table_field(
                {
                    (DriveOperatingState.UP, DriveOperatingState.DOWN): "STARTING",
                    (DriveOperatingState.DOWN, DriveOperatingState.UP): "STOPPING",
                }.get((obj.desired_state, obj.state), obj.state),
                *col_types,
            ),
        }

        return [
            custom_field_encoders.get(col_name, encode_table_field)(value, *col_types)
            for value, col_name, col_types in zip(
                self._raw_table_entry(obj), self._raw_columns_names(), self._raw_columns_types(), strict=False
            )
        ]


class EnrichedDriveFormatter(DataClassBaseFormatter[EnrichedDrive], dataclass_type=EnrichedDrive):
    """Custom Dataclass Formatter for [EnrichedDrive][cta.cli.models.drive.EnrichedDrive]."""

    @override
    def _default_raw_columns_names(self) -> list[str]:
        return [
            "name",
            "host_name",
            "logical_library_name",
            "state",
            "tape_session.mount_type",
            "tape_session.state",
            "tape_session.vid",
            "tape_session.tape_pool_name",
            "tape_session.virtual_organization_name",
            "tape_session.file_transferred_count",
            "tape_session.speed",
            "state_change_age",
            "metadata.last_refresh_age",
            "local_serial_number",
            "location.address",
            "location.ordinal",
            "state_reason",
        ]

    @override
    def _json_object(self, obj: EnrichedDrive) -> dict[str, Any]:
        return add_session_speed(super()._json_object(obj), obj)

    @override
    def table_entry(self, obj: EnrichedDrive) -> TableEntry:
        custom_field_encoders: dict[str, TableFieldEncoder] = {
            "tape_session.state": lambda value, *col_types: Text(
                encode_table_field(value, *col_types).plain.replace("RING", "").replace("ING", "")
            ),
            "state": lambda value, *col_types: encode_table_field(
                {
                    (DriveOperatingState.UP, DriveOperatingState.DOWN): "START",
                    (DriveOperatingState.DOWN, DriveOperatingState.UP): "STOP",
                }.get((obj.desired_state, obj.state), obj.state),
                *col_types,
            ),
        }

        return [
            custom_field_encoders.get(col_name, encode_table_field)(value, *col_types)
            for value, col_name, col_types in zip(
                self._raw_table_entry(obj), self._raw_columns_names(), self._raw_columns_types(), strict=False
            )
        ]
