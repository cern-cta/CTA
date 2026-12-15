# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import auto
from typing import Annotated, Any, Final, cast, override

from cta.sdk.units import Byte, Percentage

from .metadata import Metadata
from .named_enum import NamedEnum


def _non_negative_int(fields: dict[str, Any], name: str) -> int:
    """Filter out negative integers and bools."""
    value = fields[name]
    # `bool` is a subclass of `type`
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"Invalid verification status, `{name}` is not a non-negative integer: {value!r}")
    return value


@dataclass
class VerificationStatus:
    """Tape verification status information.

    Attributes:
        date: Date of verification
        status: Verification status
        file_submitted_count: Number of files submitted for verification
        file_verified_count: Number of files verified
        file_failed_count: Number of files that failed verification
    """

    date: datetime
    status: str
    file_submitted_count: int
    file_verified_count: int
    file_failed_count: int

    @classmethod
    def from_json(cls, raw: str) -> VerificationStatus | None:
        """Parse the JSON the catalogue stores (`{"date": <epoch>, "status": ..., "files_submitted": ...}`).

        Returns:
            The status, or None for an empty string (no verification).

        Raises:
            ValueError: If `raw` is not that JSON object, with its date and counts as non-negative integers.
            KeyError: If a field is missing.
        """
        if not raw.strip():
            return None
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError(f"Invalid verification status, not a JSON object: {raw!r}")  # noqa: TRY004
        fields = cast("dict[str, Any]", data)
        status = fields["status"]
        if not isinstance(status, str):
            raise ValueError(f"Invalid verification status, `status` is not a string: {status!r}")  # noqa: TRY004
        try:
            date = datetime.fromtimestamp(_non_negative_int(fields, "date"), tz=UTC)
        except (OverflowError, OSError) as e:
            raise ValueError(f"Invalid verification status, `date` is out of range: {fields['date']!r}") from e
        return cls(
            date=date,
            status=status,
            file_submitted_count=_non_negative_int(fields, "files_submitted"),
            file_verified_count=_non_negative_int(fields, "files_verified"),
            file_failed_count=_non_negative_int(fields, "files_failed"),
        )

    def to_json(self) -> str:
        """Return the JSON the catalogue stores, as `tape ch --verificationstatus` expects it."""
        return json.dumps(
            {
                "date": int(self.date.timestamp()),
                "status": self.status,
                "files_submitted": self.file_submitted_count,
                "files_verified": self.file_verified_count,
                "files_failed": self.file_failed_count,
            }
        )


@dataclass(frozen=True)
class TapeLog:
    """Which drive did something to a tape, and when (the `TapeLog` of the catalogue).

    Attributes:
        drive_name: Drive name.
        time: When.
    """

    drive_name: str
    time: datetime


@dataclass
class TapeMetadata(Metadata):
    """Tape metadata information.

    Attributes:
        label: Which drive labeled the tape and when, None if it was not labeled.
        last_write: Which drive wrote the tape last and when, None if it was not written.
        last_read: Which drive read the tape last and when, None if it was not read.
        update_state_time: Time when state was updated
        update_state_info: Information about state update
        write_mount_count: Number of write mounts.
        read_mount_count: Number of read mounts.
    """

    label: TapeLog | None
    last_write: TapeLog | None
    last_read: TapeLog | None
    update_state_time: datetime
    update_state_info: str
    write_mount_count: int
    read_mount_count: int


class LabelFormat(NamedEnum):
    """The format of the labels and headers written on a tape.

    Attributes:
        CTA: CTA's own format
        OSM: Open Storage Manager
        ENSTORE: Enstore
        ENSTORE_LARGE: Enstore with large files
    """

    CTA = auto()
    OSM = auto()
    ENSTORE = auto()
    ENSTORE_LARGE = auto()


class TapeState(NamedEnum):
    """
    Tape tape_session possible states.

    Attributes:
        ACTIVE: The tape is in good condition to allow a user to read data from it or to write data to it.
        DISABLED: The tape cannot be mounted, but can still have retrieve requests queued to it.
        BROKEN: A tape can stay in this state for long and it is very likely that it is its very last state.
        EXPORTED: A tape can stay in this state for long. It means that the tape was removed from the tape library.
        REPACKING: A tape should be moved to REPACKING state before the operator submits a repack request. Otherwise,
            the repack request won't be accepted.
        REPACKING_DISABLED: The state REPACKING_DISABLED is similar to DISABLED, but for repacking tapes (we can't move
            out of repacking states while a repack is ongoing).
    """

    ACTIVE = auto()
    DISABLED = auto()
    BROKEN = auto()
    EXPORTED = auto()
    REPACKING = auto()
    REPACKING_DISABLED = auto()


@dataclass
class TapeStatistics:
    """Statistics about a tape's usage.

    Attributes:
        physical_usage: In bytes.
        logical_usage: In bytes.
        is_dirty: True if the tape is marked dirty.
        last_fseq: Last file sequence position.
        is_full: True when the tape is full.
        file_count: Number of files on the tape.
    """

    physical_usage: Annotated[int, Byte]
    logical_usage: Annotated[int, Byte]
    is_dirty: bool
    last_fseq: int
    is_full: bool
    file_count: int


@dataclass
class Tape:
    """Represents a physical tape within CTA.

    Attributes:
        vid: Volume identifier.
        media_type_name: Media type name.
        vendor: Vendor name.
        purchase_order: Purchase order number.
        logical_library_name: Logical library name.
        physical_library_name: Physical library name.
        tape_pool_name: Tape pool name.
        virtual_organization_name: Virtual organization name.
        encryption_key_name: None if the tape is not encrypted.
        capacity: Capacity in bytes.
        format: Format of the labels and headers, set during a label operation.
        state: Current state of the tape.
        state_reason: Reason for the tape's state.
        verification_status: Optional verification status.
        statistics: Tape usage statistics.
        metadata: Tape metadata.
    """

    vid: Final[str]
    media_type_name: str
    vendor: str
    purchase_order: str
    logical_library_name: str
    physical_library_name: str
    tape_pool_name: str
    virtual_organization_name: str
    encryption_key_name: str | None
    capacity: Annotated[int, Byte]
    format: LabelFormat
    state: TapeState
    state_reason: str
    verification_status: VerificationStatus | None

    statistics: TapeStatistics
    metadata: TapeMetadata

    @override
    def __str__(self) -> str:
        return f"Tape({self.vid})"

    def key(self) -> str:
        """Return the key identifying the resource."""
        return self.vid

    @property
    def usage_ratio(self) -> Annotated[float, Percentage]:
        """Usage ratio of the tape (0..1)."""
        physical_usage = self.statistics.physical_usage
        total = physical_usage if self.statistics.is_full else max(physical_usage, self.capacity)
        return self.statistics.logical_usage / max(total, 1)

    @property
    def is_empty(self) -> bool:
        """Checks if a tape volume is empty."""
        return (
            not self.statistics.is_full
            and self.statistics.physical_usage == 0
            and self.statistics.last_fseq == 0
            and self.statistics.file_count == 0
        )
