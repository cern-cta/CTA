# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import re
from dataclasses import dataclass
from datetime import datetime
from enum import auto
from typing import Annotated, Final, override

from cta.sdk.units import Byte

from .named_enum import NamedEnum

_HEX_DIGITS = re.compile(r"[0-9a-f]*")


class ChecksumAlgorithm(NamedEnum):
    """Checksum algorithms, valued by their protobuf names (`cta.common.ChecksumBlob.Checksum.Type`)."""

    ADLER32 = auto()
    CRC32 = auto()
    CRC32C = auto()
    MD5 = auto()
    SHA1 = auto()
    CRC64 = auto()
    SHA256 = auto()
    XXHASH64 = auto()
    BLAKE3 = auto()
    HWH64 = auto()


@dataclass(frozen=True)
class Checksum:
    """Checksum information for a stored file.

    Attributes:
        type: The checksum algorithm.
        value: Hex representation of the checksum, most significant byte first. Normalized on creation to lowercase,
            with an even number of digits and no `0x` prefix, so that equal checksums compare equal.

    Raises:
        ValueError: If the value is not hexadecimal.
    """

    type: ChecksumAlgorithm
    value: str

    def __post_init__(self) -> None:
        digits = self.value.lower().removeprefix("0x")
        if not _HEX_DIGITS.fullmatch(digits):
            raise ValueError(f"Invalid {self.type.name} checksum, not a hexadecimal value: {self.value!r}")
        # The dataclass is frozen: set the normalized value the way its own __init__ does.
        object.__setattr__(self, "value", digits.zfill(len(digits) + len(digits) % 2))


@dataclass(frozen=True)
class Owner:
    """Owner of a file on a disk instance.

    Attributes:
        uid: User id.
        gid: Group id.
    """

    uid: int
    gid: int


@dataclass
class DiskFile:
    """Representation of a file on a disk instance.

    Attributes:
        id: Disk file id on the disk instance.
        disk_instance_name: Disk instance name.
        path: Path of the file on the disk instance.
        owner: Owner of the file on the disk instance.
    """

    id: Final[str]
    disk_instance_name: Final[str]
    path: str
    owner: Owner

    @override
    def __str__(self) -> str:
        return f"DiskFile({self.id},{self.disk_instance_name})"

    def key(self) -> tuple[str, str]:
        """Return the key identifying the resource."""
        return (self.id, self.disk_instance_name)


@dataclass
class ArchiveFile:
    """Representation of an archived file.

    Attributes:
        archive_id: Unique id in CTA which identifies the disk file.
        storage_class_name: Name of the storage class.
        creation_time: Archival time when the first copy of the file was written.
        size: Number of bytes of the file.
        checksums: Checksums of the file, at most one per algorithm.
    """

    archive_id: Final[int]
    storage_class_name: str
    creation_time: datetime
    size: Annotated[int, Byte]
    checksums: list[Checksum]

    @override
    def __str__(self) -> str:
        return f"ArchiveFile({self.archive_id})"

    def key(self) -> int:
        """Return the key identifying the resource."""
        return self.archive_id
