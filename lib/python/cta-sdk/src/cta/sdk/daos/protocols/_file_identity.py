# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""The two ways the file Dao protocols designate an archived file, for the implementations of their overloads."""

from dataclasses import dataclass


@dataclass(frozen=True)
class ArchiveFileIdentity:
    """A file designated by its archive file ID."""

    archive_id: int


@dataclass(frozen=True)
class DiskFileIdentity:
    """A file designated by its disk file ID on a disk instance."""

    disk_file_id: str
    disk_instance_name: str


FileIdentity = ArchiveFileIdentity | DiskFileIdentity


def file_identity(args: tuple[object, ...]) -> FileIdentity:
    """Resolve the positional arguments of the `(archive_id)` / `(disk_file_id, disk_instance_name)` overloads.

    Raises:
        TypeError: If `args` matches neither overload, e.g. a disk file ID without its disk instance.
    """
    match args:
        # bool is a subclass of int, but never an archive ID
        case (int() as archive_id,) if not isinstance(archive_id, bool):
            return ArchiveFileIdentity(archive_id)
        case (str() as disk_file_id, str() as disk_instance_name):
            return DiskFileIdentity(disk_file_id, disk_instance_name)
        case _:
            raise TypeError(f"Expected (archive_id: int) or (disk_file_id: str, disk_instance_name: str), got {args!r}")
