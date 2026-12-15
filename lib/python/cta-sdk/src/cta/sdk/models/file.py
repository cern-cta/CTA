# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Final, override

from .archive_file import ArchiveFile, DiskFile
from .tape_file import TapeFile


@dataclass
class File:
    """A copy of an archived file on tape, with the disk-side metadata of the file.

    Identified by its archive file, tape and position on the tape.

    Attributes:
        archive_file: The archived file.
        tape_file: The copy on tape.
        disk_file: The file on the disk instance.
    """

    archive_file: Final[ArchiveFile]
    tape_file: Final[TapeFile]
    disk_file: DiskFile

    def key(self) -> tuple[int, str, int]:
        """Return the key identifying the copy: its archive ID, tape and position on the tape."""
        return (self.archive_file.archive_id, self.tape_file.vid, self.tape_file.fseq)

    @override
    def __str__(self) -> str:
        return f"File({self.archive_file.archive_id},{self.tape_file.vid},{self.tape_file.fseq})"
