# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from datetime import datetime
from typing import Final, override

from .file import File


@dataclass(eq=False)
class RecycleBinTapeFile:
    """A deleted copy of an archived file, kept in the recycle bin of the catalogue.

    Identified by the key of its file.

    Attributes:
        file: The file, as it was before its deletion.
        disk_file_id_when_deleted: Disk file id the file had when it was deleted.
        deletion_time: Time when the file was deleted.
        deletion_reason: Reason for deletion.
        virtual_organization_name: Name of the virtual organization the file belonged to.
    """

    file: Final[File]
    disk_file_id_when_deleted: str
    deletion_time: datetime
    deletion_reason: str
    virtual_organization_name: str

    @override
    def __str__(self) -> str:
        archive_id, vid, fseq = self.file.archive_file.archive_id, self.file.tape_file.vid, self.file.tape_file.fseq
        return f"RecycleBinTapeFile({archive_id},{vid},{fseq})"

    @override
    def __hash__(self) -> int:
        return hash(self.file)

    @override
    def __eq__(self, other: object):
        if not isinstance(other, RecycleBinTapeFile):
            return False
        return self.file == other.file
