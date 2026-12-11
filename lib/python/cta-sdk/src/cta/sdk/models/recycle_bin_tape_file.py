# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from datetime import datetime
from typing import override

from .tape_file import TapeFile


@dataclass(eq=False)
class RecycleBinTapeFile(TapeFile):
    """Represent a file in the recycle bin.

    Attributes:
        deletion_time: Time when the file was deleted
        deletion_reason: Reason for deletion
        virtual_organization_name: Name of the virtual organization
        disk_file_id_when_deleted: Disk file id the file had when it was deleted
    """

    deletion_time: datetime
    deletion_reason: str
    virtual_organization_name: str
    disk_file_id_when_deleted: str

    @override
    def __str__(self) -> str:
        return f"RecycleBinFile({self.archive_id},{self.vid},{self.fseq})"
