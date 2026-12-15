# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True)
class TapeFile:
    """A copy of an archived file on tape.

    Attributes:
        vid: Volume id of the tape.
        copy_number: Number of this copy of the file (1..N).
        block_id: Block id on the tape.
        fseq: File position on the tape.
    """

    vid: Final[str]
    copy_number: int
    block_id: int
    fseq: Final[int]

    def key(self) -> tuple[str, int]:
        """Return the key identifying the copy: its tape and position on the tape."""
        return (self.vid, self.fseq)
