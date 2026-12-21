# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Catalogue lookup of the tape copies of an archived EOS file."""

import json
import shlex
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from system_tests.helpers.hosts import CtaToolsCliHost, EosClientHost


@dataclass(frozen=True)
class TapeFileLookup:
    """What `cta-admin tf ls` reports for one disk file, with the ids used to ask for it."""

    fxid: str
    disk_file_id: str  # the decimal form of fxid, as the scheduler rows store it
    tape_files: list[dict[str, Any]]  # one entry per tape copy, each with its "af" and "tf" parts


def lookup_tape_files(
    eos_client: EosClientHost,
    cta_tools_cli: CtaToolsCliHost,
    disk_instance_name: str,
    file_path: Path,
    *,
    expected_copies: int | None = None,
) -> TapeFileLookup:
    """Resolve the EOS fxid of the file, then list its tape copies in the catalogue."""
    file_info = json.loads(eos_client.file_info(disk_instance_name, file_path, json_output=True))
    fxid = file_info["fxid"]
    tape_files = json.loads(
        cta_tools_cli.exec_with_output(f"cta-admin --json tf ls --fxid {fxid} -i {shlex.quote(disk_instance_name)}")
    )
    if expected_copies is not None:
        assert len(tape_files) == expected_copies, (
            f"Expected {expected_copies} tape file(s) for {file_path}, got {len(tape_files)}"
        )
    return TapeFileLookup(fxid=fxid, disk_file_id=str(int(fxid, 16)), tape_files=tape_files)
