# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import shlex
import tomllib
from functools import cached_property
from pathlib import Path
from typing import Any

from system_tests.helpers.connections.remote_connection import RemoteConnection

from .remote_host import RemoteHost


class CtaTapedHost(RemoteHost):
    def __init__(self, conn: RemoteConnection) -> None:
        super().__init__(conn)

    @cached_property
    def log_file_path(self) -> Path:
        return Path("/var") / "log" / "cta" / "cta-taped.log"

    @cached_property
    def drive_name(self) -> str:
        return self.exec_with_output("printenv DRIVE_NAME")

    @cached_property
    def process_name(self) -> str:
        return "taped"

    @cached_property
    def drive_device(self) -> str:
        return self.exec_with_output("printenv DRIVE_DEVICE")

    @cached_property
    def drive_control_path(self) -> str:
        return self.exec_with_output("printenv DRIVE_CONTROL_PATH")

    @cached_property
    def drive_index(self) -> int:
        control_path = self.drive_control_path
        index = control_path.removeprefix("smc")
        if control_path.startswith("smc") and index.isdigit():
            return int(index)
        raise RuntimeError(f"Could not determine drive index from DRIVE_CONTROL_PATH={control_path}")

    @cached_property
    def logical_library_name(self) -> str:
        return self.exec_with_output("printenv LOGICAL_LIBRARY_NAME")

    def label_tapes(self, tapes: list[str]) -> None:
        for tape in tapes:
            self.label_tape(tape)

    def label_tape(self, tape: str) -> None:
        self.exec(f"cta-tape-label --vid {tape} --force")

    # Virtual tape related functionality

    _VIRTUAL_DRIVE_SCHEME = "virtual:"

    @cached_property
    def is_virtual(self) -> bool:
        """True when this taped pod uses virtual drives."""
        return self.drive_device.startswith(self._VIRTUAL_DRIVE_SCHEME)

    @cached_property
    def virtual_library_root(self) -> Path:
        """Absolute local path from a virtual drive URI."""
        path = self.drive_device.removeprefix(self._VIRTUAL_DRIVE_SCHEME).removeprefix("//")
        if not self.is_virtual or not path.startswith("/"):
            raise ValueError(f"Expected an absolute virtual library path, got {self.drive_device!r}")
        return Path(path)

    def read_virtual_media_types(self) -> list[dict[str, Any]]:
        """Read the shared catalogue media types provisioned by the infrastructure chart."""
        path = self.virtual_library_root / "config" / "media-types.toml"
        data = tomllib.loads(self.exec_with_output(f"cat {shlex.quote(str(path))}"))
        return data["media_types"]

    def read_virtual_tapes_in_slots(self) -> dict[str, str]:
        """Read slot inventory and media types in one remote call for clean-deployment setup."""
        root = self.virtual_library_root
        library = self.logical_library_name
        slots = root / "contents" / library / "slots"
        metadata = root / "config" / library / "tapes"
        # Each cartridge's TOML becomes a table keyed by its provisioned alphanumeric VID.
        command = f"""set -eu
cd {shlex.quote(str(slots))}
for tape in *.tape; do
    [ -f "$tape" ] || continue
    vid=${{tape%.tape}}
    printf '\\n["%s"]\\n' "$vid"
    cat {shlex.quote(str(metadata))}/"$vid.toml"
done
"""
        data = tomllib.loads(self.exec_with_output(command))
        return {vid: tape["media_type"] for vid, tape in data.items()}
