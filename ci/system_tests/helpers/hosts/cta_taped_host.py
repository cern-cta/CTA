# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import shlex
import tomllib
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

from system_tests.helpers.connections.remote_connection import RemoteConnection

from .remote_host import RemoteHost


@dataclass
class CatalogueMediaTypeConf:
    """Shared media-type properties used for catalogue registration."""

    capacity_bytes: int
    cartridge: str


@dataclass
class MediaTypeConf:
    """Properties of one media type as declared in library.toml."""

    name: str
    capacity_bytes: int
    vid_prefix: str
    count: int


@dataclass
class VirtualLibraryConf:
    """Parsed contents of a virtual library.toml file."""

    name: str
    media_types: list[MediaTypeConf]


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
        device: str = self.exec_with_output("printenv DRIVE_DEVICE")
        if not device.startswith("/dev/") and not device.startswith(self._VIRTUAL_DRIVE_SCHEME):
            device = "/dev/" + device
        return device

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
    def library_device(self) -> str:
        device: str = self.exec_with_output("printenv LIBRARY_DEVICE")
        if not device.startswith("/dev/"):
            device = "/dev/" + device
        return device

    @cached_property
    def logical_library_name(self) -> str:
        return self.exec_with_output("printenv LOGICAL_LIBRARY_NAME")

    def label_tapes(self, tapes: list[str]) -> None:
        for tape in tapes:
            self.label_tape(tape)

    def label_tape(self, tape: str) -> None:
        self.exec(f"cta-tape-label --vid {tape} --force")

    _VIRTUAL_DRIVE_SCHEME = "virtual://"

    @cached_property
    def is_virtual(self) -> bool:
        """True when this taped pod uses virtual drives (DriveDevice starts with "virtual://")."""
        return self.drive_device.startswith(self._VIRTUAL_DRIVE_SCHEME)

    @cached_property
    def virtual_library_root(self) -> Path:
        """Library root extracted from the DriveDevice URI ("virtual://<base_dir>")."""
        return Path(self.drive_device.removeprefix(self._VIRTUAL_DRIVE_SCHEME))

    # TODO: Read setup inventory from deployment configuration instead of through taped pods.
    def read_virtual_media_types(self) -> dict[str, CatalogueMediaTypeConf]:
        """Read the shared catalogue media types provisioned by the infrastructure chart."""
        path = self.virtual_library_root / "config" / "media-types.json"
        data = json.loads(self.exec_with_output(f"cat {shlex.quote(str(path))}"))
        return {
            name: CatalogueMediaTypeConf(capacity_bytes=definition["capacityBytes"], cartridge=definition["cartridge"])
            for name, definition in data.items()
        }

    def read_virtual_library_conf(self) -> VirtualLibraryConf:
        """Read and parse the library.toml from the shared volume mounted in this pod."""
        conf_path = self.virtual_library_root / "config" / self.logical_library_name / "library.toml"
        raw = self.exec_with_output(f"cat {shlex.quote(str(conf_path))}")
        data = tomllib.loads(raw)
        lib = data["library"]
        media_types = [
            MediaTypeConf(
                name=mt["name"],
                capacity_bytes=mt["capacityBytes"],
                vid_prefix=mt["vidPrefix"],
                count=mt["count"],
            )
            for mt in lib.get("mediaTypes", [])
        ]
        return VirtualLibraryConf(
            name=lib["name"],
            media_types=media_types,
        )
