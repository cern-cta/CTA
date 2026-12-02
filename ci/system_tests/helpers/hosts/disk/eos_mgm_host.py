# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import datetime
import json
import re
import shlex
from functools import cached_property
from pathlib import Path
from typing import override

from packaging.version import Version

from system_tests.helpers.connections.remote_connection import RemoteConnection

from .disk_instance_host import DiskInstanceHost
from .eos_constants import EOS_ARCHIVE_GROUP, EOS_STORAGE_CLASS, EOS_WEBDAV_PORT


class EosMgmHost(DiskInstanceHost):
    def __init__(self, conn: RemoteConnection) -> None:
        super().__init__(conn)

    @property
    @override
    def instance_name(self) -> str:
        return self._instance_name

    # Cache the remote lookup behind the shared property interface.
    @cached_property
    def _instance_name(self) -> str:
        return self._version_field("EOS_INSTANCE")

    def _version_field(self, field: str) -> str:
        # Read directly so a failed EOS command cannot be hidden by a successful jq process.
        output = self.exec_with_output("eos --json version")
        entries = json.loads(output)["version"]
        value = next((entry[field] for entry in entries if field in entry), None)
        if not isinstance(value, str) or not value.strip():
            raise RuntimeError(
                f"Expected a nonempty {field} in 'eos --json version' on {self.name}. Response: {output}"
            )
        return value

    @property
    @override
    def base_dir_path(self) -> Path:
        return Path("/eos") / self.instance_name

    @property
    @override
    def archive_group(self) -> str:
        return EOS_ARCHIVE_GROUP

    @property
    @override
    def storage_class(self) -> str:
        return EOS_STORAGE_CLASS

    @property
    @override
    def webdav_url(self) -> str:
        return f"https://{self.instance_name}:{EOS_WEBDAV_PORT}"

    @cached_property
    def eos_version(self) -> Version:
        return Version(self._version_field("EOS_SERVER_VERSION"))

    def generate_wlcg_token(
        self,
        sub: str,
        scope: str,
        *,
        issuer: str = "https://localhost:4443",
        keyid: str = "ctaeos",
        timeout: int = 60,
        audience: str = "ctaeos",
    ) -> str:
        claims = [
            ("sub", sub),
            ("scope", scope),
            ("aud", audience),
        ]
        claim_args = [f"--claim '{name}={value}'" for name, value in claims]

        print(f"Generating a WLCG token with key id {keyid}")
        token = self.exec_with_output(
            f"eos scitoken create --expires $(($(date +%s) + {timeout})) "
            f"--issuer {issuer} --keyid '{keyid}' --profile wlcg "
            f"{' '.join(claim_args)}"
        )
        if not token:
            raise RuntimeError(f"WLCG token generation returned an empty token for key id {keyid}")
        return token

    @cached_property
    def workflow_dir(self) -> Path:
        return Path(self.base_dir_path) / "proc" / "cta" / "workflow"

    @override
    def force_remove_directory(self, directory: Path) -> None:
        self.exec(f"eos rm -rF --no-confirmation {directory} 2>/dev/null || true")

    @override
    def list_entries_in_directory(self, directory: Path) -> list[str]:
        # This function counts both files and subdirectories
        return self.exec_with_output(f"eos ls {directory}").splitlines()

    @override
    def list_subdirectories_in_directory(self, directory: Path) -> list[str]:
        output = self.exec_with_output(f"eos ls -l {directory}")
        lines = output.splitlines()

        return [line.split()[-1] for line in lines if line.startswith("d")]

    @override
    def list_files_in_directory(self, directory: Path) -> list[str]:
        output = self.exec_with_output(f"eos ls -l {directory}")
        lines = output.splitlines()

        return [line.split()[-1] for line in lines if line.startswith("-")]

    @override
    def num_files_in_directory(self, directory: Path) -> int:
        # Note that for now this also counts subdirectories
        return int(self.exec_with_output(f"eos ls {directory} | wc -l"))

    @override
    def num_files_on_tape_only(self, directory: Path) -> int:
        return int(self.exec_with_output(f'eos ls {directory} -y | grep "d0::t1" | wc -l'))

    @override
    def num_files_on_disk_only(self, directory: Path) -> int:
        listing = self.exec_with_output(f"eos ls {shlex.quote(str(directory))} -y")
        return sum(bool(re.match(r"^d[1-9][0-9]*::t0\b", line)) for line in listing.splitlines())

    def get_report_file_path(self) -> Path:
        now = datetime.datetime.now()
        base_path = Path("/var") / "log" / "eos" / "report" / f"{now:%Y}" / f"{now:%m}"
        file_name = f"{now:%Y}{now:%m}{now:%d}.eosreport"
        return base_path / file_name

    @override
    def mkdir(self, directory: Path, parent: bool = True) -> None:
        flags = ""
        if parent:
            flags += "-p"
        self.exec(f'eos mkdir {flags} "{directory}"')
