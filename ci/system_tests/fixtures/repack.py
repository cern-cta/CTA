# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
import uuid
from dataclasses import dataclass
from pathlib import Path

import pytest
from system_tests.helpers.hosts import CtaCliHost, EosClientHost, EosMgmHost
from system_tests.helpers.repack import REPACK_MOUNT_POLICY, REPACK_VO
from system_tests.helpers.test_config import TestConfig


@dataclass
class RepackParams:
    file_size_kb: int
    process_count: int


@pytest.fixture(scope="session")
def repack_params(test_config: TestConfig) -> RepackParams:
    repack_config = test_config["tests"]["repack"]
    return RepackParams(
        file_size_kb=repack_config["file_size_kb"],
        process_count=repack_config["process_count"],
    )


@pytest.fixture(scope="session")
def repack_setup(cta_cli: CtaCliHost, disk_instance_name: str) -> None:
    """Reuse catalogue entries when resuming against an existing deployment."""
    vos = json.loads(cta_cli.exec_with_output("cta-admin --json vo ls"))
    if not any(vo["name"] == REPACK_VO for vo in vos):
        cta_cli.exec(
            f"cta-admin virtualorganization add --vo {REPACK_VO} --readmaxdrives 1 "
            f'--writemaxdrives 1 --diskinstance {disk_instance_name} --isrepackvo true --comment "vo for repack"'
        )

    policies = json.loads(cta_cli.exec_with_output("cta-admin --json mp ls"))
    if not any(policy["name"] == REPACK_MOUNT_POLICY for policy in policies):
        cta_cli.exec(
            f"cta-admin mountpolicy add --name {REPACK_MOUNT_POLICY} --archivepriority 2 "
            "--minarchiverequestage 1 --retrievepriority 2 --minretrieverequestage 1 "
            '--comment "repack mountpolicy for ctasystest"'
        )


@pytest.fixture
def repack_buffer_dir(
    eos_mgm: EosMgmHost, eos_client: EosClientHost, disk_instance_name: str, request: pytest.FixtureRequest
) -> Path:
    # Needs to be a different dir than test_dir. It must live outside of the workflow configured directories
    path = eos_mgm.base_dir_path / "repack" / f"{request.function.__name__}_{uuid.uuid4().hex[:6]}"
    eos_mgm.exec(f"eos mkdir -p {path}")
    eos_mgm.exec(f"eos chmod 1777 {path}")

    print(f"Testing the repack buffer URL at root://{disk_instance_name}/{path}")
    eos_client.exec(f"eos root://{disk_instance_name} ls -d {path} 1> /dev/null")
    print("\tTesting the insertion of a test file in the buffer URL")
    tmp_file_path = eos_client.exec_with_output("mktemp /tmp/repack_buffer_test_file.XXXX")
    tmp_file_name = Path(tmp_file_path).name
    eos_client.exec(
        f"KRB5CCNAME=/tmp/user1/krb5cc_0 xrdcp {tmp_file_path} root://{disk_instance_name}/{path}/{tmp_file_name}"
    )
    print(f"\tFile {tmp_file_path} written in root://{disk_instance_name}/{path}/{tmp_file_name}")
    print("\tDeleting test file from the test directory")
    eos_client.exec(f"eos root://{disk_instance_name} rm {path}/{tmp_file_name}")
    print("Test repack buffer URL OK, returning the path")

    return path  # Technically we could yield and cleanup after, but keeping them around makes for easier debugging
