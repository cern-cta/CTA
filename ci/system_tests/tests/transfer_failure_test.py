# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
import re
import shlex
import time
import uuid
from pathlib import Path

from system_tests.helpers.error_expectations import ErrorExpectations
from system_tests.helpers.hosts import (
    CtaCliHost,
    CtaTapedHost,
    EosClientHost,
    EosMgmHost,
)
from system_tests.helpers.utils.temp_resources import TempDiskInstanceSpace, TempDiskSystem
from system_tests.helpers.utils.timeout import Timeout
from system_tests.helpers.utils.utils import find_line, wait_for_condition


def test_retrieve_with_unreachable_free_space_endpoint(
    eos_client: EosClientHost,
    cta_cli: CtaCliHost,
    cta_taped: CtaTapedHost,
    disk_instance_name: str,
    test_dir: Path,
) -> None:
    resource_name = f"unreachable_space_{uuid.uuid4().hex}"
    # An absolute .invalid name fails resolution without waiting for XRootD's connection retries.
    query = "eos:cta-free-space.invalid.:default"
    log_file = shlex.quote(str(cta_taped.log_file_path))

    try:
        cta_cli.set_all_drives_down()
        cta_cli.set_drive_up(cta_taped.drive_name)
        file_path = eos_client.generate_and_archive_file(disk_instance_name, test_dir / resource_name)
        # Match the unique filename, allowing URL query parameters, within the catalogue's 100-character limit.
        file_regexp = rf"/{re.escape(resource_name)}([?]|$)"

        # Create a temp new disk instance to retrieve to with our unreachable endpoint
        with (
            TempDiskInstanceSpace(
                cta_cli,
                resource_name,
                disk_instance_name,
                free_space_query_url=query,
                refresh_interval=1,
            ),
            TempDiskSystem(cta_cli, resource_name, disk_instance_name, resource_name, file_regexp),
        ):
            previous_lines = int(cta_taped.exec_with_output(f"wc -l < {log_file}"))
            eos_client.retrieve_file(disk_instance_name, file_path, wait_timeout_secs=120)

            # Find the warning in the logs
            wait_for_condition(
                lambda: bool(
                    find_line(
                        cta_taped.exec_with_output(f"tail -n +{previous_lines + 1} {log_file}"),
                        resource_name,
                        query,
                        "Failed to query disk-system free space; backpressure will not be applied.",
                    )
                )
            )
            eos_client.evict_file(disk_instance_name, file_path)
    finally:
        cta_cli.set_all_drives_up()


def test_retrieve_fails_when_disk_checksum_mismatches_tape(
    error_expectations: ErrorExpectations,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    test_dir: Path,
) -> None:
    # EOS rejects the recalled replica on close because its namespace checksum no longer matches the tape copy.
    # The retrieve must then fail and free the drive
    error_expectations.allow_message("Task failed: counting another error for this session")
    error_expectations.allow_message(
        "In RecallReportPacker::ReportError::execute(): failing retrieve job after exception."
    )
    error_expectations.allow_message("File writing to disk failed")
    error_expectations.allow_message("End of recall session with error(s)")
    error_expectations.allow_message(
        "In RetrieveMount::releaseDiskSpace(): reservation release request failed, driveName, "
        "diskSystem and mountId do not match."
    )

    failure_timeout_secs = 300
    cta_cli.set_all_drives_up()
    file_path = eos_client.generate_and_archive_file(
        disk_instance_name, test_dir / "retrieve_checksum_mismatch", append_uid=True
    )

    # Corrupt the checksum directly in QuarkDB, using the MGM's own QDB connection settings
    file_metadata = dict(
        field.split("=", 1)
        for field in eos_mgm.exec_with_output(f"eos file info '{file_path}' -m").split()
        if "=" in field
    )

    def set_checksum(checksum: str) -> None:
        eos_mgm.exec(
            "eos-ns-inspect change-fid --no-dry-run "
            '--members "$(awk \'$1 == "mgmofs.qdbcluster" {print $2}\' /etc/xrd.cf.mgm)" '
            '--password-file "$(awk \'$1 == "mgmofs.qdbpassword_file" {print $2}\' /etc/xrd.cf.mgm)" '
            f"--fid {file_metadata['fid']} --new-checksum {shlex.quote(checksum)}"
        )
        eos_mgm.exec("eos ns cache drop -f && eos ns cache drop -d")
        metadata = eos_mgm.exec_with_output(f"eos file info '{file_path}' -m")
        assert f"xs={checksum}" in metadata.split(), f"EOS checksum was not updated: {metadata}"

    original_checksum = file_metadata["xs"]
    try:
        set_checksum("00000000")
        eos_client.retrieve_file(disk_instance_name, file_path, wait=False)

        # A non-empty sys.retrieve.error shows that CTA reported the failed retrieve back to EOS
        retrieve_error = ""
        with Timeout(failure_timeout_secs) as t:
            while not t.expired:
                attributes = eos_mgm.exec_with_output(f"eos attr ls '{file_path}'")
                match = re.search(r'^sys\.retrieve\.error="(.+)"$', attributes, re.MULTILINE)
                if match:
                    retrieve_error = match.group(1)
                    break
                time.sleep(1)
    finally:
        # CTA checks the EOS checksum against the archived copy before accepting deletion.
        set_checksum(original_checksum)

    def drive_states() -> dict[str, str]:
        drives = json.loads(cta_cli.exec_with_output("cta-admin --json drive ls"))
        return {drive["driveName"]: drive["driveStatus"] for drive in drives}

    assert retrieve_error, (
        f"Retrieve of {file_path} was not reported as failed within {failure_timeout_secs}s; drives: {drive_states()}"
    )
    print(f"Retrieve failed as expected: {retrieve_error}")
    # CTA forwards the disk system's rejection, so users can see why the retrieve failed
    assert "checksum" in retrieve_error, f"sys.retrieve.error does not explain the failure: {retrieve_error}"

    wait_for_condition(lambda: "DRAINING_TO_DISK" not in drive_states().values(), timeout_secs=30)

    assert eos_client.is_file_on_tape_only(disk_instance_name, file_path)

    eos_client.delete_file(disk_instance_name, file_path)
