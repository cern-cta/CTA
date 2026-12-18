# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import contextlib
from pathlib import Path

import pytest

from system_tests.fixtures.repack import RepackParams
from system_tests.helpers.error_expectations import ErrorExpectations
from system_tests.helpers.hosts import CtaCliHost, EosClientHost, EosMgmHost
from system_tests.helpers.repack import submit_repack_request, wait_for_repack_completion

FAILURE_FILE_COUNT = 3


@pytest.fixture
def failure_vid(
    repack_setup: None,
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    disk_instance_name: str,
    repack_params: RepackParams,
    test_dir: Path,
) -> str:
    """Keep the failure workload separate from copies whose temporary routes have been removed."""
    tapes = cta_cli.list_writable_tapes()
    empty = next((t for t in tapes if t["state"] == "ACTIVE" and int(t["lastFseq"]) == 0), None)
    assert empty is not None, "Repack failure test requires an empty active tape"
    vid = str(empty["vid"])

    # The pool and route must live as long as the archived files, until catalogue teardown.
    name = f"repack_failure_{vid}"
    cta_cli.exec(f"cta-admin tp add -n {name} --vo vo -p 0 -m 'Repack failure test'")
    cta_cli.exec(f"cta-admin tape ch --vid {vid} --tapepool {name}")
    cta_cli.exec(f"cta-admin sc add -n {name} -c 1 --vo vo -m 'Repack failure test'")
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {name} --tapepool {name} --copynb 1 -m 'Repack failure test'"
    )
    eos_mgm.exec(f"eos attr set sys.archive.storage_class={name} '{test_dir}'")
    eos_client.generate_and_archive_files(
        disk_instance_name,
        test_dir / "retrieve_failure",
        file_count=FAILURE_FILE_COUNT,
        file_size_kb=repack_params.file_size_kb,
        parallelism=repack_params.process_count,
    )
    assert cta_cli.get_number_of_files_on_tape(vid) == FAILURE_FILE_COUNT
    return vid


def test_repack_job_stuck_running_when_all_retrieves_fail(
    cta_cli: CtaCliHost,
    eos_mgm: EosMgmHost,
    repack_buffer_dir: Path,
    failure_vid: str,
    disk_instance_name: str,
    error_expectations: ErrorExpectations,
) -> None:
    """Repack must reach Failed when every retrieve fails before an archive job can be created."""
    vid = failure_vid
    buffer = repack_buffer_dir / vid
    # Pre-create the directory so every write fails regardless of when the drive starts.
    eos_mgm.exec(f"eos mkdir {buffer} && eos chmod 555 {buffer}")
    cta_cli.modify_tape_state(vid, "REPACKING")
    try:
        submit_repack_request(cta_cli, vid, disk_instance_name, repack_buffer_dir, move_only=True, submit_only=True)
        cta_cli.wait_for_repack_request_expansion(vid, wait_timeout_secs=60)

        # Expected log noise from failed XRootD writes and terminated mount sessions.
        error_expectations.allow_message("Notified client of end session with error")
        error_expectations.allow_message("Failed to open file for write")
        error_expectations.allow_message("File writing to disk failed")
        error_expectations.allow_message("Task failed: counting another error for this session")
        error_expectations.allow_message(
            "In RecallReportPacker::ReportError::execute(): failing retrieve job after exception."
        )
        error_expectations.allow_message("End of recall session with error(s)")

        repack = wait_for_repack_completion(cta_cli, vid, timeout_secs=240)
        assert int(repack["totalFilesToRetrieve"]) == FAILURE_FILE_COUNT, repack
        assert int(repack["failedToRetrieveFiles"]) == FAILURE_FILE_COUNT, repack
        assert repack["status"] == "Failed", repack
    finally:
        cta_cli.remove_repack_request(vid)
        cta_cli.modify_tape_state(vid, "ACTIVE")
        # Restore write permission so the fixture teardown can remove the VID subdir.
        with contextlib.suppress(Exception):
            eos_mgm.exec(f"eos chmod 777 {buffer}")
