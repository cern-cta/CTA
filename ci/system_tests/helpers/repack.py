# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import contextlib
import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from system_tests.helpers.hosts import CtaCliHost
from system_tests.helpers.utils import Timeout

REPACK_VO = "vo_repack"
# The policy name must contain "repack" to allow mounting disabled tapes.
REPACK_MOUNT_POLICY = "repack_ctasystest"


def get_dest_tape_pools(cta_cli: CtaCliHost, source_vid: str) -> list[str]:
    """Return the tape-pool name of every destination tape reported by repack ls."""
    repack_ls = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {source_vid}"))
    pools: list[str] = []
    for dest in repack_ls[0].get("destinationInfos", []):
        tape_info = json.loads(cta_cli.exec_with_output(f"cta-admin --json tape ls --vid {dest['vid']}"))
        pools.extend(t["tapepool"] for t in tape_info)
    return pools


def submit_repack_request(
    cta_cli: CtaCliHost,
    vid_to_repack: str,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    add_copies_only: bool = False,
    move_only: bool = False,
    with_back_pressure: bool = False,
    no_recall: bool = False,
    max_files_to_select: int | None = None,
    submit_only: bool = False,
    on_submitted: Callable[[], None] | None = None,
) -> None:
    """Submit a repack request and wait for it to complete.

    on_submitted, if given, runs right after the repack request is submitted and before the
    (possibly long, possibly timing-out) wait for completion below - so a caller that needs to
    register cleanup for the just-submitted request can do so before anything that might raise.
    """
    repack_timeout_secs = 120

    config_str = ", ".join(f"{k}={v}" for k, v in locals().items() if k != "cta_cli")
    print(f"\nTesting with the following options: {config_str}\n")

    assert not (add_copies_only and move_only)  # Mutually exclusive
    assert not (with_back_pressure and submit_only)  # Mutually exclusive

    print(f"Deleting existing repack request for VID {vid_to_repack}")
    cta_cli.remove_repack_request(vid_to_repack)

    print(f"Marking the tape {vid_to_repack} as full before Repacking it")
    cta_cli.exec(f"cta-admin tape ch --vid {vid_to_repack} --full true")

    if with_back_pressure:
        _enable_backpressure(cta_cli, disk_instance_name, repack_buffer_dir)

    recycle_tape_file_json = json.loads(
        cta_cli.exec_with_output(f"cta-admin --json recycletf ls --vid {vid_to_repack}")
    )
    nb_recycle_tape_file_prev = len(recycle_tape_file_json)

    # Construct and submit repack request
    print(f"Submitting repack request for VID {vid_to_repack}, buffer directory: {repack_buffer_dir}")

    extra_repack_options: list[str] = []
    total_files_on_tape = None
    if max_files_to_select is not None:
        total_files_on_tape = cta_cli.get_number_of_files_on_tape(vid_to_repack)
        assert max_files_to_select <= total_files_on_tape
        print(f"Partial repack covering {max_files_to_select}/{total_files_on_tape} files from tape {vid_to_repack}")
        extra_repack_options.append(f"--maxfilestoselect {max_files_to_select}")
    if move_only:
        extra_repack_options.append("-m")
    if add_copies_only:
        extra_repack_options.append("-a")
    if no_recall:
        extra_repack_options.append("--nr")

    repack_options_str: str = " ".join(extra_repack_options)
    cta_cli.exec(
        f"cta-admin repack add --mountpolicy {REPACK_MOUNT_POLICY} --vid {vid_to_repack} "
        f"--bufferurl root://{disk_instance_name}/{repack_buffer_dir} {repack_options_str}"
    )

    if on_submitted is not None:
        on_submitted()

    if submit_only:
        return

    if with_back_pressure:
        _release_backpressure_when_sleeping(cta_cli, vid_to_repack, repack_timeout_secs)

    request = wait_for_repack_completion(cta_cli, vid_to_repack, repack_timeout_secs)
    _verify_repack(
        cta_cli,
        vid_to_repack,
        request,
        total_files_on_tape,
        max_files_to_select,
        add_copies_only,
        nb_recycle_tape_file_prev,
    )


def _enable_backpressure(cta_cli: CtaCliHost, disk_instance_name: str, repack_buffer_dir: Path) -> None:
    # Leave several polling intervals to observe the sleeping queue before it retries.
    sleep_secs = 5
    print("Backpressure test: setting too high free space requirements")
    ds_ls_json = json.loads(cta_cli.exec_with_output("cta-admin --json ds ls"))
    if not any(item.get("name") == "repackBuffer" for item in ds_ls_json):
        dis_name = "repackDiskInstanceSpace"
        add_disk_instance_space_cmd = (
            f"cta-admin dis add "
            f"  -n {dis_name} "
            f"  --di {disk_instance_name} "
            f"  -u 'eosSpace:default' "
            f"  -i 5 "
            f"  -m 'Repack test dis'"
        )
        cta_cli.exec(add_disk_instance_space_cmd)

        add_disk_system_cmd = (
            f"cta-admin ds add "
            f"  -n repackBuffer "
            f"  --di {disk_instance_name} "
            f"  --dis {dis_name} "
            f"  -r 'root://{disk_instance_name}/{repack_buffer_dir}' "
            f"  -f 111222333444555 "
            f"  -s {sleep_secs} "
            f"  -m 'Repack test buffer ds'"
        )
        cta_cli.exec(add_disk_system_cmd)
    else:
        print("Disk system repackBuffer already defined. Ensuring too high free space requirements.")
        cta_cli.exec(f"cta-admin ds ch -n repackBuffer -f 111222333444555 -s {sleep_secs}")

    cta_cli.exec("cta-admin ds ls")


def _release_backpressure_when_sleeping(cta_cli: CtaCliHost, vid_to_repack: str, repack_timeout_secs: int) -> None:
    print("Backpressure test: waiting to see a report of sleeping retrieve queue.")

    with Timeout(repack_timeout_secs) as t:
        is_sleeping = False
        while not is_sleeping and not t.expired:
            with contextlib.suppress(json.JSONDecodeError, KeyError, TypeError):
                queues = json.loads(cta_cli.exec_with_output("cta-admin --json sq"))
                # Check if our target VID is currently sleeping for space
                is_sleeping = any(q.get("vid") == vid_to_repack and q.get("sleepingForSpace") is True for q in queues)

            if not is_sleeping:
                print(
                    f"\tWaiting for retrieve queue for tape {vid_to_repack} to be sleeping: Seconds passed = "
                    f"{int(time.time() - t.start)}"
                )
                time.sleep(1)

        if t.expired:
            raise TimeoutError(
                f"Retrieve queue for tape {vid_to_repack} failed to sleep within {repack_timeout_secs} seconds"
            )

    print("Turning free space requirement to one byte (zero is not allowed).")
    cta_cli.exec_with_output("cta-admin ds ch -n repackBuffer -f 1")
    print(cta_cli.exec_with_output("cta-admin ds ls"))


def wait_for_repack_completion(cta_cli: CtaCliHost, vid: str, timeout_secs: int) -> dict[str, Any]:
    """Wait for a terminal state, including reporting after the transfer queues empty."""
    with Timeout(timeout_secs) as timer:
        while not timer.expired:
            with contextlib.suppress(json.JSONDecodeError):
                requests = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid}"))
                if requests and requests[0]["status"] in ("Complete", "Failed"):
                    return requests[0]
            time.sleep(1)

    for command in ("sq", "dr ls", f"repack ls --vid {vid}", f"--json repack ls --vid {vid}"):
        print(cta_cli.exec_with_output(f"cta-admin {command}"))
    raise TimeoutError(f"Repack of tape {vid} failed to finish within {timeout_secs} seconds")


def _verify_repack(
    cta_cli: CtaCliHost,
    vid_to_repack: str,
    repack_request: dict[str, Any],
    total_files_on_tape: int | None,
    max_files_to_select: int | None,
    add_copies_only: bool,
    nb_recycle_tape_file_prev: int,
) -> None:
    recycletf_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json recycletf ls --vid {vid_to_repack}"))
    destination_infos = repack_request.get("destinationInfos", [])
    # Check for Repack Failure status
    if repack_request.get("status") == "Failed":
        print(f"Repack failed for tape {vid_to_repack}.")
        print(json.dumps(repack_request, indent=4))
        # Print destination table if data exists
        if len(destination_infos) != 0:
            print(f"{'DestinationVID':<15}\t{'NbFiles':<10}\t{'totalSize'}")
            for dest in destination_infos:
                print(f"{dest['vid']:<15}\t{dest['files']:<10}\t{dest['bytes']}")

        pytest.fail("Repack request failed")

    # Use the count before a limited repack moves files off the tape.
    if total_files_on_tape is not None and max_files_to_select is not None:
        all_files_selected = bool(repack_request.get("allFilesSelectedAtStart"))

        if total_files_on_tape > max_files_to_select:
            assert not all_files_selected
        else:
            assert all_files_selected
            files_remaining = cta_cli.get_number_of_files_on_tape(vid_to_repack)
            if add_copies_only:
                # AddCopiesOnly reads the source copies but never replaces or removes them - a
                # successful run leaves every source file exactly where it was.
                assert files_remaining == total_files_on_tape
            else:
                assert files_remaining == 0

    if len(destination_infos) != 0:
        print(f"{'DestinationVID':<15}\t{'NbFiles':<10}\t{'totalSize'}")
        for dest in destination_infos:
            print(f"{dest['vid']:<15}\t{dest['files']:<10}\t{dest['bytes']}")

    nb_archived_files = int(repack_request["archivedFiles"])
    nb_files_to_retrieve = int(repack_request["totalFilesToRetrieve"])
    user_provided_files = int(repack_request["userProvidedFiles"])
    nb_recycle_tape_files_new = len(recycletf_ls_json)
    nb_recycle_tape_files = nb_recycle_tape_files_new - nb_recycle_tape_file_prev

    files_left_to_retrieve = int(repack_request["filesLeftToRetrieve"])
    files_left_to_archive = int(repack_request["filesLeftToArchive"])
    nb_destination_vids = len(destination_infos)
    nb_archived_destination_files = sum(int(dest["files"]) for dest in destination_infos)

    print(f"Number of archived files = {nb_archived_files} (spread over {nb_destination_vids} tapes)")
    print(f"Number of files to retrieve = {nb_files_to_retrieve}")
    print(f"Number of new recycled tape files = {nb_recycle_tape_files}")
    print(f"Number of files left to retrieve = {files_left_to_retrieve}")
    print(f"Number of files left to archive = {files_left_to_archive}")
    print(f"Number of files that failed to retrieve = {int(repack_request['failedToRetrieveFiles'])}")
    print(f"Number of files that failed to archive = {int(repack_request['failedToArchiveFiles'])}")
    print(f"Repack request status = {repack_request.get('status')}")

    assert files_left_to_retrieve == 0
    assert files_left_to_archive == 0
    assert nb_archived_destination_files == nb_archived_files
    if add_copies_only:
        # AddCopiesOnly never replaces the source tape file - it only adds a new tape file row for
        # the missing copy - so no tape file is ever recycled here, no matter how many are
        # retrieved and re-read to produce that new copy.
        assert nb_recycle_tape_files == 0
    else:
        assert nb_recycle_tape_files - user_provided_files == nb_files_to_retrieve

    print(f"Repack request on VID {vid_to_repack} succeeded\n")
