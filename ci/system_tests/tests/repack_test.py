# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import contextlib
import json
import shlex
import time
import uuid
from collections.abc import Callable, Generator
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

import pytest

from system_tests.helpers.error_expectations import ErrorExpectations
from system_tests.helpers.hosts import CtaCliHost, CtaTapedHost, EosClientHost, EosMgmHost
from system_tests.helpers.test_config import TestConfig
from system_tests.helpers.utils import Timeout

Fixture = Annotated

# =========================================================================
#  Helpers
# =========================================================================


@dataclass
class RepackParams:
    file_size_kb: int
    process_count: int


@pytest.fixture(scope="module")
def repack_params(test_config: TestConfig) -> RepackParams:
    client_config = test_config["tests"]["repack"]
    return RepackParams(
        file_size_kb=client_config["file_size_kb"],
        process_count=client_config["process_count"],
    )


@pytest.fixture(scope="module")
def repack_vo_name() -> str:
    return "vo_repack"


@pytest.fixture(scope="module")
def repack_mp_name() -> str:
    return "repack_ctasystest"


@pytest.fixture(scope="module")
def repack_base_dir() -> Path:
    return Path("/var") / "log"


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


# =========================================================================
#  Internal Test (called from the tests below)
# =========================================================================


def _submit_repack_request(
    cta_cli: CtaCliHost,
    vid_to_repack: str,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    mount_policy_name: str,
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
                f"  -s 20 "
                f"  -m 'Repack test buffer ds'"
            )
            cta_cli.exec(add_disk_system_cmd)
        else:
            print("Disk system repackBuffer already defined. Ensuring too high free space requirements.")
            cta_cli.exec("cta-admin ds ch -n repackBuffer -f 111222333444555")

        cta_cli.exec("cta-admin ds ls")

    recycle_tape_file_json = json.loads(
        cta_cli.exec_with_output(f"cta-admin --json recycletf ls --vid {vid_to_repack}")
    )
    nb_recycle_tape_file_prev = len(recycle_tape_file_json)

    # Construct and submit repack request
    total_files_on_tape = cta_cli.get_number_of_files_on_tape(vid_to_repack)
    print(f"Submitting repack request for VID {vid_to_repack}, buffer directory: {repack_buffer_dir}")
    print(f"Number of files currently on VID {vid_to_repack}: {total_files_on_tape}")

    extra_repack_options: list[str] = []
    if max_files_to_select is not None:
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
        f"cta-admin repack add --mountpolicy {mount_policy_name} --vid {vid_to_repack} "
        f"--bufferurl root://{disk_instance_name}/{repack_buffer_dir} {repack_options_str}"
    )

    if on_submitted is not None:
        on_submitted()

    if submit_only:
        return

    # Now we wait
    if with_back_pressure:
        print("Backpressure test: waiting to see a report of sleeping retrieve queue.")

        with Timeout(repack_timeout_secs) as t:
            is_sleeping = False
            while not is_sleeping and not t.expired:
                with contextlib.suppress(json.JSONDecodeError, KeyError, TypeError):
                    queues = json.loads(cta_cli.exec_with_output("cta-admin --json sq"))
                    # Check if our target VID is currently sleeping for space
                    is_sleeping = any(
                        q.get("vid") == vid_to_repack and q.get("sleepingForSpace") is True for q in queues
                    )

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

    print("Waiting for repack to proceed.")
    with Timeout(repack_timeout_secs) as t:
        is_finished = False
        while not is_finished and not t.expired:
            with contextlib.suppress(json.JSONDecodeError, IndexError, KeyError):
                repack_ls_json = json.loads(
                    cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}")
                )
                if repack_ls_json and len(repack_ls_json) > 0:
                    status = repack_ls_json[0].get("status")
                    is_finished = status in ["Complete", "Failed"]

            if not is_finished:
                print(
                    f"\tWaiting for repack request on tape {vid_to_repack} to complete: Seconds passed = "
                    f"{int(time.time() - t.start)}"
                )
                time.sleep(1)

        if t.expired:
            print(f"Timed out after {repack_timeout_secs} seconds waiting for tape {vid_to_repack} to be repacked")
            print("Result of show queues")
            print(cta_cli.exec_with_output("cta-admin sq"))
            print("Result of dr ls")
            print(cta_cli.exec_with_output("cta-admin dr ls"))
            print("Result of Repack ls")
            print(cta_cli.exec_with_output(f"cta-admin repack ls --vid {vid_to_repack}"))

            try:
                repack_ls_json = json.loads(
                    cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}")
                )
                destination_infos = repack_ls_json[0].get("destinationInfos", [])
                if len(destination_infos) != 0:
                    print(f"{'DestinationVID':<15}\t{'NbFiles':<10}\t{'totalSize'}")
                    for dest in destination_infos:
                        print(f"{dest['vid']:<15}\t{dest['files']:<10}\t{dest['bytes']}")
            except Exception as e:
                # Prevent parsing crash from hiding the main failure logs above
                print(f"Parsing failed: {e}")

            raise TimeoutError(
                f"Retrieve queue for tape {vid_to_repack} failed to sleep within {repack_timeout_secs} seconds"
            )

    # Summary

    repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
    repack_request = repack_ls_json[0]

    recycletf_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json recycletf ls --vid {vid_to_repack}"))
    destination_infos = repack_request.get("destinationInfos", [])
    # Check for Repack Failure status
    if repack_request.get("status") == "Failed":
        print(f"Repack failed for tape {vid_to_repack}.")
        print(json.dumps(repack_ls_json, indent=4))
        # Print destination table if data exists
        if len(destination_infos) != 0:
            print(f"{'DestinationVID':<15}\t{'NbFiles':<10}\t{'totalSize'}")
            for dest in destination_infos:
                print(f"{dest['vid']:<15}\t{dest['files']:<10}\t{dest['bytes']}")

        pytest.fail("Repack request failed")

    # Check for Max Files Selection (partial repack)
    # Use the pre-repack total_files_on_tape (captured above) to determine whether we did a
    # partial selection: re-reading it post-repack would give the wrong count after a move_only
    # repack because exactly max_files_to_select files have been moved off the tape.
    if max_files_to_select is not None:
        all_files_selected = bool(repack_request.get("allFilesSelectedAtStart"))

        if total_files_on_tape > max_files_to_select:
            assert not all_files_selected
        else:
            assert all_files_selected
            files_remaining = len(json.loads(cta_cli.exec_with_output(f"cta-admin --json tf ls --vid {vid_to_repack}")))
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


def _lowest_fseq_archive_ids(cta_cli: CtaCliHost, vid: str, count: int) -> list[str]:
    """Archive IDs of the `count` lowest-fSeq tape files on `vid`.

    Repack expansion walks a tape in fSeq order, so combined with --maxfilestoselect these are
    exactly the files a repack of `vid` will select.
    """
    tape_files: list[dict[str, Any]] = json.loads(cta_cli.exec_with_output(f"cta-admin --json tf ls --vid {vid}"))
    tape_files.sort(key=lambda tf: int(tf["tf"]["fSeq"]))
    return [str(tf["af"]["archiveId"]) for tf in tape_files[:count]]


def _remove_tape_file_copies(cta_cli: CtaCliHost, vid: str, disk_instance: str, archive_ids: list[str]) -> None:
    """Remove the given archive files' copies from `vid`, verifying they are actually gone.

    Used by the add-copies tests to take back the extra copies they wrote, so those files do not
    outlive the temporary archive route that gave them a destination. The catalogue only accepts
    `tf rm` for a REPACKING_DISABLED or BROKEN tape, so the tape is moved to REPACKING_DISABLED
    for the duration and its original state restored afterwards - the transition runs inside the
    protected block so restoration is attempted even when it fails partway (it passes through
    REPACKING). Individual `tf rm` failures are tolerated (the copy may legitimately not exist),
    but the final check raises if a targeted copy survives: silently leaving a routeless copy
    behind is the failure mode this helper exists to prevent, and ExitStack chains rather than
    swallows an already-propagating test failure.
    """
    if not archive_ids:
        return
    # Nothing of ours on the tape (the repack never wrote the copies, or they are already gone):
    # skip the four state transitions and the per-id rm noise entirely.
    on_tape = {
        str(tf["af"]["archiveId"]) for tf in json.loads(cta_cli.exec_with_output(f"cta-admin --json tf ls --vid {vid}"))
    }
    targeted_ids = sorted(set(archive_ids) & on_tape)
    if not targeted_ids:
        return
    tape_ls: list[dict[str, Any]] = json.loads(cta_cli.exec_with_output(f"cta-admin --json tape ls --vid '{vid}'"))
    original_state = str(tape_ls[0]["state"])
    try:
        cta_cli.transition_tape_state(vid, "REPACKING_DISABLED")
        for archive_id in targeted_ids:
            result = cta_cli.exec(
                f"cta-admin tf rm -v {vid} -i {disk_instance} -I {archive_id} -r 'Test cleanup: added copy'",
                capture_output=True,
                throw_on_failure=False,
            )
            if not result.success:
                print(f"tf rm of archive id {archive_id} from {vid} failed: {result.stderr}")
    finally:
        cta_cli.transition_tape_state(vid, original_state)
    remaining_ids = {
        str(tf["af"]["archiveId"]) for tf in json.loads(cta_cli.exec_with_output(f"cta-admin --json tf ls --vid {vid}"))
    }
    leftovers = sorted(set(archive_ids) & remaining_ids)
    if leftovers:
        raise RuntimeError(
            f"Copies of archive ids {leftovers} are still on {vid} after cleanup; their archive route is about to be "
            f"removed, which would break expansion for whichever later test repacks this tape."
        )


# =========================================================================
#  Tests
# =========================================================================


def test_create_repack_vo(cta_cli: CtaCliHost, repack_vo_name: str, disk_instance_name: str) -> None:
    cta_cli.exec(
        f"cta-admin virtualorganization add --vo {repack_vo_name} --readmaxdrives 1 "
        f'--writemaxdrives 1 --diskinstance {disk_instance_name} --isrepackvo true --comment "vo '
        f'for repack"'
    )


def test_create_repack_mount_policy(cta_cli: CtaCliHost, repack_mp_name: str) -> None:
    # This mount policy is for repack: IT MUST CONTAIN THE `repack` STRING IN IT TO ALLOW MOUNTING DISABLED TAPES
    cta_cli.exec(
        f"cta-admin mountpolicy add --name {repack_mp_name} --archivepriority 2 "
        f"--minarchiverequestage 1 --retrievepriority 2 --minretrieverequestage 1 --comment "
        f'"repack mountpolicy for ctasystest"'
    )


# Apparently the tests flip out if you have multiple drives doing work, so for now we keep a single drive doing the work
# In a similar vein, be careful changing the order of the tests, because thing may break unexpectedly
def test_set_single_drive_up(cta_cli: CtaCliHost, cta_taped: CtaTapedHost) -> None:
    cta_cli.set_all_drives_down()
    cta_cli.set_drive_up(cta_taped.drive_name)


def test_archive_1_file(
    eos_client: EosClientHost,
    disk_instance_name: str,
    repack_params: RepackParams,
    test_dir: Path,
) -> None:
    eos_client.generate_and_archive_files(
        disk_instance_name,
        test_dir / "archive_1",
        file_count=1,
        file_size_kb=repack_params.file_size_kb,
        parallelism=repack_params.process_count,
    )


def test_repack_move_only_with_backpressure(
    cta_cli: CtaCliHost, repack_buffer_dir: Path, repack_mp_name: str, disk_instance_name: str
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")

    print(f'Launching the repack "move only" test on VID {vid_to_repack} (with backpressure)')
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
        move_only=True,
        with_back_pressure=True,
    )

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    cta_cli.reclaim_tape(vid_to_repack)


def test_repack_non_repacking_tape(
    cta_cli: CtaCliHost, repack_buffer_dir: Path, repack_mp_name: str, disk_instance_name: str
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()

    # We may want to parameterize this test in the future to remove some of this duplication and improve test
    # granularity
    # However, we need to ensure that we reuse the same tape in that case
    cta_cli.modify_tape_state(vid_to_repack, "DISABLED")
    print(f"Launching the repack request test on VID {vid_to_repack} with DISABLED state")
    with pytest.raises(RuntimeError):
        _submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
        )
        print("The repack command should have failed as the tape is DISABLED")

    cta_cli.modify_tape_state(vid_to_repack, "BROKEN")
    print(f"Launching the repack request test on VID {vid_to_repack} with BROKEN state")
    with pytest.raises(RuntimeError):
        _submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
        )
        print("The repack command should have failed as the tape is BROKEN")

    cta_cli.modify_tape_state(vid_to_repack, "EXPORTED")
    print(f"Launching the repack request test on VID {vid_to_repack} with EXPORTED state")
    with pytest.raises(RuntimeError):
        _submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
        )
        print("The repack command should have failed as the tape is EXPORTED")

    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    print(f"Launching the repack request test on VID {vid_to_repack} with ACTIVE state")
    with pytest.raises(RuntimeError):
        _submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
        )
        print("The repack command should have failed as the tape is ACTIVE")

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching the repack request test on VID {vid_to_repack} with REPACKING state")
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
    )

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    cta_cli.reclaim_tape(vid_to_repack)


def test_archive_1000_files(
    eos_client: EosClientHost,
    disk_instance_name: str,
    repack_params: RepackParams,
    test_dir: Path,
) -> None:
    eos_client.generate_and_archive_files(
        disk_instance_name,
        test_dir / "archive_1000",
        file_count=1000,
        file_size_kb=repack_params.file_size_kb,
        parallelism=repack_params.process_count,
    )


def test_repack_move_only_subset_of_files(
    cta_cli: CtaCliHost, repack_buffer_dir: Path, repack_mp_name: str, disk_instance_name: str
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    total_files_on_tape = cta_cli.get_number_of_files_on_tape(vid_to_repack)
    assert total_files_on_tape > 2
    number_of_files_to_repack = int(total_files_on_tape / 2)  # Number that covers only some of the files on tape

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(
        f'Launching the repack test "just move", with '
        f"{number_of_files_to_repack}/{total_files_on_tape} files, on VID {vid_to_repack}"
    )
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
        move_only=True,
        max_files_to_select=number_of_files_to_repack,
    )

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    with pytest.raises(RuntimeError):
        cta_cli.reclaim_tape(vid_to_repack)
        print("The reclaim command should have failed because the tape should still contain files")

    total_files_on_tape = cta_cli.get_number_of_files_on_tape(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(
        f'Launching the repack test "just move", with the remainder {total_files_on_tape} files, on VID {vid_to_repack}'
    )
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
        move_only=True,
        max_files_to_select=total_files_on_tape,
    )

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    cta_cli.reclaim_tape(vid_to_repack)


# Why 1152? No one knows...
def test_archive_1152_files(
    eos_client: EosClientHost,
    disk_instance_name: str,
    repack_params: RepackParams,
    test_dir: Path,
) -> None:
    eos_client.generate_and_archive_files(
        disk_instance_name,
        test_dir / "archive_1152",
        file_count=1152,
        file_size_kb=repack_params.file_size_kb,
        parallelism=repack_params.process_count,
    )


def _finished_tape_sessions(cta_taped: CtaTapedHost, mount_type: str) -> list[dict[str, Any]]:
    log_file = shlex.quote(str(cta_taped.log_file_path))
    lines = cta_taped.exec_with_output(f"grep -aF 'tape_session_finished' {log_file} || true")
    records = [json.loads(line) for line in lines.splitlines() if line.strip()]
    return [record for record in records if record.get("mountType") == mount_type]


@contextlib.contextmanager
def _assert_repack_sessions_report_repack_vo(cta_taped: CtaTapedHost, repack_vo_name: str) -> Generator[None]:
    """Assert that the wrapped repack's own tape sessions report the repack VO, not the pool owner's (#1814).

    Earlier tests in this module already completed repacks, so the taped log holds older
    tape_session_finished records that would satisfy a whole-log check while the wrapped repack's
    sessions are still unmounting - and could even mask a wrongly-attributed new session. The
    per-mount-type record counts are therefore snapshotted BEFORE the repack, and the check waits
    until the repack has finished at least one NEW Retrieve and one NEW ArchiveForRepack session,
    then asserts the VO on exactly those new records. Session-finished records are written at
    unmount, which can trail the repack's Complete status by a while, hence the poll. Monitoring
    aggregates per-VO volume from these records, which is what went wrong when pgsched reported
    repack archive sessions under the owner's VO.
    """
    archive_baseline = len(_finished_tape_sessions(cta_taped, "ArchiveForRepack"))
    retrieve_baseline = len(_finished_tape_sessions(cta_taped, "Retrieve"))

    yield

    new_archive: list[dict[str, Any]] = []
    new_retrieve: list[dict[str, Any]] = []
    with Timeout(120) as t:
        while not t.expired:
            new_archive = _finished_tape_sessions(cta_taped, "ArchiveForRepack")[archive_baseline:]
            new_retrieve = _finished_tape_sessions(cta_taped, "Retrieve")[retrieve_baseline:]
            if new_archive and new_retrieve:
                break
            time.sleep(2)
    assert new_archive, "the repack's ArchiveForRepack session never appeared in the taped log"
    assert new_retrieve, "the repack's Retrieve session never appeared in the taped log"
    wrong_archive = [(r.get("mountId"), r.get("vo")) for r in new_archive if r.get("vo") != repack_vo_name]
    assert not wrong_archive, (
        f"new ArchiveForRepack sessions reported a VO other than {repack_vo_name}: {wrong_archive}"
    )
    # The retrieve half of a repack already reported the repack VO before the #1814 fix - pin it so
    # the two directions cannot drift apart again. All retrieves inside the wrapped block are
    # repack retrieves: this module runs a single drive and nothing else is queued.
    wrong_retrieve = [(r.get("mountId"), r.get("vo")) for r in new_retrieve if r.get("vo") != repack_vo_name]
    assert not wrong_retrieve, (
        f"new repack Retrieve sessions reported a VO other than {repack_vo_name}: {wrong_retrieve}"
    )


def test_repack_move_only(
    cta_cli: CtaCliHost,
    cta_taped: CtaTapedHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    repack_vo_name: str,
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f'Launching the repack test "just move" on VID {vid_to_repack}')
    try:
        with _assert_repack_sessions_report_repack_vo(cta_taped, repack_vo_name):
            _submit_repack_request(
                cta_cli,
                vid_to_repack=vid_to_repack,
                disk_instance_name=disk_instance_name,
                repack_buffer_dir=repack_buffer_dir,
                mount_policy_name=repack_mp_name,
                move_only=True,
            )
    finally:
        # Always run, even when the VO assertion in the context manager's exit fails: skipping
        # these would leave the tape REPACKING with the request still queued and break the
        # order-dependent tests that follow. A cleanup failure here does not mask the assertion -
        # Python chains both exceptions in the traceback.
        cta_cli.remove_repack_request(vid_to_repack)
        cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
        cta_cli.reclaim_tape(vid_to_repack)


def test_repack_with_user_provided_files(
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    disk_instance_name: str,
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    number_of_user_provided_files = 10
    # For CTA to find user provided files, it needs two things:
    # 1. The directory name is the VID of the tape the user provided files are on
    # 2. The file name is the fseq of the file
    # Here we create the directory with the VID name
    repack_sub_dir = f"{repack_buffer_dir}/{vid_to_repack}"
    eos_mgm.exec(f"eos mkdir -p {repack_sub_dir}")
    # CTA must be able to delete the root-owned user-provided files after repacking.
    eos_mgm.exec(f"eos chmod 777 {repack_sub_dir}")
    print(
        f"Will inject {number_of_user_provided_files} files into the repack buffer directory to "
        f"simulate user provided files"
    )

    assert number_of_user_provided_files < cta_cli.get_number_of_files_on_tape(vid_to_repack)

    tape_file_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json tapefile ls --vid {vid_to_repack}"))

    # Create some user provided files by retrieving them manually and copying them onto the right path in the repack
    # buffer
    for tape_file in tape_file_ls_json[:number_of_user_provided_files]:
        disk_id = tape_file["df"]["diskId"]
        # Figure out the path on EOS from where we should copy
        eos_file_path_to_copy_from = Path(
            eos_mgm.exec_with_output(f"eos fileinfo fid:{disk_id} --path | cut -d':' -f2 | tr -d ' '")
        )
        # Retrieve the file so that it's on disk
        eos_client.retrieve_file(disk_instance_name, eos_file_path_to_copy_from)
        print(f"Copying the retrieved file {eos_file_path_to_copy_from} into the repack buffer {repack_sub_dir}")
        file_fseq = int(tape_file["tf"]["fSeq"])
        # Copy the file into the repack buffer. Note the file name MUST match the fseq of the file
        eos_mgm.exec(f"eos cp {eos_file_path_to_copy_from} {repack_sub_dir}/{file_fseq:09d}")

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching a repack request on VID {vid_to_repack}")
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
        move_only=True,
    )

    repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
    repack_request = repack_ls_json[0]
    user_provided_files = int(repack_request["userProvidedFiles"])
    archived_files = int(repack_request["archivedFiles"])
    retrieved_files = int(repack_request["retrievedFiles"])
    total_files_to_retrieve = int(repack_request["totalFilesToRetrieve"])
    total_files_to_archive = int(repack_request["totalFilesToArchive"])

    # The repack process should only retrieve the files not already present in the repack buffer
    assert total_files_to_retrieve == total_files_to_archive - user_provided_files
    assert retrieved_files == total_files_to_retrieve
    assert archived_files == total_files_to_archive

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    cta_cli.reclaim_tape(vid_to_repack)


def test_repack_just_add_copies_when_all_copies_already_present(
    cta_cli: CtaCliHost, disk_instance_name: str, repack_buffer_dir: Path, repack_mp_name: str
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f'Launching the repack test "just add copies" on VID {vid_to_repack} with all copies already on CTA')
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
        add_copies_only=True,
    )

    repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
    repack_request = repack_ls_json[0]
    archived_files = int(repack_request["archivedFiles"])
    retrieved_files = int(repack_request["retrievedFiles"])
    nb_destination_vids = len(repack_request.get("destinationInfos", []))

    # This tests works on files that already have the correct number of copies
    # That is why we expect the repack not to do anything
    assert archived_files == 0
    assert retrieved_files == 0
    assert nb_destination_vids == 0

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")


def test_repack_cancellation(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    postgres_scheduler_enabled: bool,
) -> None:
    cta_cli.set_all_drives_down()

    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching the repack request test on VID {vid_to_repack}")
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
        move_only=True,
        submit_only=True,  # immediately return after repack request has been submitted; no waiting
    )

    cta_cli.wait_for_repack_request_launch(vid_to_repack)
    cta_cli.wait_for_repack_request_expansion(vid_to_repack)

    nb_files_in_queue = cta_cli.count_files_in_queue(vid_to_repack)
    print(f"Expansion finished with the following number of files in the retrieve queue: {nb_files_in_queue}")
    if postgres_scheduler_enabled:
        assert nb_files_in_queue > 0

    cta_cli.remove_repack_request(vid_to_repack)

    print(
        f"Checking if the Retrieve queue of the VID {vid_to_repack} contains the Retrieve "
        f"Requests created from the Repack Request expansion"
    )
    nb_files_on_tape_to_repack = len(
        json.loads(cta_cli.exec_with_output(f"cta-admin --json tapefile ls --vid {vid_to_repack}"))
    )
    print(f"Number of files on tape {vid_to_repack}: {nb_files_on_tape_to_repack}")

    nb_files_in_queue = cta_cli.count_files_in_queue(vid_to_repack)
    print(f"After repack request deletion, number of files in the retrieve queue: {nb_files_in_queue}")
    if postgres_scheduler_enabled:
        assert nb_files_in_queue == 0
    else:
        # In case of the objectstore we expect the retrieve queue to still have jobs
        assert nb_files_in_queue == nb_files_on_tape_to_repack

    cta_cli.set_all_drives_up(wait=False)
    cta_cli.wait_for_queue_to_empty(vid_to_repack)
    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")


def test_repack_just_add_copies_with_missing_copy(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """--justaddcopies where a copy genuinely is missing.

    Regression guard for the scheduler-db backend crashing every AddCopiesOnly subrequest with
    "Active job or tape file not found for the given copy number" (setActiveCopyNumber() required
    a job for the recalled copy, which --justaddcopies never creates - see
    docs/.../scheduler-db/postgresql/repack-workflows.md), and for retrieve progress crediting
    zero retrieved files there (BASE_INSERT never fires for the source copy, so progress must not
    be derived from it). The other just-add-copies test above only covers the nothing-to-add case,
    which never reaches these code paths.

    Placed after test_repack_cancellation: that test needs its expansion to complete within a
    tight timeout right after a light predecessor, and this one does real archive work (see the
    test-ordering warning near test_set_single_drive_up).
    """
    second_tape_pool = "systest_addcopies2"
    # Bounded on purpose: the added copies outlive the test but their copy-2 archive route does
    # not, and a file whose copy has no route fails expansion for the WHOLE next repack of that
    # tape. Cleanup therefore removes the added copies again - practical only for a handful,
    # since each `tf rm` is a separate exec into the pod.
    files_to_select = 5

    # A tape whose files all still have ONE copy: a 2-copy file gets numberOfAdditionalCopies ==
    # 0 and AddCopiesOnly drops its subrequest, so a tape touched by an earlier add-copies test
    # would expand to nothing. Same helper, same reason, as test_repack_move_and_add_copies.
    vid_to_repack = cta_cli.get_first_vid_with_single_copy_files()

    # Destination must be ACTIVE, not merely non-full: the catalogue requires ACTIVE to mount a
    # tape for writing, and the new pool's only tape is this one.
    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    dest_tape = next(
        t for t in all_tapes if t["vid"] != vid_to_repack and not t.get("full", False) and t.get("state") == "ACTIVE"
    )
    dest_vid, original_dest_pool = dest_tape["vid"], dest_tape["tapepool"]

    # _submit_repack_request() marks the source tape full; capture the original value so a
    # previously-writable tape does not stay stuck full after this test.
    source_tape = next(t for t in all_tapes if t["vid"] == vid_to_repack)
    original_source_full = "true" if source_tape.get("full", False) else "false"

    # Clamped: _submit_repack_request() asserts maxfilestoselect <= the tape's file count, and
    # which tape the helper above returns depends on what earlier tests moved around.
    files_on_tape = cta_cli.get_number_of_files_on_tape(vid_to_repack)
    max_files_to_select = min(files_to_select, files_on_tape)

    # Expansion walks the tape in fSeq order, so with maxfilestoselect these are exactly the files
    # that will get a second copy - recorded now so cleanup can remove those copies again.
    added_copy_archive_ids = _lowest_fseq_archive_ids(cta_cli, vid_to_repack, max_files_to_select)
    print(
        f"Source tape {vid_to_repack} holds {files_on_tape} files, each with one tape copy. "
        f"--maxfilestoselect {max_files_to_select} limits this repack to the first "
        f"{len(added_copy_archive_ids)} files in tape sequence order."
    )
    print(f"Selected archive IDs: {', '.join(added_copy_archive_ids)}")

    # Each mutation registers its own rollback right after it succeeds, so a failure partway
    # through setup still cleans up exactly what was applied. Callbacks run in reverse order,
    # which also moves the tape out of second_tape_pool before the pool itself is removed.
    #
    # Route and pool removal are COUPLED to verified copy removal: ExitStack keeps running the
    # remaining callbacks after one raises, so an unconditional route removal after a failed copy
    # cleanup would leave routeless copies behind and break expansion for whichever later test
    # repacks the destination tape. Keeping the temporary route (and the pool it references)
    # on an already-failing run is the lesser evil, and is reported loudly.
    with contextlib.ExitStack() as cleanup:
        added_copies_verified_removed = True  # no copies exist until the repack is submitted

        def remove_temp_tape_pool() -> None:
            if not added_copies_verified_removed:
                print(f"Keeping tapepool {second_tape_pool}: the added copies were not verified removed")
                return
            cta_cli.exec(f"cta-admin tapepool rm --name {second_tape_pool}")

        def remove_temp_archive_route() -> None:
            if not added_copies_verified_removed:
                print("Keeping the copy-2 archive route: the added copies were not verified removed")
                return
            cta_cli.exec(
                f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 2 --archiveroutetype DEFAULT"
            )

        def remove_added_copies() -> None:
            nonlocal added_copies_verified_removed
            _remove_tape_file_copies(cta_cli, dest_vid, disk_instance_name, added_copy_archive_ids)
            added_copies_verified_removed = True

        cta_cli.exec(
            f"cta-admin tapepool add --name {second_tape_pool} --vo vo --partialtapesnumber 2 "
            f"--comment 'Temp {second_tape_pool} tapepool'"
        )
        cleanup.callback(remove_temp_tape_pool)

        cta_cli.exec(
            f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 --tapepool "
            f"{second_tape_pool} --archiveroutetype DEFAULT --comment 'ArchiveRoute2'"
        )
        cleanup.callback(remove_temp_archive_route)

        cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 2")
        cleanup.callback(
            lambda: cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 1")
        )
        print(
            f"Raised storage class {cta_storage_class} from 1 required copy to 2 for all files in the class. "
            "Changing the requirement writes no tape copies.\n"
            "  Before: 1 required - 1 existing = 0 copies to add per file.\n"
            "  After:  2 required - 1 existing = 1 copy to add per file.\n"
            f"  --justaddcopies: {len(added_copy_archive_ids)} selected files x 1 missing copy "
            f"= {len(added_copy_archive_ids)} new copies to write.\n"
            f"  The other {files_on_tape - len(added_copy_archive_ids)} files on {vid_to_repack} "
            "are outside this repack request.\n"
            f"  Keep the existing copies on {vid_to_repack} and write copy 2 to {dest_vid} in pool {second_tape_pool}."
        )

        # The new pool has no tapes, so the copy-2 archive job would have nowhere to mount - move
        # the selected tape in and restore it afterwards (pattern of the pool-routing tests).
        print(f"Moving {dest_vid} -> {second_tape_pool} to give the new copy somewhere to mount")
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {second_tape_pool}")
        cleanup.callback(lambda: cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {original_dest_pool}"))

        cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
        cleanup.callback(lambda: cta_cli.modify_tape_state(vid_to_repack, "ACTIVE"))
        # Let maintd's retrieve-queue statistics cache (and any refresh already in flight when the
        # state changed) observe REPACKING before expansion: selectBestVid4Retrieve() classifies by
        # the cached tape state, a stale ACTIVE rejects the tape for repack, and then every
        # subrequest fails creation and the request completes empty. CI cache ages are second-scale.
        time.sleep(3)
        # Submitting below is what marks the tape full - registered before that call so the
        # restore runs even if submission never gets that far.
        cleanup.callback(lambda: cta_cli.exec(f"cta-admin tape ch --vid {vid_to_repack} --full {original_source_full}"))

        # Take the added copies back off the destination tape; must run before the copy-2 route
        # removal, and is registered before the repack so a partial repack is covered too. From
        # here on copies may exist, so route/pool removal requires the verified flag again.
        added_copies_verified_removed = False
        cleanup.callback(remove_added_copies)

        # A plain lambda would return ExitStack.callback()'s own return value (it returns the
        # callback, to work as a decorator), which does not match on_submitted's () -> None.
        def register_repack_request_cleanup() -> None:
            cleanup.callback(lambda: cta_cli.remove_repack_request(vid_to_repack))

        print(f'Launching the repack test "just add copies" on VID {vid_to_repack} with a genuinely missing copy')
        _submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
            add_copies_only=True,
            max_files_to_select=max_files_to_select,
            on_submitted=register_repack_request_cleanup,
        )

        repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
        # Full dump: when this test fails on a counter, every other counter is the diagnosis.
        print(json.dumps(repack_ls_json, indent=2))
        repack_request = repack_ls_json[0]
        archived_files = int(repack_request["archivedFiles"])
        retrieved_files = int(repack_request["retrievedFiles"])

        assert int(repack_request["failedToRetrieveFiles"]) == 0
        assert int(repack_request["failedToArchiveFiles"]) == 0
        assert archived_files > 0
        assert retrieved_files > 0

        dest_pools = _get_dest_tape_pools(cta_cli, vid_to_repack)
        assert second_tape_pool in dest_pools, (
            f"Expected the new copy to land in {second_tape_pool!r}; got destination pools {dest_pools!r}."
        )


def test_repack_just_add_copies_with_missing_copy_and_user_provided_file(
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """--justaddcopies with a genuinely missing copy, where one file is user-provided.

    hasUserProvidedFile (expansion finding the file already in the repack buffer) is orthogonal
    to repack type, and before the fix this combination crashed exactly like any other
    AddCopiesOnly subrequest - it was just never exercised: the user-provided-file tests are all
    move_only, and the AddCopiesOnly tests had no user-provided file.
    """
    second_tape_pool = "systest_addcopies3"
    # Bounded, and the added copies removed again in cleanup - see the test above for why.
    files_to_select = 5

    # Single-copy tape with at least 2 files: one is staged as user-provided and the rest must
    # still be genuinely retrieved - the combination under test. The min_files filter belongs in
    # the selector, not an assert afterwards, so a one-file tape is skipped rather than failing
    # the test while a suitable tape exists. Single-copy for the same reason as the test above,
    # which runs just before this one and leaves its own source tape's files at 2 copies.
    vid_to_repack = cta_cli.get_first_vid_with_single_copy_files(min_files=2)

    # Destination tape and original source full flag, as in the test above.
    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    dest_tape = next(
        t for t in all_tapes if t["vid"] != vid_to_repack and not t.get("full", False) and t.get("state") == "ACTIVE"
    )
    dest_vid, original_dest_pool = dest_tape["vid"], dest_tape["tapepool"]
    source_tape = next(t for t in all_tapes if t["vid"] == vid_to_repack)
    original_source_full = "true" if source_tape.get("full", False) else "false"

    max_files_to_select = min(files_to_select, cta_cli.get_number_of_files_on_tape(vid_to_repack))

    # Expansion walks the tape in fSeq order, so with maxfilestoselect these are exactly the files
    # that will get a second copy - recorded now so cleanup can remove those copies again.
    added_copy_archive_ids = _lowest_fseq_archive_ids(cta_cli, vid_to_repack, max_files_to_select)

    with contextlib.ExitStack() as cleanup:
        # Stage exactly one user-provided file (mechanism mirrors test_repack_with_user_provided_files
        # above). It must be the LOWEST-fSeq file, or it would fall outside the maxfilestoselect
        # window and userProvidedFiles would stay 0. Staged inside the ExitStack with its own
        # removal registered: on success CTA deletes it from the buffer itself, but after a failure
        # it must not linger as a stray user-provided input for later repacks of this tape.
        repack_sub_dir = f"{repack_buffer_dir}/{vid_to_repack}"
        eos_mgm.exec(f"eos mkdir -p {repack_sub_dir}")
        eos_mgm.exec(f"eos chmod 777 {repack_sub_dir}")
        tape_file_ls_json: list[dict[str, Any]] = json.loads(
            cta_cli.exec_with_output(f"cta-admin --json tapefile ls --vid {vid_to_repack}")
        )
        tape_file_ls_json.sort(key=lambda tf: int(tf["tf"]["fSeq"]))
        user_provided_tape_file = tape_file_ls_json[0]
        disk_id = user_provided_tape_file["df"]["diskId"]
        eos_file_path_to_copy_from = Path(
            eos_mgm.exec_with_output(f"eos fileinfo fid:{disk_id} --path | cut -d':' -f2 | tr -d ' '")
        )
        eos_client.retrieve_file(disk_instance_name, eos_file_path_to_copy_from)
        user_provided_fseq = int(user_provided_tape_file["tf"]["fSeq"])
        staged_file_path = f"{repack_sub_dir}/{user_provided_fseq:09d}"
        print(f"Copying the retrieved file {eos_file_path_to_copy_from} into the repack buffer {repack_sub_dir}")
        eos_mgm.exec(f"eos cp {eos_file_path_to_copy_from} {staged_file_path}")

        def remove_staged_file() -> None:
            # rm failing is expected when the repack already deleted the file itself; what matters
            # is that the file is verifiably gone afterwards (as the tape-copy cleanup verifies for
            # its files), not what rm said - a permission or service error must not slip through.
            # Only an explicit not-found counts as absent: a failed lookup for any other reason
            # (EOS down, access denied) is surfaced instead of being mistaken for success.
            eos_mgm.exec(f"eos rm {staged_file_path}", capture_output=True, throw_on_failure=False)
            probe = eos_mgm.exec(f"eos fileinfo {staged_file_path}", capture_output=True, throw_on_failure=False)
            if probe.success:
                raise RuntimeError(f"Staged user-provided file {staged_file_path} is still in the repack buffer")
            probe_output = (probe.stderr + probe.stdout).lower()
            not_found_markers = ("no such file", "cannot stat", "does not exist")
            if not any(marker in probe_output for marker in not_found_markers):
                raise RuntimeError(
                    f"Could not verify the staged file {staged_file_path} is gone: {probe_output.strip()}"
                )

        cleanup.callback(remove_staged_file)

        # Route/pool removal coupled to verified copy removal - see the test above for why.
        added_copies_verified_removed = True  # no copies exist until the repack is submitted

        def remove_temp_tape_pool() -> None:
            if not added_copies_verified_removed:
                print(f"Keeping tapepool {second_tape_pool}: the added copies were not verified removed")
                return
            cta_cli.exec(f"cta-admin tapepool rm --name {second_tape_pool}")

        def remove_temp_archive_route() -> None:
            if not added_copies_verified_removed:
                print("Keeping the copy-2 archive route: the added copies were not verified removed")
                return
            cta_cli.exec(
                f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 2 --archiveroutetype DEFAULT"
            )

        def remove_added_copies() -> None:
            nonlocal added_copies_verified_removed
            _remove_tape_file_copies(cta_cli, dest_vid, disk_instance_name, added_copy_archive_ids)
            added_copies_verified_removed = True

        cta_cli.exec(
            f"cta-admin tapepool add --name {second_tape_pool} --vo vo --partialtapesnumber 2 "
            f"--comment 'Temp {second_tape_pool} tapepool'"
        )
        cleanup.callback(remove_temp_tape_pool)

        cta_cli.exec(
            f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 --tapepool "
            f"{second_tape_pool} --archiveroutetype DEFAULT --comment 'ArchiveRoute2'"
        )
        cleanup.callback(remove_temp_archive_route)

        cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 2")
        cleanup.callback(
            lambda: cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 1")
        )

        print(f"Moving {dest_vid} -> {second_tape_pool} to give the new copy somewhere to mount")
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {second_tape_pool}")
        cleanup.callback(lambda: cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {original_dest_pool}"))

        cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
        cleanup.callback(lambda: cta_cli.modify_tape_state(vid_to_repack, "ACTIVE"))
        # Cache settle before expansion - see the test above.
        time.sleep(3)
        cleanup.callback(lambda: cta_cli.exec(f"cta-admin tape ch --vid {vid_to_repack} --full {original_source_full}"))

        # Take the added copies back off the destination tape - see the test above.
        added_copies_verified_removed = False
        cleanup.callback(remove_added_copies)

        # See the identically-named helper in the test above for why this is not a lambda.
        def register_repack_request_cleanup() -> None:
            cleanup.callback(lambda: cta_cli.remove_repack_request(vid_to_repack))

        print(
            f'Launching the repack test "just add copies" on VID {vid_to_repack} with a missing copy and a '
            f"user-provided file"
        )
        _submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
            add_copies_only=True,
            max_files_to_select=max_files_to_select,
            on_submitted=register_repack_request_cleanup,
        )

        repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
        repack_request = repack_ls_json[0]
        user_provided_files = int(repack_request["userProvidedFiles"])
        archived_files = int(repack_request["archivedFiles"])
        retrieved_files = int(repack_request["retrievedFiles"])
        total_files_to_retrieve = int(repack_request["totalFilesToRetrieve"])
        total_files_to_archive = int(repack_request["totalFilesToArchive"])

        assert int(repack_request["failedToRetrieveFiles"]) == 0
        assert int(repack_request["failedToArchiveFiles"]) == 0
        assert user_provided_files == 1
        # The user-provided file needs a new copy like every retrieved one but is never itself
        # retrieved - the relationship test_repack_with_user_provided_files asserts for MoveOnly.
        assert total_files_to_retrieve == total_files_to_archive - user_provided_files
        assert retrieved_files == total_files_to_retrieve
        assert archived_files == total_files_to_archive

        dest_pools = _get_dest_tape_pools(cta_cli, vid_to_repack)
        assert second_tape_pool in dest_pools, (
            f"Expected the new copy to land in {second_tape_pool!r}; got destination pools {dest_pools!r}."
        )


def test_repack_with_user_provided_files_no_recall(
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    disk_instance_name: str,
) -> None:
    # See the comments in test_repack_with_user_provided_files
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    number_of_user_provided_files = 10
    print(f"Will inject {number_of_user_provided_files} files into the repack buffer directory")
    repack_sub_dir = f"{repack_buffer_dir}/{vid_to_repack}"
    eos_mgm.exec(f"eos mkdir -p {repack_sub_dir}")
    # CTA must be able to delete the root-owned user-provided files after repacking.
    eos_mgm.exec(f"eos chmod 777 {repack_sub_dir}")

    tape_file_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json tapefile ls --vid {vid_to_repack}"))

    assert number_of_user_provided_files < cta_cli.get_number_of_files_on_tape(vid_to_repack)

    for i in range(number_of_user_provided_files):
        tape_file = tape_file_ls_json[i + 1]
        disk_id = tape_file["df"]["diskId"]
        eos_file_path_to_copy_from = Path(
            eos_mgm.exec_with_output(f"eos fileinfo fid:{disk_id} --path | cut -d':' -f2 | tr -d ' '")
        )
        eos_client.retrieve_file(disk_instance_name, eos_file_path_to_copy_from)
        print(f"Copying the retrieved file {eos_file_path_to_copy_from} into the repack buffer {repack_sub_dir}")
        file_fseq = int(tape_file["tf"]["fSeq"])
        eos_mgm.exec(f"eos cp {eos_file_path_to_copy_from} {repack_sub_dir}/{file_fseq:09d}")

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching a repack request on VID {vid_to_repack}")
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
        move_only=True,
        no_recall=True,
    )

    repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
    repack_request = repack_ls_json[0]
    user_provided_files = int(repack_request["userProvidedFiles"])
    archived_files = int(repack_request["archivedFiles"])
    retrieved_files = int(repack_request["retrievedFiles"])
    total_files_to_retrieve = int(repack_request["totalFilesToRetrieve"])
    total_files_to_archive = int(repack_request["totalFilesToArchive"])

    assert total_files_to_retrieve == total_files_to_archive - user_provided_files
    assert retrieved_files == total_files_to_retrieve
    assert archived_files == total_files_to_archive
    assert archived_files == user_provided_files
    # Here lies the main difference with the test_repack_with_user_provided_files test:
    # Without recall, we skip the retrieval step, which means the only files archived will be the user provided ones
    assert total_files_to_archive == number_of_user_provided_files
    assert total_files_to_retrieve == 0

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")


# =========================================================================
#  Archive-route routing tests (must run before test_repack_move_and_add_copies
#  which leaves the catalogue in a modified state).
#
#  These tests run on both pgsched and objectstore: the route-selection logic
#  (REPACK wins over DEFAULT) lives in Scheduler::expandRepackRequest() which
#  is backend-agnostic.  pgsched had an additional bug (fixed in
#  moveJobsToDbActiveQueue) that caused the selected pool to be overwritten at
#  mount time; the tests below catch regressions in both the selection logic
#  and the pgsched propagation.
# =========================================================================


def _get_dest_tape_pools(cta_cli: CtaCliHost, source_vid: str) -> list[str]:
    """Return the tape-pool name of every destination tape reported by repack ls."""
    repack_ls = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {source_vid}"))
    pools: list[str] = []
    for dest in repack_ls[0].get("destinationInfos", []):
        tape_info = json.loads(cta_cli.exec_with_output(f"cta-admin --json tape ls --vid {dest['vid']}"))
        pools.extend(t["tapepool"] for t in tape_info)
    return pools


def test_repack_pool_routing_no_repack_route_uses_default(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """When no REPACK archive route exists, MoveOnly repack must fall back to the DEFAULT route.

    Regression guard: verifies that the routing fix does not break the common case where only
    a DEFAULT archive route is configured.  The destination tape must belong to the DEFAULT
    tape pool and must not be any other pool.
    """
    source_vid = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        _submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
            move_only=True,
            max_files_to_select=5,
        )

        dest_pools = _get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (no-REPACK-route case): {dest_pools}")
        assert len(dest_pools) > 0, "Repack produced no destination tapes"
        assert cta_default_tape_pool in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must be used when no REPACK route is configured; "
            f"got {dest_pools!r}."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")


def test_repack_pool_routing_single_copy_repack_route_overrides_default(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """A REPACK archive route must override the DEFAULT route for the primary copy (MoveOnly).

    When a storage class has both a DEFAULT and a REPACK archive route for the same copy
    number, a repack must use the REPACK route and must not archive to the DEFAULT pool.

    Regression test for the pgsched bug where moveJobsToDbActiveQueue() overwrote the
    archive-destination pool stored in TAPE_POOL with the retrieve mount's source pool,
    causing transformJobBatchToArchive() to route files to the DEFAULT pool instead of the
    REPACK pool.
    """
    tp_repack = "tp_repack_routing_1copy"

    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_repack} --vo vo_repack --partialtapesnumber 1 "
        f"--comment 'Temp pool: single-copy REPACK override test'"
    )

    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    source_vid = cta_cli.get_first_vid_containing_files()
    dest_tape = next(t for t in all_tapes if t["vid"] != source_vid and not t.get("full", False))
    dest_vid, original_dest_pool = dest_tape["vid"], dest_tape["tapepool"]

    print(f"Moving {dest_vid} -> {tp_repack}; source: {source_vid}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {tp_repack}")
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 1 "
        f"--tapepool {tp_repack} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 1: single-copy override test'"
    )

    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        _submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
            move_only=True,
            max_files_to_select=5,
        )

        dest_pools = _get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (single-copy REPACK override): {dest_pools}")
        assert len(dest_pools) > 0, "Repack produced no destination tapes"
        assert tp_repack in dest_pools, (
            f"Expected REPACK pool {tp_repack!r} in {dest_pools!r}. "
            "The REPACK archive route must be used for copy 1, not the DEFAULT route."
        )
        assert cta_default_tape_pool not in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must not appear in {dest_pools!r}: "
            "the REPACK route is defined and must take priority over DEFAULT."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 1 --archiveroutetype REPACK"
        )
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {original_dest_pool}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack}")


def test_repack_pool_routing_mixed_repack_and_default_routes(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """When copy 1 has both a DEFAULT and a REPACK archive route, the REPACK route must win.

    This is a move-only variant of the single-copy override test, distinguished by running
    later in the test sequence (after other tapes may have been repacked). It verifies that
    route selection is correct regardless of the tape state accumulated by earlier tests.

    A full MoveAndAddCopies repack is intentionally avoided here: adding copy 2 to all files
    during this test would leave the catalogue with 2-copy files, causing the subsequent
    multi-copy test to find numberOfAdditionalCopies=0 and skip the ALTERNATE_INSERT path
    entirely. Using move_only keeps files at 1 copy so that the next test can exercise copy 2.
    """
    tp_repack_copy1 = "tp_repack_routing_mixed_c1"

    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_repack_copy1} --vo vo_repack --partialtapesnumber 1 "
        f"--comment 'Temp pool: mixed REPACK/DEFAULT routing test'"
    )

    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    source_vid = cta_cli.get_first_vid_containing_files()
    dest_tape = next(t for t in all_tapes if t["vid"] != source_vid and not t.get("full", False))
    dest_vid_c1, orig_pool_c1 = dest_tape["vid"], dest_tape["tapepool"]

    print(f"Moving {dest_vid_c1} -> {tp_repack_copy1}; source: {source_vid}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {tp_repack_copy1}")
    # copy 1: both DEFAULT (existing) and REPACK routes — REPACK must win
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 1 "
        f"--tapepool {tp_repack_copy1} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 1: mixed routing test'"
    )

    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        _submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
            move_only=True,
            max_files_to_select=5,
        )

        dest_pools = _get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (mixed REPACK/DEFAULT, move_only): {dest_pools}")

        assert len(dest_pools) > 0, "Repack produced no destination tapes"
        assert tp_repack_copy1 in dest_pools, (
            f"Expected REPACK pool {tp_repack_copy1!r} for copy 1 in {dest_pools!r}. "
            "The REPACK archive route must take priority over DEFAULT for copy 1."
        )
        assert cta_default_tape_pool not in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must not appear in {dest_pools!r}: "
            "copy 1 has a REPACK route that must override DEFAULT."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 1 --archiveroutetype REPACK"
        )
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {orig_pool_c1}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack_copy1}")


def test_repack_pool_routing_multi_copy_all_repack_routes(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """All copies must go to their respective REPACK pools when every copy has a REPACK route.

    Copy 1 uses the BASE_INSERT path (TAPE_POOL column in REPACK_RETRIEVE_ACTIVE_QUEUE).
    Copy 2 uses the ALTERNATE_INSERT path (REPACK_REARCHIVE_TAPE_POOLS column).
    Both paths must independently resolve to the correct REPACK pool and must not fall
    back to either DEFAULT pool.
    """
    tp_repack_copy1 = "tp_repack_routing_allrepack_c1"
    tp_default_copy2 = "tp_default_routing_allrepack_c2"
    tp_repack_copy2 = "tp_repack_routing_allrepack_c2"

    for tp, vo in [
        (tp_repack_copy1, "vo_repack"),
        (tp_default_copy2, "vo"),
        (tp_repack_copy2, "vo_repack"),
    ]:
        cta_cli.exec(
            f"cta-admin tapepool add --name {tp} --vo {vo} --partialtapesnumber 1 "
            f"--comment 'Temp pool: all-REPACK routing test'"
        )

    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    source_vid = cta_cli.get_first_vid_containing_files()
    other_vids = [t for t in all_tapes if t["vid"] != source_vid and not t.get("full", False)]
    assert len(other_vids) >= 2, "Need at least 2 non-source, non-full tapes for the 2 destination pools"
    dest_vid_c1, orig_pool_c1 = other_vids[0]["vid"], other_vids[0]["tapepool"]
    dest_vid_c2, orig_pool_c2 = other_vids[1]["vid"], other_vids[1]["tapepool"]

    print(f"Moving {dest_vid_c1} -> {tp_repack_copy1}, {dest_vid_c2} -> {tp_repack_copy2}; source: {source_vid}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {tp_repack_copy1}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c2} --tapepool {tp_repack_copy2}")
    cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 2")

    # copy 1: REPACK overrides existing DEFAULT
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 1 "
        f"--tapepool {tp_repack_copy1} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 1: all-REPACK test'"
    )
    # copy 2: both DEFAULT and REPACK — REPACK must win
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 "
        f"--tapepool {tp_default_copy2} --archiveroutetype DEFAULT "
        f"--comment 'DEFAULT route copy 2: all-REPACK test'"
    )
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 "
        f"--tapepool {tp_repack_copy2} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 2: all-REPACK test'"
    )

    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        _submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            mount_policy_name=repack_mp_name,
            max_files_to_select=5,
        )

        repack_ls = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {source_vid}"))
        repack_req = repack_ls[0]
        assert int(repack_req["archivedFiles"]) == int(repack_req["totalFilesToArchive"]), "Not all files were archived"

        dest_pools = _get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (all-REPACK routes): {dest_pools}")

        assert tp_repack_copy1 in dest_pools, (
            f"Expected REPACK pool {tp_repack_copy1!r} for copy 1 in {dest_pools!r}. "
            "BASE_INSERT path: TAPE_POOL must carry the REPACK pool to the archive queue."
        )
        assert cta_default_tape_pool not in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must not appear in {dest_pools!r}: "
            "copy 1 has a REPACK route that must override DEFAULT."
        )
        assert tp_repack_copy2 in dest_pools, (
            f"Expected REPACK pool {tp_repack_copy2!r} for copy 2 in {dest_pools!r}. "
            "ALTERNATE_INSERT path: REPACK_REARCHIVE_TAPE_POOLS must carry the REPACK pool."
        )
        assert tp_default_copy2 not in dest_pools, (
            f"DEFAULT pool {tp_default_copy2!r} must not appear for copy 2 in {dest_pools!r}: "
            "a REPACK route is defined for copy 2 and must take priority."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 1 --archiveroutetype REPACK"
        )
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 2 --archiveroutetype DEFAULT"
        )
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 2 --archiveroutetype REPACK"
        )
        cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 1")
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {orig_pool_c1}")
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c2} --tapepool {orig_pool_c2}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack_copy1}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_default_copy2}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack_copy2}")


# Keep this test for last - it adds new tapepools and archive routes
def test_repack_move_and_add_copies(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    postgres_scheduler_enabled: bool,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    if not postgres_scheduler_enabled:
        # - The `repackMoveAndAddCopies` test has been problematic (frequent CI failures) due to a difficult-to-debug
        # bug in the object store scheduler:
        # - Despite the repack completing successfully (original tape is empty and all files have been moved to the new
        # tapes),
        #       CTA fails to update the `repack` object, which causes the test to fail.
        #     - This should be fixed once we deprecate the object store backend and move to the new scheduler.
        #   - For more info check:
        #     - https://gitlab.cern.ch/cta/CTA/-/issues/990
        #     - https://gitlab.cern.ch/cta/CTA/-/issues/1114#note_9462287

        pytest.skip("Test test_repack_move_and_add_copies does not work reliably with the objectstore")

    tp_dest1_default = "systest2_default"
    tp_dest2_default = "systest3_default"
    tp_dest2_repack = "systest3_repack"

    print(f"Creating 2 destination tapepools: {tp_dest1_default} and {tp_dest2_default}")
    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_dest1_default} --vo vo --partialtapesnumber 2 "
        f"--comment 'Temp {tp_dest1_default} tapepool'"
    )
    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_dest2_default} --vo vo --partialtapesnumber 2 "
        f"--comment 'Temp {tp_dest2_default} tapepool'"
    )
    print(f"Creating 1 destination tapepool for repack: {tp_dest2_repack} (will override {tp_dest2_default})")
    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_dest2_repack} --vo vo_repack --partialtapesnumber 2 "
        f"--comment 'Temp {tp_dest2_repack} repack tapepool'"
    )

    print("Creating archive routes for adding additional file copies")
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 --tapepool "
        f"{tp_dest1_default} --comment 'ArchiveRoute2_default'"
    )
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 3 --tapepool "
        f"{tp_dest2_default} --archiveroutetype DEFAULT --comment 'ArchiveRoute3_default'"
    )
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 3 --tapepool "
        f"{tp_dest2_repack} --archiveroutetype REPACK --comment 'ArchiveRoute3_repack'"
    )

    print("Changing the tapepool of tapes")
    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    all_vids = [tape["vid"] for tape in all_tapes]
    assert len(all_vids) > 0

    all_tape_pools = json.loads(cta_cli.exec_with_output("cta-admin --json tapepool ls"))
    assert len(all_tape_pools) > 0

    nb_tapes_per_tape_pool = int(len(all_vids) / len(all_tape_pools))

    print("Redistributing tapes across remaining tape pools, keeping the first tape pool unchanged.")
    tape_pool_index = 1
    start = nb_tapes_per_tape_pool + (len(all_vids) % len(all_tape_pools))
    for count_changing, vid in enumerate(all_vids[start:], start=1):
        tape_pool = all_tape_pools[tape_pool_index]["name"]
        cta_cli.exec(f"cta-admin tape ch --vid {vid} --tapepool {tape_pool}")

        if count_changing % nb_tapes_per_tape_pool == 0:
            tape_pool_index += 1

    print(f"Changing the storage class {cta_storage_class} nb copies")
    cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 3")

    cta_cli.set_all_drives_up(wait=False)
    vid_to_repack = cta_cli.get_first_vid_with_single_copy_files()

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f'Launching the repack "Move and add copies" test on VID {vid_to_repack}')
    _submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        mount_policy_name=repack_mp_name,
    )
    repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
    repack_request = repack_ls_json[0]
    archived_files = int(repack_request["archivedFiles"])
    retrieved_files = int(repack_request["retrievedFiles"])
    total_files_to_retrieve = int(repack_request["totalFilesToRetrieve"])
    total_files_to_archive = int(repack_request["totalFilesToArchive"])

    assert retrieved_files == total_files_to_retrieve
    assert archived_files == total_files_to_archive

    print(
        "Checking that 2 copies were to the default tape pool (archive route 1 and 2) and 1 copy "
        "to repack tape pool (archive route 3)"
    )

    repack_destinations = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid_to_repack}"))
    tape_pool_list = []

    for destination in repack_destinations:
        for dest_info in destination["destinationInfos"]:
            tape = json.loads(cta_cli.exec_with_output(f"cta-admin --json tape ls --vid {dest_info['vid']}"))
            tape_pool_list.extend(t["tapepool"] for t in tape)

    assert cta_default_tape_pool in tape_pool_list
    assert tp_dest1_default in tape_pool_list
    assert tp_dest2_repack in tape_pool_list

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    cta_cli.reclaim_tape(vid_to_repack)


def test_archive_for_retrieve_failure_repack(
    eos_client: EosClientHost,
    disk_instance_name: str,
    repack_params: RepackParams,
    test_dir: Path,
) -> None:
    """Archive a small set of files so the retrieve-failure repack regression test has a fresh tape."""
    eos_client.generate_and_archive_files(
        disk_instance_name,
        test_dir / "archive_retrieve_failure_repack",
        file_count=3,
        file_size_kb=repack_params.file_size_kb,
        parallelism=repack_params.process_count,
    )


def test_repack_job_stuck_running_when_all_retrieves_fail(
    cta_cli: CtaCliHost,
    eos_mgm: EosMgmHost,
    repack_buffer_dir: Path,
    repack_mp_name: str,
    disk_instance_name: str,
    error_expectations: ErrorExpectations,
) -> None:
    """Regression: repack must transition to 'Failed' when all retrieve transfers fail.

    Root cause (fixed): updateRepackRequestFailuresBatch(isRetrieve=True) was not
    incrementing FAILED_TO_CREATE_ARCHIVE_REQ, so the archive-side completeness check
        archivedFiles + failedArchiveFiles + failedCreateArchiveReq >= totalArchiveFiles
    could never be satisfied, leaving the repack stuck in 'Running' forever.

    Fix: scheduler/rdbms/postgres/RepackRequestTracker.cpp —
    when isRetrieve=True the function now also increments FAILED_TO_CREATE_ARCHIVE_REQ
    by the same count so the archive-side completeness term closes.
    """
    vid = cta_cli.get_first_vid_containing_files()

    cta_cli.modify_tape_state(vid, "REPACKING")
    cta_cli.remove_repack_request(vid)
    cta_cli.exec(f"cta-admin tape ch --vid {vid} --full true")

    try:
        # Pre-create the VID subdirectory as read-only (mode 555) before submitting the repack.
        # Expansion calls dir->exist(); since it returns True for a pre-existing directory it just
        # lists the files there (empty) rather than trying to create it.  Every subsequent write
        # attempt during the retrieve mount then fails with a permission error, regardless of how
        # quickly taped starts — eliminating the race condition that exists when deleting the
        # directory after expansion.
        print(f"Pre-creating read-only VID subdir {repack_buffer_dir}/{vid} to block retrieve writes")
        eos_mgm.exec(f"eos mkdir {repack_buffer_dir}/{vid}")
        eos_mgm.exec(f"eos chmod 555 {repack_buffer_dir}/{vid}")

        print(f"Submitting move-only repack for VID {vid}")
        cta_cli.exec(
            f"cta-admin repack add --mountpolicy {repack_mp_name} --vid {vid} "
            f"--bufferurl root://{disk_instance_name}/{repack_buffer_dir} -m"
        )

        # Wait for full expansion so all retrieve subrequests are created in the DB.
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

        # Wait for transfers and failure reporting to finish, including mount startup.
        # Idle drives and an empty queue do not imply completion: jobs may already be assigned to a mount.
        # Starting is not terminal; with the regression the request never leaves Running.
        repack_json: list[dict[str, Any]] = []
        with Timeout(240) as t:
            while not t.expired:
                with contextlib.suppress(json.JSONDecodeError, IndexError):
                    repack_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {vid}"))
                    if repack_json and repack_json[0].get("status") in ("Complete", "Failed"):
                        break
                time.sleep(2)

        assert repack_json, f"No repack request found for VID {vid}"
        repack = repack_json[0]
        status = repack.get("status")
        failed_to_retrieve = int(repack["failedToRetrieveFiles"])
        # totalFilesToRetrieve is set by the expansion routine and is authoritative;
        # avoid nbMasterFiles which is a cumulative counter never decremented by repack.
        total_to_retrieve = int(repack["totalFilesToRetrieve"])

        print(f"Repack final state for VID {vid}:")
        print(f"  status:               {status}")
        print(f"  totalFilesToRetrieve: {total_to_retrieve}")
        print(f"  failedToRetrieveFiles:{failed_to_retrieve}")
        print(f"  filesLeftToArchive:   {repack.get('filesLeftToArchive', 0)}")
        print(f"  totalFailedFiles:     {repack.get('totalFailedFiles', 0)}")

        assert total_to_retrieve > 0, f"No retrieve jobs were created for VID {vid}"
        assert failed_to_retrieve == total_to_retrieve, (
            f"Expected all {total_to_retrieve} retrieve jobs to fail with a read-only buffer, "
            f"but only {failed_to_retrieve} were counted as failed (status: {status})."
        )

        assert status == "Failed", (
            f"Repack for VID {vid} must transition to 'Failed' once all {total_to_retrieve} "
            f"retrieve transfers fail, but status is '{status}'.  "
            f"Regression: updateRepackRequestFailuresBatch(isRetrieve=True) must increment "
            f"FAILED_TO_CREATE_ARCHIVE_REQ so the archive-side completeness check "
            f"(archivedFiles + failedArchiveFiles + failedCreateArchiveReq >= totalArchiveFiles) "
            f"can be satisfied."
        )
    finally:
        cta_cli.remove_repack_request(vid)
        cta_cli.modify_tape_state(vid, "ACTIVE")
        # Restore write permission so the fixture teardown can remove the VID subdir.
        with contextlib.suppress(Exception):
            eos_mgm.exec(f"eos chmod 777 {repack_buffer_dir}/{vid}")


def test_allow_expected_errors(error_expectations: ErrorExpectations) -> None:
    error_expectations.allow_message("Aborting recall mount startup: empty mount")
    error_expectations.allow_message("Notified client of end session with error")
    error_expectations.allow_message("In OStoreDB::RepackArchiveReportBatch::report(): async job update failed.")
    # Rest of the error is "root://ctaeos//eos/ctaeos/repack/ULT101/ directory" However, we just do a partial match to
    # prevent having to specify the exact dir
    error_expectations.allow_message("In OStoreDB::RepackArchiveReportBatch::report(): failed to remove the root://")
