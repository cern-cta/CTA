# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import contextlib
import json
import shlex
import time
from collections.abc import Generator
from pathlib import Path
from typing import Any

import pytest

from system_tests.fixtures.repack import RepackParams
from system_tests.helpers.error_expectations import ErrorExpectations
from system_tests.helpers.hosts import CtaCliHost, CtaTapedHost, EosClientHost, EosMgmHost
from system_tests.helpers.repack import REPACK_VO, get_dest_tape_pools, submit_repack_request
from system_tests.helpers.utils import Timeout

pytestmark = pytest.mark.usefixtures("repack_setup")


@pytest.fixture
def staged_repack_buffer(
    repack_buffer_dir: Path, disk_instance_name: str, error_expectations: ErrorExpectations
) -> Path:
    # User-provided files can leave this specific buffer directory non-empty.
    error_expectations.allow_message(
        "In OStoreDB::RepackArchiveReportBatch::report(): failed to remove the "
        f"root://{disk_instance_name}/{repack_buffer_dir}/"
    )
    return repack_buffer_dir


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


def test_set_single_drive_up(cta_cli: CtaCliHost, cta_taped: CtaTapedHost) -> None:
    # Keep the initial archive workload on one tape until the cancellation test restores all drives.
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
    cta_cli: CtaCliHost, repack_buffer_dir: Path, disk_instance_name: str
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")

    print(f'Launching the repack "move only" test on VID {vid_to_repack} (with backpressure)')
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
        move_only=True,
        with_back_pressure=True,
    )

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    cta_cli.reclaim_tape(vid_to_repack)


def test_repack_non_repacking_tape(cta_cli: CtaCliHost, repack_buffer_dir: Path, disk_instance_name: str) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()

    # We may want to parameterize this test in the future to remove some of this duplication and improve test
    # granularity
    # However, we need to ensure that we reuse the same tape in that case
    cta_cli.modify_tape_state(vid_to_repack, "DISABLED")
    print(f"Launching the repack request test on VID {vid_to_repack} with DISABLED state")
    with pytest.raises(RuntimeError):
        submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
        )
        print("The repack command should have failed as the tape is DISABLED")

    cta_cli.modify_tape_state(vid_to_repack, "BROKEN")
    print(f"Launching the repack request test on VID {vid_to_repack} with BROKEN state")
    with pytest.raises(RuntimeError):
        submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
        )
        print("The repack command should have failed as the tape is BROKEN")

    cta_cli.modify_tape_state(vid_to_repack, "EXPORTED")
    print(f"Launching the repack request test on VID {vid_to_repack} with EXPORTED state")
    with pytest.raises(RuntimeError):
        submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
        )
        print("The repack command should have failed as the tape is EXPORTED")

    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    print(f"Launching the repack request test on VID {vid_to_repack} with ACTIVE state")
    with pytest.raises(RuntimeError):
        submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
        )
        print("The repack command should have failed as the tape is ACTIVE")

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching the repack request test on VID {vid_to_repack} with REPACKING state")
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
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
    cta_cli: CtaCliHost, repack_buffer_dir: Path, disk_instance_name: str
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
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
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
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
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
def _assert_repack_sessions_report_repack_vo(cta_taped: CtaTapedHost) -> Generator[None]:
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
    wrong_archive = [(r.get("mountId"), r.get("vo")) for r in new_archive if r.get("vo") != REPACK_VO]
    assert not wrong_archive, f"new ArchiveForRepack sessions reported a VO other than {REPACK_VO}: {wrong_archive}"
    # The retrieve half of a repack already reported the repack VO before the #1814 fix - pin it so
    # the two directions cannot drift apart again. All retrieves inside the wrapped block are
    # repack retrieves: this module runs a single drive and nothing else is queued.
    wrong_retrieve = [(r.get("mountId"), r.get("vo")) for r in new_retrieve if r.get("vo") != REPACK_VO]
    assert not wrong_retrieve, f"new repack Retrieve sessions reported a VO other than {REPACK_VO}: {wrong_retrieve}"


def test_repack_move_only(
    cta_cli: CtaCliHost,
    cta_taped: CtaTapedHost,
    disk_instance_name: str,
    repack_buffer_dir: Path,
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f'Launching the repack test "just move" on VID {vid_to_repack}')
    try:
        with _assert_repack_sessions_report_repack_vo(cta_taped):
            submit_repack_request(
                cta_cli,
                vid_to_repack=vid_to_repack,
                disk_instance_name=disk_instance_name,
                repack_buffer_dir=repack_buffer_dir,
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


def _stage_repack_files(
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    disk_instance_name: str,
    directory: Path,
    tape_files: list[dict[str, Any]],
) -> None:
    # Submit all recalls before waiting so they can share a tape mount.
    lookups = [f"eos fileinfo fid:{int(file['df']['diskId'])} --path" for file in tape_files]
    paths = [
        Path(line.removeprefix("path:").strip()) for line in eos_mgm.exec_with_output(" && ".join(lookups)).splitlines()
    ]
    assert len(paths) == len(tape_files)
    eos_client.retrieve_files(disk_instance_name, paths, parallelism=4)

    # CTA expects <VID>/<zero-padded fSeq> and must be able to delete the root-owned copies.
    target = shlex.quote(str(directory))
    eos_mgm.exec(f"eos mkdir -p {target} && eos chmod 777 {target}")
    copies = [
        f"eos cp {shlex.quote(str(path))} {target}/{int(file['tf']['fSeq']):09d}"
        for path, file in zip(paths, tape_files, strict=True)
    ]
    eos_mgm.exec(" && ".join(copies))


def test_repack_with_user_provided_files(
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    staged_repack_buffer: Path,
    disk_instance_name: str,
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    number_of_user_provided_files = 10
    tape_files = json.loads(cta_cli.exec_with_output(f"cta-admin --json tapefile ls --vid {vid_to_repack}"))
    assert len(tape_files) > number_of_user_provided_files
    _stage_repack_files(
        eos_client,
        eos_mgm,
        disk_instance_name,
        staged_repack_buffer / vid_to_repack,
        tape_files[:number_of_user_provided_files],
    )

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching a repack request on VID {vid_to_repack}")
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=staged_repack_buffer,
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
    assert user_provided_files == number_of_user_provided_files
    assert total_files_to_retrieve == total_files_to_archive - user_provided_files
    assert retrieved_files == total_files_to_retrieve
    assert archived_files == total_files_to_archive

    cta_cli.remove_repack_request(vid_to_repack)
    cta_cli.modify_tape_state(vid_to_repack, "ACTIVE")
    cta_cli.reclaim_tape(vid_to_repack)


def test_repack_just_add_copies_when_all_copies_already_present(
    cta_cli: CtaCliHost, disk_instance_name: str, repack_buffer_dir: Path
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f'Launching the repack test "just add copies" on VID {vid_to_repack} with all copies already on CTA')
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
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
    postgres_scheduler_enabled: bool,
) -> None:
    cta_cli.set_all_drives_down()

    vid_to_repack = cta_cli.get_first_vid_containing_files()
    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching the repack request test on VID {vid_to_repack}")
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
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
    tight timeout right after a light predecessor, and this one does real archive work.
    """
    second_tape_pool = "systest_addcopies2"
    # Bounded on purpose: the added copies outlive the test but their copy-2 archive route does
    # not, and a file whose copy has no route fails expansion for the WHOLE next repack of that
    # tape. Cleanup therefore removes the added copies again - practical only for a handful,
    # since each `tf rm` is a separate exec into the pod.
    files_to_select = 5

    # A tape whose files all still have ONE copy: a 2-copy file gets numberOfAdditionalCopies ==
    # 0 and AddCopiesOnly drops its subrequest, so a tape touched by an earlier add-copies test
    # would expand to nothing. The routing suite has the same single-copy requirement.
    vid_to_repack = cta_cli.get_first_vid_with_single_copy_files()

    # Destination must be ACTIVE, not merely non-full: the catalogue requires ACTIVE to mount a
    # tape for writing, and the new pool's only tape is this one.
    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    dest_tape = next(
        t for t in all_tapes if t["vid"] != vid_to_repack and not t.get("full", False) and t.get("state") == "ACTIVE"
    )
    dest_vid, original_dest_pool = dest_tape["vid"], dest_tape["tapepool"]

    # submit_repack_request() marks the source tape full; capture the original value so a
    # previously-writable tape does not stay stuck full after this test.
    source_tape = next(t for t in all_tapes if t["vid"] == vid_to_repack)
    original_source_full = "true" if source_tape.get("full", False) else "false"

    # Clamped: submit_repack_request() asserts maxfilestoselect <= the tape's file count, and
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
        submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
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

        dest_pools = get_dest_tape_pools(cta_cli, vid_to_repack)
        assert second_tape_pool in dest_pools, (
            f"Expected the new copy to land in {second_tape_pool!r}; got destination pools {dest_pools!r}."
        )


def test_repack_just_add_copies_with_missing_copy_and_user_provided_file(
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    disk_instance_name: str,
    staged_repack_buffer: Path,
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
        repack_sub_dir = f"{staged_repack_buffer}/{vid_to_repack}"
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
        submit_repack_request(
            cta_cli,
            vid_to_repack=vid_to_repack,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=staged_repack_buffer,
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

        dest_pools = get_dest_tape_pools(cta_cli, vid_to_repack)
        assert second_tape_pool in dest_pools, (
            f"Expected the new copy to land in {second_tape_pool!r}; got destination pools {dest_pools!r}."
        )


def test_repack_with_user_provided_files_no_recall(
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    staged_repack_buffer: Path,
    disk_instance_name: str,
) -> None:
    vid_to_repack = cta_cli.get_first_vid_containing_files()
    number_of_user_provided_files = 10
    tape_files = json.loads(cta_cli.exec_with_output(f"cta-admin --json tapefile ls --vid {vid_to_repack}"))
    assert len(tape_files) > number_of_user_provided_files
    _stage_repack_files(
        eos_client,
        eos_mgm,
        disk_instance_name,
        staged_repack_buffer / vid_to_repack,
        tape_files[1 : number_of_user_provided_files + 1],
    )

    cta_cli.modify_tape_state(vid_to_repack, "REPACKING")
    print(f"Launching a repack request on VID {vid_to_repack}")
    submit_repack_request(
        cta_cli,
        vid_to_repack=vid_to_repack,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=staged_repack_buffer,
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
