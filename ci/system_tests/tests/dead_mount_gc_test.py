# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Dead-mount garbage collection.

A crashed tape session leaves its jobs owned by a mount that no longer exists. The maintd
cleanup routines release them. For archive jobs they first reconcile against the catalogue,
because the tape write can have succeeded with only the scheduler bookkeeping lost (see
docs/content/dev/internals/shared-state/scheduler-db/postgresql/garbage-collection.md).

A real crash cannot stop a session at the exact point these paths recover from, so the orphaned
rows are seeded straight into the scheduler DB (the same approach the failed-queue cta-admin tests
use), with a stale MOUNT_QUEUE_LAST_FETCH heartbeat making the fake mount a dead-mount candidate.
The catalogued copy used by the reconciliation tests is a REAL file archived through EOS first.

These tests need the cleanup routines to run on a fast cadence - see the test-dead-mount-gc CI
job, which deploys them with second-scale sleepIntervalSecs/ageForCollectionSecs.
"""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from system_tests.helpers.hosts import (
    CtaToolsCliHost,
    EosClientHost,
    SchedulerPostgresHost,
)
from system_tests.helpers.scheduler_rows import (
    seed_archive_active_job,
    seed_archive_failed_job,
    seed_archive_pending_job,
    seed_repack_tracking,
    seed_retrieve_job,
    seed_stale_heartbeat,
)
from system_tests.helpers.utils import (
    TempTapePool,
    TempVirtualOrganization,
    lookup_tape_files,
    wait_for_condition,
)

GC_WAIT_SECS = 180
GC_POLL_SECS = 2


@pytest.fixture(scope="module")
def empty_tape_pool(
    cta_tools_cli: CtaToolsCliHost,
    disk_instance_name: str,
    postgres_scheduler_enabled: bool,
) -> Iterator[str]:
    """Create a REAL tape pool, with a VO, that holds no tapes, for the seeded archive rows to use.

    The pool must exist in the catalogue, because cta-taped looks up the VO of every tape pool
    with queued jobs. It holds no tape, so no archive mount is ever created for it, and a seeded
    row stays where the test put it instead of being picked up by a drive.

    A default repack VO (isrepackvo) is also created: without it the scheduler raises an ERROR
    the moment a requeued repack archive job becomes a potential ArchiveForRepack mount. It owns
    no tape pool, the same way the repack system test sets one up.
    """
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    vo_name = "deadmountgc_vo"
    repack_vo_name = "deadmountgc_repack_vo"
    pool_name = "deadmountgc_empty_pool"
    with (
        TempVirtualOrganization(cta_tools_cli, repack_vo_name, disk_instance_name, extra_flags="--isrepackvo true"),
        TempVirtualOrganization(cta_tools_cli, vo_name, disk_instance_name),
        TempTapePool(cta_tools_cli, pool_name, vo_name),
    ):
        yield pool_name


@dataclass(frozen=True)
class ArchivedFile:
    archive_file_id: int
    disk_file_id: str  # decimal EOS file id, as the scheduler rows store it
    disk_instance: str
    vid: str
    copy_nb: int
    size_in_bytes: int


@pytest.fixture(scope="module")
def archived_file(
    eos_client: EosClientHost,
    cta_tools_cli: CtaToolsCliHost,
    disk_instance_name: str,
    test_dir: Path,
    postgres_scheduler_enabled: bool,
) -> ArchivedFile:
    """Archive one real file and record the identity the reconciliation checks against."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    cta_tools_cli.set_all_drives_up()
    file_path = eos_client.generate_and_archive_file(
        disk_instance_name, test_dir / "dead_mount_gc", append_uid=True, wait_timeout_secs=120
    )
    lookup = lookup_tape_files(eos_client, cta_tools_cli, disk_instance_name, file_path, expected_copies=1)
    tape_file = lookup.tape_files[0]
    return ArchivedFile(
        archive_file_id=int(tape_file["af"]["archiveId"]),
        disk_file_id=lookup.disk_file_id,
        disk_instance=disk_instance_name,
        vid=tape_file["tf"]["vid"],
        copy_nb=int(tape_file["tf"]["copyNb"]),
        size_in_bytes=int(tape_file["af"]["size"]),
    )


def _count(scheduler_postgres: SchedulerPostgresHost, table: str, where: str) -> int:
    return int(scheduler_postgres.run_sql(f"SELECT COUNT(*) FROM {table} WHERE {where}"))  # noqa: S608


def test_dead_mount_archive_job_with_catalogued_copy_is_completed_not_rewritten(
    scheduler_postgres: SchedulerPostgresHost,
    cta_tools_cli: CtaToolsCliHost,
    archived_file: ArchivedFile,
    empty_tape_pool: str,
) -> None:
    """A catalogued copy must have its completion replayed, never be requeued for a second write."""
    # Mount ids 9876500NN and seeded archive file ids 42000990NN: arbitrary, far above what a CI
    # instance reaches, and one per test, so two tests never share a heartbeat row or a file id.
    mount_id = 987650001
    job_id = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        tape_pool=empty_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid=archived_file.vid,
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    try:
        # The replayed completion flows through the whole chain: AJS_ToReportToUserForSuccess, a
        # NullReporter report, and deletion from the active queue by setArchiveJobBatchReported().
        wait_for_condition(
            lambda: _count(scheduler_postgres, "ARCHIVE_ACTIVE_QUEUE", f"JOB_ID = {job_id}") == 0,
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        # Never requeued for a new transfer, and never filed as a failure.
        assert _count(scheduler_postgres, "ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_id}") == 0
        assert _count(scheduler_postgres, "ARCHIVE_FAILED_QUEUE", f"JOB_ID = {job_id}") == 0
        # And, the point of it all: still exactly one tape copy in the catalogue.
        tape_files = json.loads(
            cta_tools_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
        )
        assert len(tape_files) == 1
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_FAILED_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_archive_job_with_changed_disk_file_id_is_completed_not_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    cta_tools_cli: CtaToolsCliHost,
    archived_file: ArchivedFile,
    empty_tape_pool: str,
) -> None:
    """A copy whose catalogue DISK_FILE_ID no longer matches the scheduler row must still complete.

    CTA can change a file's disk file id independently of its tape copies, so the id saved on an
    orphaned scheduler row can disagree with the catalogue even though the copy is safely archived
    (ARCHIVE_FILE_ID and COPY_NB unchanged). Reconciliation keys the catalogue lookup on the
    IMMUTABLE ARCHIVE_FILE_ID, not the disk file id, so the copy is found and its completion replayed,
    never requeued for a duplicate tape write the catalogue would reject. Seeding a stale disk file id
    on the orphan proves the disk file id is irrelevant to the lookup.
    """
    mount_id = 987650013
    job_id = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        tape_pool=empty_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id="999999999999",  # stale: differs from the catalogue's current disk file id
        vid=archived_file.vid,
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    try:
        # Completes (reported via NullReporter, then removed from the active queue), despite the
        # disk-file-id miss: the ARCHIVE_FILE_ID verification found the catalogued copy.
        wait_for_condition(
            lambda: _count(scheduler_postgres, "ARCHIVE_ACTIVE_QUEUE", f"JOB_ID = {job_id}") == 0,
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        assert _count(scheduler_postgres, "ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_id}") == 0
        assert _count(scheduler_postgres, "ARCHIVE_FAILED_QUEUE", f"JOB_ID = {job_id}") == 0
        tape_files = json.loads(
            cta_tools_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
        )
        assert len(tape_files) == 1
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_FAILED_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_archive_job_without_catalogued_copy_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    archived_file: ArchivedFile,
    empty_tape_pool: str,
) -> None:
    """A copy whose write never happened goes back to the pending queue for a fresh transfer."""
    mount_id = 987650002
    job_id = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        tape_pool=empty_tape_pool,
        archive_file_id=4200099001,
        disk_instance=archived_file.disk_instance,  # real instance, nonexistent file: no catalogue match
        disk_file_id="999999999901",
        vid="VDEADGC01",
        copy_nb=1,
        size_in_bytes=1000,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM ARCHIVE_PENDING_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND MOUNT_ID IS NULL"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_multi_copy_group_splits_across_requeue_and_replay_buckets(
    scheduler_postgres: SchedulerPostgresHost,
    archived_file: ArchivedFile,
    empty_tape_pool: str,
) -> None:
    """A multi-copy request with one catalogued and one uncatalogued copy recovers cleanly.

    Both copies of one ARCHIVE_REQUEST_ID lost the same mount. The write of copy A reached the
    catalogue, so the recovery replays its completion. The write of copy B did not, so the
    recovery requeues it. One transaction therefore touches two siblings of one group, one in
    each bucket. Without the group lock in the canonical order, that transaction can deadlock a
    live settlement. Each copy must reach the correct bucket: B returns to PENDING, and A waits
    at AJS_WaitReplicasBeforeReportingSuccessToDisk for its sibling. No error, and no row left
    behind.
    """
    mount_id = 987650012
    archive_request_id = 4200099012
    copy_b_nb = archived_file.copy_nb + 1  # a copy number the catalogue does NOT hold -> requeue
    # Copy A: catalogued on its destination tape -> completion replay.
    job_a = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        tape_pool=empty_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid=archived_file.vid,
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
        archive_request_id=archive_request_id,
        request_job_count=2,
    )
    # Copy B: same request, a copy number never written -> requeue.
    job_b = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        tape_pool=empty_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid="VDEADGCDST3",
        copy_nb=copy_b_nb,
        size_in_bytes=archived_file.size_in_bytes,
        archive_request_id=archive_request_id,
        request_job_count=2,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    try:
        # B requeued to pending, A waiting for its sibling: both outcomes in one recovery transaction.
        wait_for_condition(
            lambda: (
                _count(scheduler_postgres, "ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_b} AND MOUNT_ID IS NULL") == 1
                and _count(
                    scheduler_postgres,
                    "ARCHIVE_ACTIVE_QUEUE",
                    f"JOB_ID = {job_a} AND STATUS = 'AJS_WaitReplicasBeforeReportingSuccessToDisk'",
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        # A was never requeued for a second write, and B never completed.
        assert _count(scheduler_postgres, "ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_a}") == 0
        assert _count(scheduler_postgres, "ARCHIVE_ACTIVE_QUEUE", f"JOB_ID = {job_b}") == 0
    finally:
        scheduler_postgres.run_sql(
            f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE ARCHIVE_REQUEST_ID = {archive_request_id}"  # noqa: S608
        )
        scheduler_postgres.run_sql(
            f"DELETE FROM ARCHIVE_PENDING_QUEUE WHERE ARCHIVE_REQUEST_ID = {archive_request_id}"  # noqa: S608
        )
        scheduler_postgres.run_sql(
            f"DELETE FROM MOUNT_QUEUE_LAST_FETCH WHERE MOUNT_ID = {mount_id}"  # noqa: S608
        )


def test_dead_mount_retrieve_job_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    postgres_scheduler_enabled: bool,
) -> None:
    """Retrieve has no catalogue write, so a re-read is safe and an orphan goes back to pending."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    mount_id = 987650004
    job_id = seed_retrieve_job(
        scheduler_postgres,
        stage="ACTIVE",
        mount_id=mount_id,
        archive_file_id=4200099002,
        vid="VDEADGC03",
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "RETRIEVE_ACTIVE")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM RETRIEVE_PENDING_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND MOUNT_ID IS NULL"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM RETRIEVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM RETRIEVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_pending_job_is_released(
    scheduler_postgres: SchedulerPostgresHost,
    empty_tape_pool: str,
) -> None:
    """A job pinned to its own dead mount is freed by the pending-queue cleanup nulling MOUNT_ID."""
    mount_id = 987650005
    job_id = seed_archive_pending_job(
        scheduler_postgres,
        mount_id=mount_id,
        tape_pool=empty_tape_pool,
        archive_file_id=4200099003,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_PENDING")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM ARCHIVE_PENDING_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND MOUNT_ID IS NULL"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_retrieve_pending_job_is_released(
    scheduler_postgres: SchedulerPostgresHost,
    postgres_scheduler_enabled: bool,
) -> None:
    """A retrieve job pinned to its own dead mount is freed by RetrieveInactiveMountPendingQueueRoutine."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    mount_id = 987650006
    job_id = seed_retrieve_job(
        scheduler_postgres,
        stage="PENDING",
        mount_id=mount_id,
        archive_file_id=4200099004,
        vid="VDEADGC04",
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "RETRIEVE_PENDING")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM RETRIEVE_PENDING_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND MOUNT_ID IS NULL"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM RETRIEVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_stuck_reporting_job_is_resubmitted(
    scheduler_postgres: SchedulerPostgresHost,
    empty_tape_pool: str,
) -> None:
    """Verify that maintd resets IS_REPORTING for a stalled report.

    The cleanup uses LAST_UPDATE_TIME and needs no mount heartbeat, so the test seeds none. The
    row is at a report status, which keeps the dead-mount reconciliation away from it. The ERROR
    report URL must be 'null:' and not '': a FAILURE report appends the base64 failure reason to
    it, and no reporter scheme matches the bare blob an empty prefix leaves.
    """
    job_id = seed_archive_active_job(
        scheduler_postgres,
        mount_id=987650099,
        tape_pool=empty_tape_pool,
        archive_file_id=4200099005,
        disk_instance="deadmountgc_di",
        disk_file_id="999999999005",
        vid="V99005",
        copy_nb=1,
        size_in_bytes=1000,
        status="AJS_ToReportToUserForFailure",
        is_reporting=True,
        error_report_url="null:",
        last_update_time=1,
    )
    try:
        # The row is no longer stuck at IS_REPORTING = TRUE. The report routine can then report it,
        # and either way it left that state.
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM ARCHIVE_ACTIVE_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND IS_REPORTING = TRUE"
                    )
                )
                == 0
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_FAILED_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_repack_retrieve_job_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    postgres_scheduler_enabled: bool,
) -> None:
    """Repack retrieve orphan is requeued to pending, keeping its REPACK_REARCHIVE_* columns."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    mount_id = 987650007
    repack_request_id = seed_repack_tracking(scheduler_postgres, "VDEADGC05")
    job_id = seed_retrieve_job(
        scheduler_postgres,
        stage="ACTIVE",
        mount_id=mount_id,
        archive_file_id=4200099006,
        vid="VDEADGC05",
        repack_request_id=repack_request_id,
        rearchive_copy_nbs="1,2",
        rearchive_tape_pools="deadmountgc_tp1,deadmountgc_tp2",
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_RETRIEVE_ACTIVE")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM REPACK_RETRIEVE_PENDING_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND MOUNT_ID IS NULL "
                        "AND REPACK_REARCHIVE_COPY_NBS = '1,2'"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        # ON DELETE CASCADE from the tracking row removes any queue row that still references it.
        scheduler_postgres.run_sql(
            f"DELETE FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = {repack_request_id}"  # noqa: S608
        )


def test_dead_mount_repack_archive_catalogued_copy_is_replayed(
    scheduler_postgres: SchedulerPostgresHost,
    cta_tools_cli: CtaToolsCliHost,
    archived_file: ArchivedFile,
    empty_tape_pool: str,
) -> None:
    """Replay a catalogued repack archive copy to ReadyForDeletion, never requeue it.

    The repack branch of the catalogue reconciliation: a repack archive copy whose tape write
    already reached the catalogue (on the DESTINATION tape, distinct from the repack source tape)
    has its completion replayed through updateRepackJobSuccess(), reaching ReadyForDeletion, never
    requeued for a second write. The source VID is seeded distinct from the destination VID so this
    exercises the destination-match branch specifically, not a source==destination coincidence.
    repackReport is disabled in this CI job, so the replayed row stays at ReadyForDeletion for the
    assertion instead of being swept and deleted by getNextSuccessfulArchiveRepackReportBatch().
    """
    mount_id = 987650009
    # Source tape distinct from the catalogued destination copy (archived_file.vid).
    repack_request_id = seed_repack_tracking(scheduler_postgres, "VDEADGCSRC1")
    job_id = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        repack_request_id=repack_request_id,
        tape_pool=empty_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid=archived_file.vid,  # destination == the catalogued copy's tape -> completion replay
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_ACTIVE")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM REPACK_ARCHIVE_ACTIVE_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND STATUS = 'ReadyForDeletion'"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        # Never requeued for a second tape write, and the catalogue copy count is unchanged.
        assert _count(scheduler_postgres, "REPACK_ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_id}") == 0
        tape_files = json.loads(
            cta_tools_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
        )
        assert len(tape_files) == 1
    finally:
        scheduler_postgres.run_sql(
            f"DELETE FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = {repack_request_id}"  # noqa: S608
        )


def test_dead_mount_repack_archive_copy_still_on_source_tape_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    cta_tools_cli: CtaToolsCliHost,
    archived_file: ArchivedFile,
    empty_tape_pool: str,
) -> None:
    """A repack whose replacement write never committed is requeued, not deferred.

    For MoveOnly/MoveAndAddCopies the catalogue still holds the original copy on the repack SOURCE
    tape until the replacement write commits. When the drive dies before that commit, the copy the
    catalogue reports sits on the source VID, not on this mount's destination VID. Reconciliation
    must recognise that as "replacement not yet written" and requeue the job to re-drive it - NOT
    leave it deferred for an operator (the pre-fix behaviour, which stalled the repack forever).
    """
    mount_id = 987650010
    # Repack source tape == the tape the catalogue still holds the copy on.
    repack_request_id = seed_repack_tracking(scheduler_postgres, archived_file.vid)
    job_id = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        repack_request_id=repack_request_id,
        tape_pool=empty_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid="VDEADGCDST1",  # attempted destination, distinct from the catalogued source copy
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_ACTIVE")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM REPACK_ARCHIVE_PENDING_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND MOUNT_ID IS NULL"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        # Requeued, not replayed to completion: the row left the active queue and the catalogue copy
        # count is unchanged (no second write was filed).
        assert _count(scheduler_postgres, "REPACK_ARCHIVE_ACTIVE_QUEUE", f"JOB_ID = {job_id}") == 0
        tape_files = json.loads(
            cta_tools_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
        )
        assert len(tape_files) == 1
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM REPACK_ARCHIVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(
            f"DELETE FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = {repack_request_id}"  # noqa: S608
        )


def test_dead_mount_repack_archive_copy_on_a_non_source_tape_is_completed(
    scheduler_postgres: SchedulerPostgresHost,
    cta_tools_cli: CtaToolsCliHost,
    archived_file: ArchivedFile,
    empty_tape_pool: str,
) -> None:
    """A repack copy catalogued on any non-source tape is completed, not deferred.

    Even if it is not this mount's exact destination tape: only a copy still on the repack SOURCE
    tape means "replacement not written yet" (requeue). A copy catalogued anywhere else means copy N
    is durably on tape and its copy number fixes its pool, so the repack's objective (vacate the
    source) is met - the completion is replayed. This guards that completion does not require an
    exact destination-VID match, and that nothing is left deferred.
    """
    mount_id = 987650011
    # Source, destination and catalogued-copy tape all distinct: catalogued on neither source nor
    # this mount's destination, yet still completes.
    repack_request_id = seed_repack_tracking(scheduler_postgres, "VDEADGCSRC2")
    job_id = seed_archive_active_job(
        scheduler_postgres,
        mount_id=mount_id,
        repack_request_id=repack_request_id,
        tape_pool=empty_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid="VDEADGCDST2",  # attempted destination, not the catalogued copy's tape
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_ACTIVE")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM REPACK_ARCHIVE_ACTIVE_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND STATUS = 'ReadyForDeletion'"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        # Completed, never requeued for a second write; catalogue copy count unchanged.
        assert _count(scheduler_postgres, "REPACK_ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_id}") == 0
        # The row's VID was corrected to the actual catalogue tape (not the never-written target), so
        # the success sweep credits the right destination tape in the repack statistics.
        assert (
            _count(
                scheduler_postgres,
                "REPACK_ARCHIVE_ACTIVE_QUEUE",
                f"JOB_ID = {job_id} AND VID = '{archived_file.vid}'",
            )
            == 1
        )
        tape_files = json.loads(
            cta_tools_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
        )
        assert len(tape_files) == 1
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM REPACK_ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(
            f"DELETE FROM MOUNT_QUEUE_LAST_FETCH WHERE MOUNT_ID = {mount_id}"  # noqa: S608
        )
        scheduler_postgres.run_sql(
            f"DELETE FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = {repack_request_id}"  # noqa: S608
        )


def test_dead_mount_repack_pending_job_is_released(
    scheduler_postgres: SchedulerPostgresHost,
    empty_tape_pool: str,
) -> None:
    """Repack archive job pinned to its dead mount is freed by the repack pending cleanup."""
    mount_id = 987650008
    repack_request_id = seed_repack_tracking(scheduler_postgres, "VDEADGC06")
    job_id = seed_archive_pending_job(
        scheduler_postgres,
        mount_id=mount_id,
        tape_pool=empty_tape_pool,
        archive_file_id=4200099007,
        repack_request_id=repack_request_id,
    )
    seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_PENDING")
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM REPACK_ARCHIVE_PENDING_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND MOUNT_ID IS NULL"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        scheduler_postgres.run_sql(
            f"DELETE FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = {repack_request_id}"  # noqa: S608
        )


def test_old_failed_job_is_deleted_and_fresh_one_kept(
    scheduler_postgres: SchedulerPostgresHost,
    postgres_scheduler_enabled: bool,
) -> None:
    """DeleteOldFailedQueuesRoutine ages failed rows out after age_for_deletion_secs.

    End-to-end proof that the schedulerMaintenanceCleanup group is deployed and working: a failed
    row older than the retention disappears while a fresh one (timestamped in the future, so it can
    never age out during the wait) survives for the operator to inspect. Needs this job's
    schedulerMaintenanceCleanup overrides (second-scale sleepIntervalSecs/ageForDeletionSecs);
    the age-based heartbeat cleanup of the same group is covered at unit level, where it can be
    isolated from the per-mount retirement.
    """
    if not postgres_scheduler_enabled:
        pytest.skip("The scheduler maintenance cleanup routines under test are specific to the postgres scheduler")
    now = int(scheduler_postgres.run_sql("SELECT EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT"))
    old_job_id = seed_archive_failed_job(
        scheduler_postgres,
        archive_file_id=4200099006,
        tape_pool="deadmountgc_failed_pool",
        last_update_time=1,
    )
    fresh_job_id = seed_archive_failed_job(
        scheduler_postgres,
        archive_file_id=4200099007,
        tape_pool="deadmountgc_failed_pool",
        last_update_time=now + 3600,  # in the future, so it cannot age out during the wait
    )
    try:
        wait_for_condition(
            lambda: _count(scheduler_postgres, "ARCHIVE_FAILED_QUEUE", f"JOB_ID = {old_job_id}") == 0,
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        assert _count(scheduler_postgres, "ARCHIVE_FAILED_QUEUE", f"JOB_ID = {fresh_job_id}") == 1
    finally:
        scheduler_postgres.run_sql(
            f"DELETE FROM ARCHIVE_FAILED_QUEUE WHERE JOB_ID IN ({old_job_id}, {fresh_job_id})"  # noqa: S608
        )
