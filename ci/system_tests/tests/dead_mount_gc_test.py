# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Dead-mount garbage collection, end to end against a live instance.

A crashed tape session leaves its jobs owned by a mount that no longer exists. The maintd
cleanup routines release them - and for archive jobs they first reconcile against the catalogue,
because the tape write may have succeeded with only the scheduler bookkeeping lost (see
docs/content/dev/internals/shared-state/scheduler-db/postgresql/garbage-collection.md).

A real crash cannot park a session at the exact point these paths recover from, so the orphaned
rows are seeded straight into the scheduler DB (the same approach the failed-queue cta-admin tests
use), with a stale MOUNT_QUEUE_LAST_FETCH heartbeat making the fake mount a dead-mount candidate.
The catalogued copy used by the reconciliation tests is a REAL file archived through EOS first.

These tests need the cleanup routines to run on a fast cadence - see the test-dead-mount-gc CI
job, which deploys them with second-scale sleepIntervalSecs/ageForCollectionSecs.
"""

import json
import shlex
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from system_tests.helpers.error_expectations import ErrorExpectations
from system_tests.helpers.hosts import (
    CtaCliHost,
    EosClientHost,
    SchedulerPostgresHost,
)
from system_tests.helpers.utils import (
    TempTapePool,
    TempVirtualOrganization,
    wait_for_condition,
)

GC_WAIT_SECS = 180
GC_POLL_SECS = 2


@pytest.fixture(scope="module")
def parked_tape_pool(
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    postgres_scheduler_enabled: bool,
) -> Iterator[str]:
    """Create a REAL tape pool (with a VO) that holds no tapes, for seeded archive rows to use.

    The tape pool must exist in the catalogue: cta-taped's scheduling loop looks up the VO of
    every tape pool with queued jobs, and a pool it cannot resolve raises an ERROR that the
    verification stage rejects. Giving the pool no tapes means no archive mount is ever created
    for it, so a requeued or pending seeded row stays put instead of being picked up by a drive.

    A default repack VO (isrepackvo) is also created: an instance that has repack jobs always has
    one, and without it the scheduler raises an ERROR the moment a requeued repack archive job
    becomes a potential ArchiveForRepack mount. It owns no tape pool of its own - it only has to
    exist, the same way the repack system test sets one up.
    """
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    vo_name = "deadmountgc_vo"
    repack_vo_name = "deadmountgc_repack_vo"
    pool_name = "deadmountgc_parked_pool"
    with (
        TempVirtualOrganization(cta_cli, repack_vo_name, disk_instance_name, extra_flags="--isrepackvo true"),
        TempVirtualOrganization(cta_cli, vo_name, disk_instance_name),
        TempTapePool(cta_cli, pool_name, vo_name),
    ):
        yield pool_name


ARCHIVE_ACTIVE_COLUMNS = (
    "ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY, PRIORITY, "
    "MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME, CHECKSUMBLOB, "
    "CREATION_TIME, DISK_INSTANCE, DISK_FILE_ID, DISK_FILE_OWNER_UID, DISK_FILE_GID, DISK_FILE_PATH, "
    "ARCHIVE_REPORT_URL, ARCHIVE_ERROR_REPORT_URL, REQUESTER_NAME, REQUESTER_GROUP, SRC_URL, STORAGE_CLASS, "
    "RETRIES_WITHIN_MOUNT, MAX_RETRIES_WITHIN_MOUNT, TOTAL_RETRIES, LAST_MOUNT_WITH_FAILURE, MAX_TOTAL_RETRIES, "
    "TOTAL_REPORT_RETRIES, MAX_REPORT_RETRIES, VID, DRIVE, HOST, MOUNT_TYPE, LOGICAL_LIBRARY, MOUNT_ID, "
    "IS_REPORTING"
)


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
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    test_dir: Path,
    postgres_scheduler_enabled: bool,
) -> ArchivedFile:
    """Archive one real file and record the identity the reconciliation checks against."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    cta_cli.set_all_drives_up()
    file_path = eos_client.generate_and_archive_file(
        disk_instance_name, test_dir / "dead_mount_gc", append_uid=True, wait_timeout_secs=120
    )
    file_info = json.loads(eos_client.file_info(disk_instance_name, file_path, json_output=True))
    tape_files = json.loads(
        cta_cli.exec_with_output(
            f"cta-admin --json tf ls --fxid {file_info['fxid']} -i {shlex.quote(disk_instance_name)}"
        )
    )
    assert len(tape_files) == 1, f"Expected exactly one tape file for {file_path}"
    tape_file = tape_files[0]
    return ArchivedFile(
        archive_file_id=int(tape_file["af"]["archiveId"]),
        disk_file_id=str(int(file_info["fxid"], 16)),
        disk_instance=disk_instance_name,
        vid=tape_file["tf"]["vid"],
        copy_nb=int(tape_file["tf"]["copyNb"]),
        size_in_bytes=int(tape_file["af"]["size"]),
    )


def _seed_stale_heartbeat(scheduler_postgres: SchedulerPostgresHost, mount_id: int, queue_type: str) -> None:
    """Register the fake mount as a dead-mount candidate: a heartbeat far older than any limit."""
    scheduler_postgres.run_sql(
        "INSERT INTO MOUNT_QUEUE_LAST_FETCH (MOUNT_ID, LAST_UPDATE_TIME, QUEUE_TYPE) "  # noqa: S608
        f"VALUES ({mount_id}, 1, '{queue_type}') ON CONFLICT DO NOTHING"
    )


def _seed_archive_active_row(
    scheduler_postgres: SchedulerPostgresHost,
    mount_id: int,
    tape_pool: str,
    *,
    archive_file_id: int,
    disk_instance: str,
    disk_file_id: str,
    vid: str,
    copy_nb: int,
    size_in_bytes: int,
) -> str:
    """One archive job orphaned at its transfer status (report URLs '' -> NullReporter on replay)."""
    values = (
        f"{archive_file_id}, 1, 'AJS_ToTransferForUser', '{tape_pool}', 'deadmountgc_mp', 1, "
        f"0, {archive_file_id}, {size_in_bytes}, {copy_nb}, 500, '\\x', "
        f"500, '{disk_instance}', '{disk_file_id}', 9751, 9752, '/deadmountgc/path', "
        "'', '', 'user1', 'eosusers', 'root://deadmountgc/src', 'deadmountgc_sc', "
        "0, 2, 0, 0, 2, "
        f"0, 2, '{vid}', 'deadmountgc_drive', 'deadmountgc_host', 'ARCHIVE_FOR_USER', 'deadmountgc_lib', {mount_id}, "
        "FALSE"
    )
    return scheduler_postgres.insert_row("ARCHIVE_ACTIVE_QUEUE", ARCHIVE_ACTIVE_COLUMNS, values)


def _count(scheduler_postgres: SchedulerPostgresHost, table: str, where: str) -> int:
    return int(scheduler_postgres.run_sql(f"SELECT COUNT(*) FROM {table} WHERE {where}"))  # noqa: S608


def _seed_repack_tracking(scheduler_postgres: SchedulerPostgresHost, vid: str) -> str:
    """Minimal REPACK_REQUEST_TRACKING row to satisfy the repack queue tables' FK on REPACK_REQUEST_ID."""
    return scheduler_postgres.insert_row(
        "REPACK_REQUEST_TRACKING",
        "VID, STATUS",
        f"'{vid}', 'RRS_Running'",
        returning="REPACK_REQUEST_ID",
    )


REPACK_ARCHIVE_ACTIVE_COLUMNS = "REPACK_REQUEST_ID, " + ARCHIVE_ACTIVE_COLUMNS


def _seed_repack_archive_active_row(
    scheduler_postgres: SchedulerPostgresHost,
    mount_id: int,
    repack_request_id: str,
    tape_pool: str,
    *,
    archive_file_id: int,
    disk_instance: str,
    disk_file_id: str,
    vid: str,
    copy_nb: int,
    size_in_bytes: int,
) -> str:
    """One repack archive job orphaned at AJS_ToTransferForRepack, owned by a dead mount."""
    values = (
        f"{repack_request_id}, {archive_file_id}, 1, 'AJS_ToTransferForRepack', '{tape_pool}', 'deadmountgc_mp', 1, "
        f"0, {archive_file_id}, {size_in_bytes}, {copy_nb}, 500, '\\x', "
        f"500, '{disk_instance}', '{disk_file_id}', 9751, 9752, '/deadmountgc/path', "
        "'', '', 'user1', 'eosusers', 'root://deadmountgc/src', 'deadmountgc_sc', "
        "0, 2, 0, 0, 2, "
        f"0, 2, '{vid}', 'deadmountgc_drive', 'deadmountgc_host', 'ARCHIVE_FOR_REPACK', 'deadmountgc_lib', {mount_id}, "
        "FALSE"
    )
    return scheduler_postgres.insert_row("REPACK_ARCHIVE_ACTIVE_QUEUE", REPACK_ARCHIVE_ACTIVE_COLUMNS, values)


def test_dead_mount_archive_job_with_catalogued_copy_is_completed_not_rewritten(
    scheduler_postgres: SchedulerPostgresHost,
    cta_cli: CtaCliHost,
    archived_file: ArchivedFile,
    parked_tape_pool: str,
) -> None:
    """A catalogued copy must have its completion replayed, never be requeued for a second write."""
    mount_id = 987650001
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    job_id = _seed_archive_active_row(
        scheduler_postgres,
        mount_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid=archived_file.vid,
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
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
            cta_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
        )
        assert len(tape_files) == 1
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_PENDING_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_FAILED_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_archive_job_without_catalogued_copy_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    archived_file: ArchivedFile,
    parked_tape_pool: str,
) -> None:
    """A copy whose write never happened goes back to the pending queue for a fresh transfer."""
    mount_id = 987650002
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    job_id = _seed_archive_active_row(
        scheduler_postgres,
        mount_id,
        parked_tape_pool,
        archive_file_id=4200099001,
        disk_instance=archived_file.disk_instance,  # real instance, nonexistent file: no catalogue match
        disk_file_id="999999999901",
        vid="VDEADGC01",
        copy_nb=1,
        size_in_bytes=1000,
    )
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


def test_dead_mount_archive_job_with_copy_on_another_tape_is_left_for_the_operator(
    scheduler_postgres: SchedulerPostgresHost,
    archived_file: ArchivedFile,
    error_expectations: ErrorExpectations,
    parked_tape_pool: str,
) -> None:
    """A copy catalogued on a DIFFERENT tape is left in place (deferred, logged), not re-written.

    Only its LAST_UPDATE_TIME is touched, rotating it to the back of the cleanup's page.
    """
    # The deferral deliberately logs an operator-attention error on every cleanup pass that sees
    # the row - that error IS the behavior under test.
    error_expectations.allow_message("orphaned job's copy is catalogued on a different tape")
    mount_id = 987650003
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    job_id = _seed_archive_active_row(
        scheduler_postgres,
        mount_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid="VDEADGC02",  # NOT the tape the catalogue has the copy on
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    scheduler_postgres.run_sql(
        f"UPDATE ARCHIVE_ACTIVE_QUEUE SET LAST_UPDATE_TIME = 1 WHERE JOB_ID = {job_id}"  # noqa: S608
    )
    try:
        # The deferral's only visible effect is the LAST_UPDATE_TIME touch - the status and the
        # queue must not change.
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM ARCHIVE_ACTIVE_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND STATUS = 'AJS_ToTransferForUser' AND LAST_UPDATE_TIME > 1"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        assert _count(scheduler_postgres, "ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_id}") == 0
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608
        scheduler_postgres.run_sql(
            f"DELETE FROM MOUNT_QUEUE_LAST_FETCH WHERE MOUNT_ID = {mount_id}"  # noqa: S608
        )


def test_dead_mount_retrieve_job_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    postgres_scheduler_enabled: bool,
) -> None:
    """Retrieve has no catalogue write - a re-read is safe, so an orphan goes back to pending."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    mount_id = 987650004
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "RETRIEVE_ACTIVE")
    columns = (
        "RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID, SIZE_IN_BYTES, CREATION_TIME, "
        "START_TIME, STORAGE_CLASS, VID, MOUNT_POLICY, PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, FSEQ, "
        "BLOCK_ID, MOUNT_ID, IS_REPORTING"
    )
    values = (
        "4200099002, 1, 'RJS_ToTransfer', 4200099002, 1000, 500, "
        "500, 'deadmountgc_sc', 'VDEADGC03', 'deadmountgc_mp', 1, 0, 1, 10, "
        f"100, {mount_id}, FALSE"
    )
    job_id = scheduler_postgres.insert_row("RETRIEVE_ACTIVE_QUEUE", columns, values)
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
    parked_tape_pool: str,
) -> None:
    """A job pinned to its own dead mount is freed by the pending-queue cleanup nulling MOUNT_ID."""
    mount_id = 987650005
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_PENDING")
    columns = (
        "ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY, PRIORITY, "
        "MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME, CREATION_TIME, "
        "SRC_URL, STORAGE_CLASS, MOUNT_ID"
    )
    values = (
        f"4200099003, 1, 'AJS_ToTransferForUser', '{parked_tape_pool}', 'deadmountgc_mp', 1, "
        "0, 4200099003, 1000, 1, 500, 500, "
        f"'root://deadmountgc/src', 'deadmountgc_sc', {mount_id}"
    )
    job_id = scheduler_postgres.insert_row("ARCHIVE_PENDING_QUEUE", columns, values)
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "RETRIEVE_PENDING")
    columns = (
        "RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID, SIZE_IN_BYTES, CREATION_TIME, "
        "START_TIME, STORAGE_CLASS, VID, MOUNT_POLICY, PRIORITY, MIN_RETRIEVE_REQUEST_AGE, COPY_NB, FSEQ, "
        "BLOCK_ID, MOUNT_ID, IS_REPORTING"
    )
    values = (
        "4200099004, 1, 'RJS_ToTransfer', 4200099004, 1000, 500, "
        "500, 'deadmountgc_sc', 'VDEADGC04', 'deadmountgc_mp', 1, 0, 1, 10, "
        f"100, {mount_id}, FALSE"
    )
    job_id = scheduler_postgres.insert_row("RETRIEVE_PENDING_QUEUE", columns, values)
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
    parked_tape_pool: str,
) -> None:
    """ResubmitInactiveReportingRoutine clears IS_REPORTING on a row whose reporter died."""
    # The row is at a report status (not a transfer status), so the dead-mount reconciliation never
    # touches it - this isolates the IS_REPORTING reset. ARCHIVE_FILE_ID is a fresh, never-archived
    # id so no reporting actually fires once the flag is cleared; the test only checks the reset.
    columns = (
        "ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY, PRIORITY, "
        "MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME, CREATION_TIME, "
        "SRC_URL, STORAGE_CLASS, IS_REPORTING, LAST_UPDATE_TIME"
    )
    values = (
        f"4200099005, 1, 'AJS_ToReportToUserForFailure', '{parked_tape_pool}', 'deadmountgc_mp', 1, "
        "0, 4200099005, 1000, 1, 500, 500, "
        "'root://deadmountgc/src', 'deadmountgc_sc', TRUE, 1"
    )
    job_id = scheduler_postgres.insert_row("ARCHIVE_ACTIVE_QUEUE", columns, values)
    try:
        wait_for_condition(
            lambda: (
                int(
                    scheduler_postgres.run_sql(
                        "SELECT COUNT(*) FROM ARCHIVE_ACTIVE_QUEUE "  # noqa: S608
                        f"WHERE JOB_ID = {job_id} AND IS_REPORTING = FALSE"
                    )
                )
                == 1
            ),
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID = {job_id}")  # noqa: S608


def test_dead_mount_repack_retrieve_job_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    postgres_scheduler_enabled: bool,
) -> None:
    """Repack retrieve orphan is requeued to pending, keeping its REPACK_REARCHIVE_* columns."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    mount_id = 987650007
    repack_request_id = _seed_repack_tracking(scheduler_postgres, "VDEADGC05")
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_RETRIEVE_ACTIVE")
    columns = (
        "REPACK_REQUEST_ID, RETRIEVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, ARCHIVE_FILE_ID, SIZE_IN_BYTES, "
        "CREATION_TIME, START_TIME, STORAGE_CLASS, VID, MOUNT_POLICY, PRIORITY, MIN_RETRIEVE_REQUEST_AGE, "
        "COPY_NB, FSEQ, BLOCK_ID, MOUNT_ID, IS_REPORTING, REPACK_REARCHIVE_COPY_NBS, REPACK_REARCHIVE_TAPE_POOLS"
    )
    values = (
        f"{repack_request_id}, 4200099006, 1, 'RJS_ToTransfer', 4200099006, 1000, "
        "500, 500, 'deadmountgc_sc', 'VDEADGC05', 'deadmountgc_mp', 1, 0, "
        f"1, 10, 100, {mount_id}, FALSE, '1,2', 'deadmountgc_tp1,deadmountgc_tp2'"
    )
    job_id = scheduler_postgres.insert_row("REPACK_RETRIEVE_ACTIVE_QUEUE", columns, values)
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
    cta_cli: CtaCliHost,
    archived_file: ArchivedFile,
    parked_tape_pool: str,
) -> None:
    """Replay a catalogued repack archive copy to ReadyForDeletion, never requeue it.

    The repack branch of the catalogue reconciliation: a repack archive copy whose tape write
    already reached the catalogue has its completion replayed through updateRepackJobSuccess(),
    reaching ReadyForDeletion, never requeued for a second write. The reconciliation matches on
    (ARCHIVE_FILE_ID, COPY_NB, VID) and does not care whether the catalogue entry came from a
    repack or a user write, so the real catalogued copy from the archived_file fixture is a valid
    stand-in for a repack destination copy. repackReport is disabled in this CI job, so the
    replayed row stays at ReadyForDeletion for the assertion instead of being swept and deleted by
    getNextSuccessfulArchiveRepackReportBatch().
    """
    mount_id = 987650009
    repack_request_id = _seed_repack_tracking(scheduler_postgres, archived_file.vid)
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_ACTIVE")
    job_id = _seed_repack_archive_active_row(
        scheduler_postgres,
        mount_id,
        repack_request_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid=archived_file.vid,
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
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
            cta_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
        )
        assert len(tape_files) == 1
    finally:
        scheduler_postgres.run_sql(
            f"DELETE FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = {repack_request_id}"  # noqa: S608
        )


def test_dead_mount_repack_pending_job_is_released(
    scheduler_postgres: SchedulerPostgresHost,
    parked_tape_pool: str,
) -> None:
    """Repack archive job pinned to its dead mount is freed by the repack pending cleanup."""
    mount_id = 987650008
    repack_request_id = _seed_repack_tracking(scheduler_postgres, "VDEADGC06")
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_PENDING")
    columns = (
        "REPACK_REQUEST_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY, PRIORITY, "
        "MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME, CREATION_TIME, "
        "SRC_URL, STORAGE_CLASS, MOUNT_ID"
    )
    values = (
        f"{repack_request_id}, 4200099007, 1, 'AJS_ToTransferForRepack', '{parked_tape_pool}', 'deadmountgc_mp', 1, "
        "0, 4200099007, 1000, 1, 500, 500, "
        f"'root://deadmountgc/src', 'deadmountgc_sc', {mount_id}"
    )
    job_id = scheduler_postgres.insert_row("REPACK_ARCHIVE_PENDING_QUEUE", columns, values)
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
