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

from system_tests.helpers.hosts import (
    CtaCliHost,
    CtaMaintdHost,
    EosClientHost,
    SchedulerPostgresHost,
)
from system_tests.helpers.test_env import TestEnv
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
    """Register the fake mount as a dead-mount candidate: a heartbeat far older than any limit.

    Call this AFTER the mount's job rows are inserted. The heartbeat is the dead-mount detection
    signal, and a cleanup pass retires it the moment it finds zero jobs for the mount - so if it
    exists before the jobs, maintd can delete it in the gap and the jobs seeded afterwards become
    invisible to that routine.
    """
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
    archive_request_id: int | None = None,
    request_job_count: int = 1,
) -> str:
    """One archive job orphaned at its transfer status (report URLs '' -> NullReporter on replay).

    archive_request_id defaults to archive_file_id; pass it (with request_job_count > 1) to make two
    seeded rows siblings of one multi-copy request.
    """
    request_id = archive_file_id if archive_request_id is None else archive_request_id
    values = (
        f"{request_id}, {request_job_count}, 'AJS_ToTransferForUser', '{tape_pool}', 'deadmountgc_mp', 1, "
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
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


def test_dead_mount_archive_job_with_changed_disk_file_id_is_completed_not_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    cta_cli: CtaCliHost,
    archived_file: ArchivedFile,
    parked_tape_pool: str,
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
    job_id = _seed_archive_active_row(
        scheduler_postgres,
        mount_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id="999999999999",  # stale: differs from the catalogue's current disk file id
        vid=archived_file.vid,
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    try:
        # Completes (reported via NullReporter, then removed from the active queue), despite the
        # disk-file-id miss - the ARCHIVE_FILE_ID verification found the catalogued copy.
        wait_for_condition(
            lambda: _count(scheduler_postgres, "ARCHIVE_ACTIVE_QUEUE", f"JOB_ID = {job_id}") == 0,
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )
        assert _count(scheduler_postgres, "ARCHIVE_PENDING_QUEUE", f"JOB_ID = {job_id}") == 0
        assert _count(scheduler_postgres, "ARCHIVE_FAILED_QUEUE", f"JOB_ID = {job_id}") == 0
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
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
    parked_tape_pool: str,
) -> None:
    """A multi-copy request with one catalogued and one uncatalogued copy is rescued cleanly.

    Both copies of one ARCHIVE_REQUEST_ID died on the same mount: copy A's write reached the
    catalogue (replay to completion), copy B's never did (requeue). The rescue therefore touches two
    siblings of one group in a single transaction, across BOTH buckets - the case that, without the
    up-front group pre-lock in the canonical order, could deadlock a concurrent live settlement
    (AB-BA on the two sibling rows). Here the rescue must simply partition them correctly: B requeues
    to PENDING, and A parks at AJS_WaitReplicasBeforeReportingSuccessToDisk because its sibling has
    not settled yet. No error, no row stranded.
    """
    mount_id = 987650012
    archive_request_id = 4200099012
    copy_b_nb = archived_file.copy_nb + 1  # a copy number the catalogue does NOT hold -> requeue
    # Copy A: catalogued on its destination tape -> completion replay.
    job_a = _seed_archive_active_row(
        scheduler_postgres,
        mount_id,
        parked_tape_pool,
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
    job_b = _seed_archive_active_row(
        scheduler_postgres,
        mount_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid="VDEADGCDST3",
        copy_nb=copy_b_nb,
        size_in_bytes=archived_file.size_in_bytes,
        archive_request_id=archive_request_id,
        request_job_count=2,
    )
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_ACTIVE")
    try:
        # B requeued to pending; A parked waiting for its sibling - both outcomes in one rescue txn.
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
    """Retrieve has no catalogue write - a re-read is safe, so an orphan goes back to pending."""
    if not postgres_scheduler_enabled:
        pytest.skip("The dead-mount cleanup routines under test are specific to the postgres scheduler")
    mount_id = 987650004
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "RETRIEVE_ACTIVE")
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "ARCHIVE_PENDING")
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "RETRIEVE_PENDING")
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
    """ResubmitInactiveReportingRoutine clears IS_REPORTING on a row whose reporter died.

    The row is at a report status (not a transfer status), so the dead-mount reconciliation never
    touches it - this isolates the IS_REPORTING reset. It carries the FULL shape of a real stuck
    reporting row (every column the report routine reads once the reset frees the row: disk-file
    identity, VID, retry counters, mount identity), with report URLs the reporter resolves to the
    NullReporter. The ERROR report URL must be 'null:' rather than '': a FAILURE report appends the
    base64-encoded failure reason to it, so an empty prefix yields a bare base64 blob no reporter
    scheme matches ("failed to launch reporter" ERRORs the verification test rejects), while the
    success-side URL may stay '' (returned verbatim, and ^$ already maps to the NullReporter).
    A partial seed poisons the reporter the same way: it throws on the first NULL column
    mid-result-set. The assertion only checks that the row is no longer stuck at
    IS_REPORTING = TRUE - whether it is then reported out is the report routine's business. No
    heartbeat is seeded for the mount id, so no dead-mount routine ever considers it; the resubmit
    is interval-only.
    """
    values = (
        f"4200099005, 1, 'AJS_ToReportToUserForFailure', '{parked_tape_pool}', 'deadmountgc_mp', 1, "
        "0, 4200099005, 1000, 1, 500, '\\x', "
        "500, 'deadmountgc_di', '999999999005', 9751, 9752, '/deadmountgc/path', "
        "'', 'null:', 'user1', 'eosusers', 'root://deadmountgc/src', 'deadmountgc_sc', "
        "0, 2, 0, 0, 2, "
        "0, 2, 'V99005', 'deadmountgc_drive', 'deadmountgc_host', 'ARCHIVE_FOR_USER', 'deadmountgc_lib', 987650099, "
        "TRUE"
    )
    job_id = scheduler_postgres.insert_row(
        "ARCHIVE_ACTIVE_QUEUE", ARCHIVE_ACTIVE_COLUMNS + ", LAST_UPDATE_TIME", values + ", 1"
    )
    try:
        # Resubmit un-sticks the row: it is no longer parked at IS_REPORTING = TRUE in the active
        # queue (it may then be reported out by the report routine - either way it left that state).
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
    repack_request_id = _seed_repack_tracking(scheduler_postgres, "VDEADGC05")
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_RETRIEVE_ACTIVE")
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
    already reached the catalogue (on the DESTINATION tape, distinct from the repack source tape)
    has its completion replayed through updateRepackJobSuccess(), reaching ReadyForDeletion, never
    requeued for a second write. The source VID is seeded distinct from the destination VID so this
    exercises the destination-match branch specifically, not a source==destination coincidence.
    repackReport is disabled in this CI job, so the replayed row stays at ReadyForDeletion for the
    assertion instead of being swept and deleted by getNextSuccessfulArchiveRepackReportBatch().
    """
    mount_id = 987650009
    # Source tape distinct from the catalogued destination copy (archived_file.vid).
    repack_request_id = _seed_repack_tracking(scheduler_postgres, "VDEADGCSRC1")
    job_id = _seed_repack_archive_active_row(
        scheduler_postgres,
        mount_id,
        repack_request_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid=archived_file.vid,  # destination == the catalogued copy's tape -> completion replay
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_ACTIVE")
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


def test_dead_mount_repack_archive_copy_still_on_source_tape_is_requeued(
    scheduler_postgres: SchedulerPostgresHost,
    cta_cli: CtaCliHost,
    archived_file: ArchivedFile,
    parked_tape_pool: str,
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
    repack_request_id = _seed_repack_tracking(scheduler_postgres, archived_file.vid)
    job_id = _seed_repack_archive_active_row(
        scheduler_postgres,
        mount_id,
        repack_request_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid="VDEADGCDST1",  # attempted destination, distinct from the catalogued source copy
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_ACTIVE")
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
            cta_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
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
    cta_cli: CtaCliHost,
    archived_file: ArchivedFile,
    parked_tape_pool: str,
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
    repack_request_id = _seed_repack_tracking(scheduler_postgres, "VDEADGCSRC2")
    job_id = _seed_repack_archive_active_row(
        scheduler_postgres,
        mount_id,
        repack_request_id,
        parked_tape_pool,
        archive_file_id=archived_file.archive_file_id,
        disk_instance=archived_file.disk_instance,
        disk_file_id=archived_file.disk_file_id,
        vid="VDEADGCDST2",  # attempted destination, not the catalogued copy's tape
        copy_nb=archived_file.copy_nb,
        size_in_bytes=archived_file.size_in_bytes,
    )
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_ACTIVE")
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
            cta_cli.exec_with_output(f"cta-admin --json tf ls --id {archived_file.archive_file_id}")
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
    parked_tape_pool: str,
) -> None:
    """Repack archive job pinned to its dead mount is freed by the repack pending cleanup."""
    mount_id = 987650008
    repack_request_id = _seed_repack_tracking(scheduler_postgres, "VDEADGC06")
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
    _seed_stale_heartbeat(scheduler_postgres, mount_id, "REPACK_ARCHIVE_PENDING")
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
    columns = (
        "ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY, PRIORITY, "
        "MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME, CREATION_TIME, "
        "SRC_URL, STORAGE_CLASS, LAST_UPDATE_TIME"
    )
    common_values = (
        "1, 'AJS_ToReportToUserForFailure', 'deadmountgc_failed_pool', 'deadmountgc_mp', 1, "
        "0, {afid}, 1000, 1, 500, 500, "
        "'root://deadmountgc/failed', 'deadmountgc_sc', {last_update_time}"
    )
    old_job_id = scheduler_postgres.insert_row(
        "ARCHIVE_FAILED_QUEUE", columns, "4200099006, " + common_values.format(afid=4200099006, last_update_time="1")
    )
    fresh_job_id = scheduler_postgres.insert_row(
        "ARCHIVE_FAILED_QUEUE",
        columns,
        "4200099007, "
        + common_values.format(
            afid=4200099007, last_update_time="EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT + 3600"
        ),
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


def _maintd_host_for_routine(env: TestEnv, routine_name: str) -> CtaMaintdHost:
    """Return the maintd pod running the named routine.

    Each routine group is deployed as its own maintd process with a single routine enabled, so the
    pod is identified by the routine name appearing in its log. `env.cta_maintd` holds one host per
    routine pod and the `cta_maintd` fixture hands back an arbitrary one, hence this lookup.
    """
    for host in env.cta_maintd:
        log_file = shlex.quote(str(host.log_file_path))
        matches = host.exec_with_output(f"grep -acF {shlex.quote(routine_name)} {log_file} || true").strip()
        if matches not in ("", "0"):
            return host
    pytest.fail(f"no maintd pod logged any batch of {routine_name}")


def test_failed_queue_retention_drains_a_multi_batch_backlog_in_one_cycle(
    env: TestEnv,
    scheduler_postgres: SchedulerPostgresHost,
    postgres_scheduler_enabled: bool,
) -> None:
    """A backlog larger than batch_size is cleared within one cycle, not one batch per cycle.

    Retention is batch bounded, so without the runner's drain loop a backlog is worked off at
    batch_size rows per cycle, which on the operator-scale daily cadence cannot keep up with the
    failure rate. This seeds five batches worth of aged failed rows (this job overrides
    schedulerMaintenanceCleanup.batchSize to make five batches cheap) and proves two things: the
    whole backlog goes, and the runner really gave the routine several batches inside one cycle,
    which it reports in its per-cycle drain summary. Reading the summary rather than timing the
    deletions keeps the test independent of how quickly the pod happens to be scheduled.
    """
    if not postgres_scheduler_enabled:
        pytest.skip("The scheduler maintenance cleanup routines under test are specific to the postgres scheduler")
    first_job_id = 4200099100
    last_job_id = 4200099199  # 100 rows, five batches at this job's batchSize=20
    job_id_range = f"JOB_ID BETWEEN {first_job_id} AND {last_job_id}"
    seed_sql = (
        "INSERT INTO ARCHIVE_FAILED_QUEUE ("  # noqa: S608
        "JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, STATUS, TAPE_POOL, MOUNT_POLICY, PRIORITY, "
        "MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME, CREATION_TIME, "
        "SRC_URL, STORAGE_CLASS, LAST_UPDATE_TIME) "
        "SELECT g, g, 1, 'AJS_ToReportToUserForFailure'::ARCHIVE_JOB_STATUS, 'deadmountgc_failed_pool', "
        "'deadmountgc_mp', 1, 0, g, 1000, 1, 500, 500, 'root://deadmountgc/drain', 'deadmountgc_sc', 1 "
        f"FROM generate_series({first_job_id}, {last_job_id}) AS g"
    )
    scheduler_postgres.run_sql(seed_sql)
    try:
        wait_for_condition(
            lambda: _count(scheduler_postgres, "ARCHIVE_FAILED_QUEUE", job_id_range) == 0,
            timeout_secs=GC_WAIT_SECS,
            interval_secs=GC_POLL_SECS,
        )

        maintd = _maintd_host_for_routine(env, "DeleteOldFailedQueuesRoutine")
        log_file = shlex.quote(str(maintd.log_file_path))
        summaries = maintd.exec_with_output(f"grep -aF 'drained backlog over several rounds' {log_file} || true")
        records = [json.loads(line) for line in summaries.splitlines() if line.strip()]
        assert records, "the retention routine never reported a multi-round drain, so it ran one batch per cycle"
        assert max(int(record["rounds"]) for record in records) >= 2
    finally:
        scheduler_postgres.run_sql(f"DELETE FROM ARCHIVE_FAILED_QUEUE WHERE {job_id_range}")  # noqa: S608
