# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Seed rows for the postgres scheduler job queues.

A test cannot always drive a job into the state a code path recovers from, so it seeds the row
itself. The column sets of those rows live here, and not in each test, so that a schema change
needs one edit. Every function names its columns, inserts one row and returns its JOB_ID.
"""

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from system_tests.helpers.hosts import SchedulerPostgresHost


# Every column of the active archive queues. The pending and failed queues take a subset.
_ARCHIVE_ACTIVE_DEFAULTS: dict[str, Any] = {
    "REQUEST_JOB_COUNT": 1,
    "MOUNT_POLICY": "deadmountgc_mp",
    "PRIORITY": 1,
    "MIN_ARCHIVE_REQUEST_AGE": 0,
    "START_TIME": 500,
    "CHECKSUMBLOB": "\\x",
    "CREATION_TIME": 500,
    "DISK_FILE_OWNER_UID": 9751,
    "DISK_FILE_GID": 9752,
    "DISK_FILE_PATH": "/deadmountgc/path",
    "ARCHIVE_REPORT_URL": "",
    "ARCHIVE_ERROR_REPORT_URL": "",
    "REQUESTER_NAME": "user1",
    "REQUESTER_GROUP": "eosusers",
    "SRC_URL": "root://deadmountgc/src",
    "STORAGE_CLASS": "deadmountgc_sc",
    "RETRIES_WITHIN_MOUNT": 0,
    "MAX_RETRIES_WITHIN_MOUNT": 2,
    "TOTAL_RETRIES": 0,
    "LAST_MOUNT_WITH_FAILURE": 0,
    "MAX_TOTAL_RETRIES": 2,
    "TOTAL_REPORT_RETRIES": 0,
    "MAX_REPORT_RETRIES": 2,
    "DRIVE": "deadmountgc_drive",
    "HOST": "deadmountgc_host",
    "LOGICAL_LIBRARY": "deadmountgc_lib",
    "IS_REPORTING": False,
}


def seed_archive_active_job(
    scheduler_postgres: SchedulerPostgresHost,
    *,
    mount_id: int,
    tape_pool: str,
    archive_file_id: int,
    disk_instance: str,
    disk_file_id: str,
    vid: str,
    copy_nb: int,
    size_in_bytes: int,
    repack_request_id: str | None = None,
    archive_request_id: int | None = None,
    request_job_count: int = 1,
    status: str | None = None,
    is_reporting: bool = False,
    error_report_url: str = "",
    last_update_time: int | None = None,
) -> str:
    """One archive job in an active queue, owned by the given mount.

    A repack job goes to REPACK_ARCHIVE_ACTIVE_QUEUE: pass repack_request_id. archive_request_id
    defaults to archive_file_id. Two rows with one archive_request_id and request_job_count > 1
    are the siblings of a multi-copy request. The report URLs resolve to the NullReporter.
    """
    is_repack = repack_request_id is not None
    values = dict(_ARCHIVE_ACTIVE_DEFAULTS)
    values.update(
        {
            "ARCHIVE_REQUEST_ID": archive_file_id if archive_request_id is None else archive_request_id,
            "REQUEST_JOB_COUNT": request_job_count,
            "STATUS": status or ("AJS_ToTransferForRepack" if is_repack else "AJS_ToTransferForUser"),
            "TAPE_POOL": tape_pool,
            "ARCHIVE_FILE_ID": archive_file_id,
            "SIZE_IN_BYTES": size_in_bytes,
            "COPY_NB": copy_nb,
            "DISK_INSTANCE": disk_instance,
            "DISK_FILE_ID": disk_file_id,
            "ARCHIVE_ERROR_REPORT_URL": error_report_url,
            "VID": vid,
            "MOUNT_TYPE": "ARCHIVE_FOR_REPACK" if is_repack else "ARCHIVE_FOR_USER",
            "MOUNT_ID": mount_id,
            "IS_REPORTING": is_reporting,
        }
    )
    if is_repack:
        values["REPACK_REQUEST_ID"] = repack_request_id
    if last_update_time is not None:
        values["LAST_UPDATE_TIME"] = last_update_time
    table = "REPACK_ARCHIVE_ACTIVE_QUEUE" if is_repack else "ARCHIVE_ACTIVE_QUEUE"
    return scheduler_postgres.insert_row(table, values)


def seed_archive_pending_job(
    scheduler_postgres: SchedulerPostgresHost,
    *,
    mount_id: int,
    tape_pool: str,
    archive_file_id: int,
    repack_request_id: str | None = None,
    size_in_bytes: int = 1000,
    copy_nb: int = 1,
) -> str:
    """One archive job pinned to the given mount in a pending queue, waiting for its own retry."""
    is_repack = repack_request_id is not None
    values: dict[str, Any] = {
        "ARCHIVE_REQUEST_ID": archive_file_id,
        "REQUEST_JOB_COUNT": 1,
        "STATUS": "AJS_ToTransferForRepack" if is_repack else "AJS_ToTransferForUser",
        "TAPE_POOL": tape_pool,
        "MOUNT_POLICY": "deadmountgc_mp",
        "PRIORITY": 1,
        "MIN_ARCHIVE_REQUEST_AGE": 0,
        "ARCHIVE_FILE_ID": archive_file_id,
        "SIZE_IN_BYTES": size_in_bytes,
        "COPY_NB": copy_nb,
        "START_TIME": 500,
        "CREATION_TIME": 500,
        "SRC_URL": "root://deadmountgc/src",
        "STORAGE_CLASS": "deadmountgc_sc",
        "MOUNT_ID": mount_id,
    }
    if is_repack:
        values["REPACK_REQUEST_ID"] = repack_request_id
    table = "REPACK_ARCHIVE_PENDING_QUEUE" if is_repack else "ARCHIVE_PENDING_QUEUE"
    return scheduler_postgres.insert_row(table, values)


def seed_archive_failed_job(
    scheduler_postgres: SchedulerPostgresHost,
    *,
    archive_file_id: int,
    tape_pool: str,
    last_update_time: int,
    size_in_bytes: int = 1000,
) -> str:
    """One failed archive job, for the retention sweep. Its age comes from last_update_time."""
    return scheduler_postgres.insert_row(
        "ARCHIVE_FAILED_QUEUE",
        {
            "ARCHIVE_REQUEST_ID": archive_file_id,
            "REQUEST_JOB_COUNT": 1,
            "STATUS": "AJS_ToReportToUserForFailure",
            "TAPE_POOL": tape_pool,
            "MOUNT_POLICY": "deadmountgc_mp",
            "PRIORITY": 1,
            "MIN_ARCHIVE_REQUEST_AGE": 0,
            "ARCHIVE_FILE_ID": archive_file_id,
            "SIZE_IN_BYTES": size_in_bytes,
            "COPY_NB": 1,
            "START_TIME": 500,
            "CREATION_TIME": 500,
            "SRC_URL": "root://deadmountgc/failed",
            "STORAGE_CLASS": "deadmountgc_sc",
            "LAST_UPDATE_TIME": last_update_time,
        },
    )


def seed_retrieve_job(
    scheduler_postgres: SchedulerPostgresHost,
    *,
    stage: str,
    mount_id: int,
    archive_file_id: int,
    vid: str,
    repack_request_id: str | None = None,
    rearchive_copy_nbs: str | None = None,
    rearchive_tape_pools: str | None = None,
    size_in_bytes: int = 1000,
    copy_nb: int = 1,
) -> str:
    """One retrieve job owned by the given mount, in the ACTIVE or the PENDING queue of its stage."""
    is_repack = repack_request_id is not None
    values: dict[str, Any] = {
        "RETRIEVE_REQUEST_ID": archive_file_id,
        "REQUEST_JOB_COUNT": 1,
        "STATUS": "RJS_ToTransfer",
        "ARCHIVE_FILE_ID": archive_file_id,
        "SIZE_IN_BYTES": size_in_bytes,
        "CREATION_TIME": 500,
        "START_TIME": 500,
        "STORAGE_CLASS": "deadmountgc_sc",
        "VID": vid,
        "MOUNT_POLICY": "deadmountgc_mp",
        "PRIORITY": 1,
        "MIN_RETRIEVE_REQUEST_AGE": 0,
        "COPY_NB": copy_nb,
        "FSEQ": 10,
        "BLOCK_ID": 100,
        "MOUNT_ID": mount_id,
        "IS_REPORTING": False,
    }
    if is_repack:
        values["REPACK_REQUEST_ID"] = repack_request_id
        if rearchive_copy_nbs is not None:
            values["REPACK_REARCHIVE_COPY_NBS"] = rearchive_copy_nbs
        if rearchive_tape_pools is not None:
            values["REPACK_REARCHIVE_TAPE_POOLS"] = rearchive_tape_pools
    table = f"{'REPACK_' if is_repack else ''}RETRIEVE_{stage}_QUEUE"
    return scheduler_postgres.insert_row(table, values)


def seed_repack_tracking(scheduler_postgres: SchedulerPostgresHost, source_vid: str) -> str:
    """Insert the REPACK_REQUEST_TRACKING row the repack queue tables reference, and return its id.

    A delete of this row cascades to every repack queue row that references it.
    """
    return scheduler_postgres.insert_row(
        "REPACK_REQUEST_TRACKING",
        {"VID": source_vid, "STATUS": "RRS_Running"},
        returning="REPACK_REQUEST_ID",
    )


def seed_stale_heartbeat(scheduler_postgres: SchedulerPostgresHost, mount_id: int, queue_type: str) -> None:
    """Make the given mount a dead-mount candidate: a heartbeat older than any age limit.

    Call this AFTER the job rows of the mount. A cleanup pass retires the heartbeat as soon as it
    finds zero jobs for the mount, so a heartbeat that exists first can go away in the gap, and
    the routine never sees the rows seeded after it.
    """
    scheduler_postgres.insert_row(
        "MOUNT_QUEUE_LAST_FETCH",
        {"MOUNT_ID": mount_id, "LAST_UPDATE_TIME": 1, "QUEUE_TYPE": queue_type},
        returning=None,
        on_conflict_do_nothing=True,
    )
