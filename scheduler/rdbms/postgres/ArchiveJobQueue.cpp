/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/postgres/ArchiveJobQueue.hpp"

#include "common/utils/utils.hpp"
#include "rdbms/wrapper/PostgresColumn.hpp"
#include "rdbms/wrapper/PostgresStmt.hpp"
#include "scheduler/rdbms/ArchiveMount.hpp"

#include <set>
#include <utility>

namespace cta::schedulerdb::postgres {

namespace {

// Locks each (REPACK_REQUEST_ID, ARCHIVE_FILE_ID) group in full, in one round trip. The order is
// always the same, so two settlements of the same group run one after the other. These are row
// locks, not advisory locks: a batch can touch hundreds of files and would use all of
// max_locks_per_transaction.
void lockRepackGroupRows(Transaction& txn, const std::set<std::pair<uint64_t, uint64_t>>& groupKeys) {
  if (groupKeys.empty()) {
    return;
  }
  std::string pairs;
  for (size_t i = 0; i < groupKeys.size(); ++i) {
    if (i > 0) {
      pairs += ",";
    }
    const std::string s = std::to_string(i);
    pairs += "(:R" + s + "::BIGINT, :F" + s + "::BIGINT)";
  }
  std::string sql = "SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                    "WHERE (REPACK_REQUEST_ID, ARCHIVE_FILE_ID) IN ("
                    + pairs
                    + ") "
                      "ORDER BY REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID FOR UPDATE";
  auto stmt = txn.getConn().createStmt(sql);
  size_t i = 0;
  for (const auto& [repackRequestId, archiveFileId] : groupKeys) {
    const std::string s = std::to_string(i);
    stmt.bindUint64(":R" + s, repackRequestId);
    stmt.bindUint64(":F" + s, archiveFileId);
    ++i;
  }
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbLock);
  auto rset = stmt.executeQuery();
  while (rset.next()) {
    // Locking happens in the query. This only drains the result set.
  }
}

// Locks each ARCHIVE_REQUEST_ID group whole, in one round trip and always in the same order, so
// concurrent settlements of overlapping groups serialise instead of deadlocking.
void lockArchiveRequestGroupRows(Transaction& txn, const std::set<uint64_t>& requestIds) {
  if (requestIds.empty()) {
    return;
  }
  std::string ids;
  for (size_t i = 0; i < requestIds.size(); ++i) {
    if (i > 0) {
      ids += ",";
    }
    ids += ":R" + std::to_string(i);
  }
  std::string sql = "SELECT JOB_ID FROM ARCHIVE_ACTIVE_QUEUE "
                    "WHERE ARCHIVE_REQUEST_ID IN ("
                    + ids
                    + ") "
                      "ORDER BY ARCHIVE_REQUEST_ID, JOB_ID FOR UPDATE";
  auto stmt = txn.getConn().createStmt(sql);
  size_t i = 0;
  for (const auto& requestId : requestIds) {
    stmt.bindUint64(":R" + std::to_string(i), requestId);
    ++i;
  }
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbLock);
  auto rset = stmt.executeQuery();
  while (rset.next()) {
    // Locking happens in the query. This only drains the result set.
  }
}

}  // namespace

void ArchiveJobQueueRow::lockOrphanArchiveGroupsForRescue(Transaction& txn, const std::vector<std::string>& jobIDs) {
  if (jobIDs.empty()) {
    return;
  }
  std::string ids;
  for (const auto& piece : jobIDs) {
    if (!ids.empty()) {
      ids += ",";
    }
    ids += piece;  // decimal JOB_ID strings, generated from uint64, so safe to inline
  }
  // Lock every row of every ARCHIVE_REQUEST_ID group these JOB_IDs touch, in the same
  // (ARCHIVE_REQUEST_ID, JOB_ID) order lockArchiveRequestGroupRows() uses.
  std::string sql = "SELECT JOB_ID FROM ARCHIVE_ACTIVE_QUEUE "
                    "WHERE ARCHIVE_REQUEST_ID IN ("
                    "SELECT ARCHIVE_REQUEST_ID FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID IN ("
                    + ids
                    + ")) "
                      "ORDER BY ARCHIVE_REQUEST_ID, JOB_ID FOR UPDATE";
  auto stmt = txn.getConn().createStmt(sql);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbLock);
  auto rset = stmt.executeQuery();
  while (rset.next()) {
    // The locks are taken by the query itself. This loop only consumes the result set.
  }
}

void ArchiveJobQueueRow::lockOrphanRepackGroupsForRescue(Transaction& txn, const std::vector<std::string>& jobIDs) {
  if (jobIDs.empty()) {
    return;
  }
  std::string ids;
  for (const auto& piece : jobIDs) {
    if (!ids.empty()) {
      ids += ",";
    }
    ids += piece;  // decimal JOB_ID strings, generated from uint64, so safe to inline
  }
  // Lock every row of every (REPACK_REQUEST_ID, ARCHIVE_FILE_ID) group these JOB_IDs touch, in the
  // same order lockRepackGroupRows() uses.
  std::string sql = "SELECT JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                    "WHERE (REPACK_REQUEST_ID, ARCHIVE_FILE_ID) IN ("
                    "SELECT REPACK_REQUEST_ID, ARCHIVE_FILE_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                    "WHERE JOB_ID IN ("
                    + ids
                    + ")) "
                      "ORDER BY REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID FOR UPDATE";
  auto stmt = txn.getConn().createStmt(sql);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbLock);
  auto rset = stmt.executeQuery();
  while (rset.next()) {
    // The locks are taken by the query itself. This loop only consumes the result set.
  }
}

rdbms::Rset ArchiveJobQueueRow::moveJobsToDbActiveQueue(Transaction& txn,
                                                        ArchiveJobStatus newStatus,
                                                        const SchedulerDatabase::ArchiveMount::MountInfo& mountInfo,
                                                        uint64_t maxBytesRequested,
                                                        uint64_t limit,
                                                        bool isRepack) {
  /* using write row lock FOR UPDATE for the select statement
   * since it is the same lock used for UPDATE
   * we first apply the LIMIT on the selection to limit
   * the number of rows and only after calculate the
   * running cumulative sum of bytes in the consequent step */
  std::string prefix = isRepack ? "REPACK_" : "";
  std::string sql = R"SQL(
    WITH SET_SELECTION AS (
      SELECT JOB_ID, ARCHIVE_FILE_ID, PRIORITY, SIZE_IN_BYTES
      FROM
    )SQL";
  sql += prefix + "ARCHIVE_PENDING_QUEUE ";
  sql += R"SQL(
      WHERE TAPE_POOL = :TAPE_POOL
      AND STATUS = :STATUS
      AND ( MOUNT_ID IS NULL OR MOUNT_ID = :SAME_MOUNT_ID )
      ORDER BY PRIORITY DESC, ARCHIVE_FILE_ID
      LIMIT :LIMIT
      FOR UPDATE SKIP LOCKED
    ),
    SELECTION_WITH_CUMULATIVE_SUMS AS (
      SELECT JOB_ID FROM (
        SELECT JOB_ID, SUM(SIZE_IN_BYTES) OVER (ORDER BY PRIORITY DESC, JOB_ID) AS CUMULATIVE_SIZE
          FROM SET_SELECTION ) s
      WHERE s.CUMULATIVE_SIZE <= :BYTES_REQUESTED
    ),
    MOVED_ROWS AS (
        DELETE FROM
      )SQL";
  sql += prefix + "ARCHIVE_PENDING_QUEUE ";
  sql += R"SQL( AIQ
        USING SELECTION_WITH_CUMULATIVE_SUMS CSEL
        WHERE AIQ.JOB_ID = CSEL.JOB_ID
        RETURNING AIQ.*
    )
    INSERT INTO
    )SQL";
  sql += prefix + "ARCHIVE_ACTIVE_QUEUE (";
  if (isRepack) {
    sql += " REPACK_REQUEST_ID,";
  }
  sql += R"SQL(
        JOB_ID,
        ARCHIVE_REQUEST_ID,
        REQUEST_JOB_COUNT,
        STATUS,
        TAPE_POOL,
        MOUNT_POLICY,
        PRIORITY,
        MIN_ARCHIVE_REQUEST_AGE,
        ARCHIVE_FILE_ID,
        SIZE_IN_BYTES,
        COPY_NB,
        START_TIME,
        CHECKSUMBLOB,
        CREATION_TIME,
        DISK_INSTANCE,
        DISK_FILE_ID,
        DISK_FILE_OWNER_UID,
        DISK_FILE_GID,
        DISK_FILE_PATH,
        ARCHIVE_REPORT_URL,
        ARCHIVE_ERROR_REPORT_URL,
        REQUESTER_NAME,
        REQUESTER_GROUP,
        SRC_URL,
        STORAGE_CLASS,
        RETRIES_WITHIN_MOUNT,
        MAX_RETRIES_WITHIN_MOUNT,
        TOTAL_RETRIES,
        LAST_MOUNT_WITH_FAILURE,
        MAX_TOTAL_RETRIES,
        TOTAL_REPORT_RETRIES,
        MAX_REPORT_RETRIES,
        MOUNT_ID,
        VID,
        DRIVE,
        HOST,
        MOUNT_TYPE,
        LOGICAL_LIBRARY)
            SELECT
  )SQL";
  if (isRepack) {
    sql += " M.REPACK_REQUEST_ID,";
  }
  sql += R"SQL( M.JOB_ID,
                M.ARCHIVE_REQUEST_ID,
                M.REQUEST_JOB_COUNT,
                M.STATUS,
                M.TAPE_POOL,
                M.MOUNT_POLICY,
                M.PRIORITY,
                M.MIN_ARCHIVE_REQUEST_AGE,
                M.ARCHIVE_FILE_ID,
                M.SIZE_IN_BYTES,
                M.COPY_NB,
                M.START_TIME,
                M.CHECKSUMBLOB,
                M.CREATION_TIME,
                M.DISK_INSTANCE,
                M.DISK_FILE_ID,
                M.DISK_FILE_OWNER_UID,
                M.DISK_FILE_GID,
                M.DISK_FILE_PATH,
                M.ARCHIVE_REPORT_URL,
                M.ARCHIVE_ERROR_REPORT_URL,
                M.REQUESTER_NAME,
                M.REQUESTER_GROUP,
                M.SRC_URL,
                M.STORAGE_CLASS,
                M.RETRIES_WITHIN_MOUNT,
                M.MAX_RETRIES_WITHIN_MOUNT,
                M.TOTAL_RETRIES,
                M.LAST_MOUNT_WITH_FAILURE,
                M.MAX_TOTAL_RETRIES,
                M.TOTAL_REPORT_RETRIES,
                M.MAX_REPORT_RETRIES,
                :MOUNT_ID AS MOUNT_ID,
                :VID AS VID,
                :DRIVE AS DRIVE,
                :HOST AS HOST,
                :MOUNT_TYPE AS MOUNT_TYPE,
                :LOGICAL_LIBRARY AS LOGICAL_LIBRARY
            FROM MOVED_ROWS M
    RETURNING *;
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":TAPE_POOL", mountInfo.tapePool);
  stmt.bindString(":STATUS", to_string(newStatus));
  stmt.bindUint32(":LIMIT", limit);
  stmt.bindUint64(":MOUNT_ID", mountInfo.mountId);
  stmt.bindUint64(":SAME_MOUNT_ID", mountInfo.mountId);
  stmt.bindString(":VID", mountInfo.vid);
  stmt.bindString(":DRIVE", mountInfo.drive);
  stmt.bindString(":HOST", mountInfo.host);
  stmt.bindString(":MOUNT_TYPE", cta::common::dataStructures::toString(mountInfo.mountType));
  stmt.bindString(":LOGICAL_LIBRARY", mountInfo.logicalLibrary);
  stmt.bindUint64(":BYTES_REQUESTED", maxBytesRequested);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbMoveArchiveToActive);
  auto result = stmt.executeQuery();
  return result;
}

// The SQL copies FAILURE_LOG and does not concatenate it. The bound value already holds the
// stored log and the new entry, because updateJobRowFailureLog() appends to the field that this
// column filled. A second concatenation would store the old part twice.
uint64_t ArchiveJobQueueRow::failTransferBatchRequeue(Transaction& txn,
                                                      const std::vector<ArchiveJobQueueRow*>& jobs,
                                                      bool isRepack) {
  if (jobs.empty()) {
    return 0;
  }
  const std::string repack_prefix = isRepack ? "REPACK_" : "";
  const std::string pending_status = isRepack ? to_string(ArchiveJobStatus::AJS_ToTransferForRepack) :
                                                to_string(ArchiveJobStatus::AJS_ToTransferForUser);

  std::string values_rows;
  for (size_t i = 0; i < jobs.size(); ++i) {
    if (i > 0) {
      values_rows += ",\n    ";
    }
    const std::string s = std::to_string(i);
    values_rows += "(:JID" + s + "::BIGINT, :TR" + s + "::SMALLINT, :RWM" + s + "::SMALLINT, :LMF" + s + "::BIGINT, :FL"
                   + s + "::TEXT, :KM" + s + "::BOOL)";
  }

  // Pre-lock the batch's rows in the canonical order. The DELETE below locks in plan order, which
  // can deadlock (40P01) against the other canonical-order lockers of this table. Repack
  // cancellation keeps no such order. See cancelRepack().
  if (jobs.size() > 1) {
    std::string ids;
    for (const auto* row : jobs) {
      if (!ids.empty()) {
        ids += ",";
      }
      ids += std::to_string(row->jobId);  // decimal, generated from uint64 - safe to inline
    }
    const std::string lockSql =
      "SELECT JOB_ID FROM " + repack_prefix + "ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID IN (" + ids + ") ORDER BY "
      + (isRepack ? "REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID" : "ARCHIVE_REQUEST_ID, JOB_ID") + " FOR UPDATE";
    auto lockStmt = txn.getConn().createStmt(lockSql);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbLock);
    auto lockRset = lockStmt.executeQuery();
    while (lockRset.next()) {
      // Locking happens in the query. This only drains the result set.
    }
  }

  std::string sql = R"SQL(
  WITH per_job(job_id, total_retries, retries_within_mount, last_mount, failure_log, keep_mount) AS (
    VALUES )SQL";
  sql += values_rows;
  sql += R"SQL(
  ),
  moved AS (
    DELETE FROM )SQL";
  // The DELETE also tests STATUS. A sibling in the same batch, or another mount, can settle the
  // whole ARCHIVE_REQUEST_ID first. A DELETE on JOB_ID alone would then requeue a settled row
  // (docs: pgsched failure-handling.md, "Who fails together").
  sql += repack_prefix + R"SQL(ARCHIVE_ACTIVE_QUEUE
    WHERE JOB_ID IN (SELECT job_id FROM per_job) AND STATUS = :ACTIVE_STATUS::ARCHIVE_JOB_STATUS
    RETURNING *
  ),
  updated_last_fetch AS (
    INSERT INTO MOUNT_QUEUE_LAST_FETCH (MOUNT_ID, LAST_UPDATE_TIME, QUEUE_TYPE)
      SELECT DISTINCT m.MOUNT_ID,
        EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT,
        :QUEUE_TYPE
      FROM moved m
      JOIN per_job d ON m.JOB_ID = d.job_id
      WHERE m.MOUNT_ID IS NOT NULL AND d.keep_mount
    ON CONFLICT (MOUNT_ID, QUEUE_TYPE) DO UPDATE SET
      LAST_UPDATE_TIME = EXCLUDED.LAST_UPDATE_TIME
      WHERE MOUNT_QUEUE_LAST_FETCH.LAST_UPDATE_TIME < EXCLUDED.LAST_UPDATE_TIME - 5
  )
  INSERT INTO )SQL";
  sql += repack_prefix + "ARCHIVE_PENDING_QUEUE (";
  if (isRepack) {
    sql += "\n  REPACK_REQUEST_ID,";
  }
  sql += R"SQL(
  JOB_ID, ARCHIVE_REQUEST_ID, REQUEST_JOB_COUNT, TAPE_POOL, MOUNT_POLICY, PRIORITY,
  MIN_ARCHIVE_REQUEST_AGE, ARCHIVE_FILE_ID, SIZE_IN_BYTES, COPY_NB, START_TIME,
  CHECKSUMBLOB, CREATION_TIME, DISK_INSTANCE, DISK_FILE_ID, DISK_FILE_OWNER_UID,
  DISK_FILE_GID, DISK_FILE_PATH, ARCHIVE_REPORT_URL, ARCHIVE_ERROR_REPORT_URL,
  REQUESTER_NAME, REQUESTER_GROUP, SRC_URL, STORAGE_CLASS,
  MAX_RETRIES_WITHIN_MOUNT, MAX_TOTAL_RETRIES, TOTAL_REPORT_RETRIES, MAX_REPORT_RETRIES,
  VID, DRIVE, HOST, MOUNT_TYPE, LOGICAL_LIBRARY,
  STATUS, TOTAL_RETRIES, RETRIES_WITHIN_MOUNT, LAST_MOUNT_WITH_FAILURE, FAILURE_LOG, MOUNT_ID
  )
  SELECT )SQL";
  if (isRepack) {
    sql += "\n  m.REPACK_REQUEST_ID,";
  }
  sql += R"SQL(
  m.JOB_ID, m.ARCHIVE_REQUEST_ID, m.REQUEST_JOB_COUNT, m.TAPE_POOL, m.MOUNT_POLICY, m.PRIORITY,
  m.MIN_ARCHIVE_REQUEST_AGE, m.ARCHIVE_FILE_ID, m.SIZE_IN_BYTES, m.COPY_NB, m.START_TIME,
  m.CHECKSUMBLOB, m.CREATION_TIME, m.DISK_INSTANCE, m.DISK_FILE_ID, m.DISK_FILE_OWNER_UID,
  m.DISK_FILE_GID, m.DISK_FILE_PATH, m.ARCHIVE_REPORT_URL, m.ARCHIVE_ERROR_REPORT_URL,
  m.REQUESTER_NAME, m.REQUESTER_GROUP, m.SRC_URL, m.STORAGE_CLASS,
  m.MAX_RETRIES_WITHIN_MOUNT, m.MAX_TOTAL_RETRIES, m.TOTAL_REPORT_RETRIES, m.MAX_REPORT_RETRIES,
  m.VID, m.DRIVE, m.HOST, m.MOUNT_TYPE, m.LOGICAL_LIBRARY,
  :PENDING_STATUS::ARCHIVE_JOB_STATUS AS STATUS,
  d.total_retries, d.retries_within_mount, d.last_mount,
  d.failure_log AS FAILURE_LOG,
  CASE WHEN d.keep_mount THEN m.MOUNT_ID ELSE NULL END AS MOUNT_ID
  FROM moved m
  JOIN per_job d ON m.JOB_ID = d.job_id
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":QUEUE_TYPE", isRepack ? "REPACK_ARCHIVE_PENDING" : "ARCHIVE_PENDING");
  stmt.bindString(":PENDING_STATUS", pending_status);
  // Same value as :PENDING_STATUS: the requeue moves the row between tables and leaves its status
  // alone. It needs its own name because the statement parser rejects a repeated :name.
  stmt.bindString(":ACTIVE_STATUS", pending_status);

  for (size_t i = 0; i < jobs.size(); ++i) {
    const auto* row = jobs[i];
    const std::string s = std::to_string(i);
    // Stay on the same mount while the within-mount budget lasts. A row left pinned to a mount
    // that dies is released by ArchiveInactiveMountPendingQueueRoutine.
    const bool keepMountId = keepsMountOnRequeue(*row);
    // Set the counter to 0 here, not on the row. keepMountId comes from the row value, and
    // updateRetryCounts() resets that value only for a different mount id.
    const uint32_t retriesWithinMount = keepMountId ? row->retriesWithinMount : 0;
    stmt.bindUint64(":JID" + s, row->jobId);
    stmt.bindUint32(":TR" + s, row->totalRetries);
    stmt.bindUint32(":RWM" + s, retriesWithinMount);
    stmt.bindUint64(":LMF" + s, row->lastMountWithFailure);
    stmt.bindString(":FL" + s, row->failureLogs.value_or(""));
    stmt.bindBool(":KM" + s, keepMountId);
  }

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbMoveArchiveBackToPending);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

// The SQL assigns FAILURE_LOG and does not concatenate it. The bound value already holds the
// stored log and the new entry, because updateJobRowFailureLog() appends to the field that this
// column filled. A second concatenation would store the old part twice.
// The sibling count uses DISTINCT. One batch can hold two copies of the same request, and the
// join would count each copy twice.
uint64_t ArchiveJobQueueRow::failTransferBatchExceedRetries(Transaction& txn,
                                                            const std::vector<ArchiveJobQueueRow*>& jobs,
                                                            bool isRepack) {
  if (jobs.empty()) {
    return 0;
  }
  const std::string repack_prefix = isRepack ? "REPACK_" : "";
  const ArchiveJobStatus newStatus =
    isRepack ? ArchiveJobStatus::AJS_ToReportToRepackForFailure : ArchiveJobStatus::AJS_ToReportToUserForFailure;

  // A user request fails as a whole, by ARCHIVE_REQUEST_ID. This also settles a sibling that
  // still writes to tape, which is safe, because no user-side deletion waits for the group. The
  // copies become terminal only when all REQUEST_JOB_COUNT rows are in this table. Before that
  // they park at AJS_WaitReplicasBeforeReportingFailureToDisk. A repack copy settles alone,
  // because the deletion of its buffer file does wait for the group (docs: pgsched
  // failure-handling.md, "Who fails together"). Both branches lock in the canonical order, as
  // every multi-row writer of this table does.
  if (!isRepack) {
    std::set<uint64_t> requestIds;
    for (const auto* row : jobs) {
      if (row->reqJobCount > 1) {
        requestIds.insert(row->reqId);
      }
    }
    if (!requestIds.empty()) {
      lockArchiveRequestGroupRows(txn, requestIds);
    }
  } else {
    // Lock the batch's groups in the canonical order. The UPDATE below locks in VALUES order,
    // which can deadlock (40P01) against the settlement and rescue lockers. Lock every row, not
    // only the multi-copy ones: the order applies per table, not per group. Repack cancellation
    // keeps no such order. See cancelRepack().
    std::set<std::pair<uint64_t, uint64_t>> groupKeys;
    for (const auto* row : jobs) {
      groupKeys.emplace(row->repackRequestId, row->archiveFileID);
    }
    lockRepackGroupRows(txn, groupKeys);
  }

  std::string values_rows;
  for (size_t i = 0; i < jobs.size(); ++i) {
    if (i > 0) {
      values_rows += ",\n    ";
    }
    const std::string s = std::to_string(i);
    values_rows += "(:JID" + s + "::BIGINT, :TR" + s + "::SMALLINT, :RWM" + s + "::SMALLINT, :LMF" + s + "::BIGINT, :FL"
                   + s + "::TEXT" + ", :REQID" + s + "::BIGINT, :RJC" + s + "::SMALLINT)";
  }

  std::string sql = R"SQL(
  WITH per_job(job_id, total_retries, retries_within_mount, last_mount, failure_log,
               archive_request_id, req_job_count) AS (
    VALUES )SQL";
  sql += values_rows;
  sql += R"SQL(
  ))SQL";
  if (isRepack) {
    // JOB_ID is enough here, with no test on ownership or status. This code runs in the live
    // mount session that owns these rows. Recovery touches a mount only after it is classified
    // dead, which needs a stale heartbeat and no catalogue DRIVE_STATE session. The session id
    // goes away after the report packer stops and the mount is destroyed. A mount that recovery
    // can touch therefore committed its last write.
    sql += R"SQL(
  UPDATE )SQL";
    sql += repack_prefix + R"SQL(ARCHIVE_ACTIVE_QUEUE a
  SET
    STATUS = :STATUS::ARCHIVE_JOB_STATUS,
    TOTAL_RETRIES = d.total_retries,
    RETRIES_WITHIN_MOUNT = d.retries_within_mount,
    LAST_MOUNT_WITH_FAILURE = d.last_mount,
    FAILURE_LOG = d.failure_log,
    LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
  FROM per_job d
  WHERE a.JOB_ID = d.job_id
  )SQL";
  } else {
    sql += R"SQL(
  ,
  sibling_presence AS (
    SELECT d.archive_request_id AS archive_request_id, COUNT(DISTINCT aj.JOB_ID) AS present_count
    FROM per_job d
    JOIN ARCHIVE_ACTIVE_QUEUE aj ON aj.ARCHIVE_REQUEST_ID = d.archive_request_id
    WHERE d.req_job_count > 1
    GROUP BY d.archive_request_id
  )
  UPDATE ARCHIVE_ACTIVE_QUEUE a
  SET
    STATUS = CASE
        WHEN d.req_job_count = 1 THEN :STATUS_TERMINAL_FAILURE::ARCHIVE_JOB_STATUS
        WHEN sp.present_count >= d.req_job_count THEN :STATUS_TERMINAL_FAILURE2::ARCHIVE_JOB_STATUS
        ELSE :STATUS_WAIT_FAILURE::ARCHIVE_JOB_STATUS
    END,
    TOTAL_RETRIES = d.total_retries,
    RETRIES_WITHIN_MOUNT = d.retries_within_mount,
    LAST_MOUNT_WITH_FAILURE = d.last_mount,
    FAILURE_LOG = d.failure_log,
    LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
  FROM per_job d
  LEFT JOIN sibling_presence sp ON sp.archive_request_id = d.archive_request_id
  WHERE (d.req_job_count = 1 AND a.JOB_ID = d.job_id)
     OR (d.req_job_count > 1 AND a.ARCHIVE_REQUEST_ID = d.archive_request_id)
  )SQL";
  }

  // :STATUS_TERMINAL_FAILURE and /2 bind the same value: the statement parser rejects a repeated
  // :name, so each textual occurrence needs its own.
  auto stmt = txn.getConn().createStmt(sql);
  if (isRepack) {
    stmt.bindString(":STATUS", to_string(newStatus));
  } else {
    stmt.bindString(":STATUS_TERMINAL_FAILURE", to_string(newStatus));
    stmt.bindString(":STATUS_TERMINAL_FAILURE2", to_string(newStatus));
    stmt.bindString(":STATUS_WAIT_FAILURE", to_string(ArchiveJobStatus::AJS_WaitReplicasBeforeReportingFailureToDisk));
  }

  for (size_t i = 0; i < jobs.size(); ++i) {
    const auto* row = jobs[i];
    const std::string s = std::to_string(i);
    stmt.bindUint64(":JID" + s, row->jobId);
    stmt.bindUint32(":TR" + s, row->totalRetries);
    stmt.bindUint32(":RWM" + s, row->retriesWithinMount);
    stmt.bindUint64(":LMF" + s, row->lastMountWithFailure);
    stmt.bindString(":FL" + s, row->failureLogs.value_or(""));
    stmt.bindUint64(":REQID" + s, row->reqId);
    stmt.bindUint32(":RJC" + s, row->reqJobCount);
  }

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateArchive);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

uint64_t ArchiveJobQueueRow::failReportBatchRequeue(Transaction& txn,
                                                    const std::vector<ArchiveJobQueueRow*>& jobs,
                                                    bool isRepack) {
  if (jobs.empty()) {
    return 0;
  }
  const std::string repack_prefix = isRepack ? "REPACK_" : "";

  std::string values_rows;
  for (size_t i = 0; i < jobs.size(); ++i) {
    if (i > 0) {
      values_rows += ",\n    ";
    }
    const std::string s = std::to_string(i);
    values_rows += "(:JID" + s + "::BIGINT, :TRR" + s + "::SMALLINT, :RFL" + s + "::TEXT)";
  }

  // Pre-lock the batch's rows in the canonical order. The UPDATE below locks in VALUES order,
  // which can deadlock (40P01) against the other canonical-order lockers of this table. This
  // batch's own rows are enough: their order is the same one everybody else follows.
  if (jobs.size() > 1) {
    std::string ids;
    for (const auto* row : jobs) {
      if (!ids.empty()) {
        ids += ",";
      }
      ids += std::to_string(row->jobId);  // decimal, generated from uint64 - safe to inline
    }
    const std::string lockSql =
      "SELECT JOB_ID FROM " + repack_prefix + "ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID IN (" + ids + ") ORDER BY "
      + (isRepack ? "REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID" : "ARCHIVE_REQUEST_ID, JOB_ID") + " FOR UPDATE";
    auto lockStmt = txn.getConn().createStmt(lockSql);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbLock);
    auto lockRset = lockStmt.executeQuery();
    while (lockRset.next()) {
      // Locking happens in the query. This only drains the result set.
    }
  }

  // Only IS_REPORTING changes, so the flagging loop selects the row again. STATUS keeps its
  // value. After an EOS retry it is already a ToReport status. After a bookkeeping failure
  // (ArchiveMount::failReportBatch()) it remains AJS_ToTransferFor*, which the reporter does not
  // select. The row then waits for the dead-mount rescue, which writes the completion to the
  // catalogue again.
  std::string sql = R"SQL(
  WITH per_job(job_id, total_report_retries, report_failure_log) AS (
    VALUES )SQL";
  sql += values_rows;
  sql += R"SQL(
  )
  UPDATE )SQL";
  sql += repack_prefix + R"SQL(ARCHIVE_ACTIVE_QUEUE a SET
    IS_REPORTING = FALSE,
    TOTAL_REPORT_RETRIES = d.total_report_retries,
    REPORT_FAILURE_LOG = d.report_failure_log,
    LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
  FROM per_job d
  WHERE a.JOB_ID = d.job_id
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  for (size_t i = 0; i < jobs.size(); ++i) {
    const auto* row = jobs[i];
    const std::string s = std::to_string(i);
    stmt.bindUint64(":JID" + s, row->jobId);
    stmt.bindUint32(":TRR" + s, row->totalReportRetries);
    stmt.bindString(":RFL" + s, row->reportFailureLogs.value_or(""));
  }

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbFailReportBatchArchive);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

// The sibling count is DISTINCT, for the same reason as failTransferBatchExceedRetries().
uint64_t ArchiveJobQueueRow::failReportBatchExceedRetries(Transaction& txn,
                                                          const std::vector<ArchiveJobQueueRow*>& jobs,
                                                          bool isRepack) {
  if (jobs.empty()) {
    return 0;
  }

  // A user request settles as a whole, by ARCHIVE_REQUEST_ID. Repack is keyed on JOB_ID alone,
  // its grouping being updateRepackJobSuccess()'s job. A repack row can carry req_job_count > 1,
  // so the repack branch must not reuse the user branch's test on it. Both branches bind the same
  // VALUES shape, and only the user branch reads the last two columns.
  std::string values_rows;
  for (size_t i = 0; i < jobs.size(); ++i) {
    if (i > 0) {
      values_rows += ",\n    ";
    }
    const std::string s = std::to_string(i);
    values_rows += "(:JID" + s + "::BIGINT, :TRR" + s + "::SMALLINT, :RFL" + s + "::TEXT, :REQID" + s + "::BIGINT, :RJC"
                   + s + "::SMALLINT)";
  }

  if (isRepack) {
    // For repack, the end of the report retries means that the bookkeeping write of a
    // successful transfer failed again and again. STATUS is therefore left to
    // updateRepackJobSuccess(), the only function that knows if the group is complete. The
    // deletion of the buffer file waits for that (docs: pgsched failure-handling.md, "Who fails
    // together"). The group lock comes before the UPDATE, to keep the canonical lock order. A
    // second lock on the same rows in one transaction has no cost.
    std::set<std::pair<uint64_t, uint64_t>> groupKeys;
    for (const auto* row : jobs) {
      groupKeys.emplace(row->repackRequestId, row->archiveFileID);
    }
    lockRepackGroupRows(txn, groupKeys);

    std::string sql = R"SQL(
    WITH per_job(job_id, total_report_retries, report_failure_log,
                 archive_request_id, req_job_count) AS (
      VALUES )SQL";
    sql += values_rows;
    sql += R"SQL(
    )
    UPDATE REPACK_ARCHIVE_ACTIVE_QUEUE a SET
      TOTAL_REPORT_RETRIES = d.total_report_retries,
      IS_REPORTING = FALSE,
      REPORT_FAILURE_LOG = d.report_failure_log,
      LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
    FROM per_job d
    WHERE a.JOB_ID = d.job_id
    )SQL";

    auto stmt = txn.getConn().createStmt(sql);
    for (size_t i = 0; i < jobs.size(); ++i) {
      const auto* row = jobs[i];
      const std::string s = std::to_string(i);
      stmt.bindUint64(":JID" + s, row->jobId);
      stmt.bindUint32(":TRR" + s, row->totalReportRetries);
      stmt.bindString(":RFL" + s, row->reportFailureLogs.value_or(""));
      stmt.bindUint64(":REQID" + s, row->reqId);
      stmt.bindUint32(":RJC" + s, row->reqJobCount);
    }
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbFailReportBatchArchive);
    stmt.executeNonQuery();

    std::vector<std::string> jobIds;
    jobIds.reserve(jobs.size());
    for (const auto* row : jobs) {
      jobIds.push_back(std::to_string(row->jobId));
    }
    return ArchiveJobQueueRow::updateRepackJobSuccess(txn, jobIds);
  }

  // User terminal failure. Lock every request group of the batch in the canonical order,
  // single-copy groups included. The UPDATE below covers whole ARCHIVE_REQUEST_IDs and locks in
  // plan order, which can deadlock (40P01) against the other lockers of this table.
  std::set<uint64_t> requestIds;
  for (const auto* row : jobs) {
    requestIds.insert(row->reqId);
  }
  lockArchiveRequestGroupRows(txn, requestIds);

  // Two statements. A chained UPDATE...RETURNING -> DELETE does not delete a row that the same
  // statement updated (TM_SelfModified). Such a row stays in the active queue.
  // Statement 1 covers the whole ARCHIVE_REQUEST_ID. As in failTransferBatchExceedRetries(),
  // a row becomes terminal only when the table holds all REQUEST_JOB_COUNT siblings. If one
  // sibling is not there, the row parks.
  // A row that already has a ToReport status never parks. For that caller, a sibling that is
  // not in the table was reported and deleted. Such a row would wait forever.
  // The sibling count uses DISTINCT. One batch can hold two copies of the same request, and
  // the join would count each copy twice.
  std::string sql = R"SQL(
  WITH per_job(job_id, total_report_retries, report_failure_log,
               archive_request_id, req_job_count) AS (
    VALUES )SQL";
  sql += values_rows;
  sql += R"SQL(
  ),
  sibling_presence AS (
    SELECT d.archive_request_id AS archive_request_id, COUNT(DISTINCT aj.JOB_ID) AS present_count
    FROM per_job d
    JOIN ARCHIVE_ACTIVE_QUEUE aj ON aj.ARCHIVE_REQUEST_ID = d.archive_request_id
    WHERE d.req_job_count > 1
    GROUP BY d.archive_request_id
  )
  UPDATE ARCHIVE_ACTIVE_QUEUE a SET
    STATUS = CASE
        WHEN d.req_job_count = 1 THEN :STATUS_TERMINAL_FAILURE::ARCHIVE_JOB_STATUS
        WHEN a.STATUS = ANY(ARRAY[:STATUS_ALREADY_DECIDED_SUCCESS, :STATUS_ALREADY_DECIDED_FAILURE]
                            ::ARCHIVE_JOB_STATUS[])
          THEN :STATUS_TERMINAL_FAILURE3::ARCHIVE_JOB_STATUS
        WHEN sp.present_count >= d.req_job_count THEN :STATUS_TERMINAL_FAILURE2::ARCHIVE_JOB_STATUS
        ELSE :STATUS_WAIT_FAILURE::ARCHIVE_JOB_STATUS
    END,
    TOTAL_REPORT_RETRIES = d.total_report_retries,
    IS_REPORTING = FALSE,
    REPORT_FAILURE_LOG = d.report_failure_log,
    LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
  FROM per_job d
  LEFT JOIN sibling_presence sp ON sp.archive_request_id = d.archive_request_id
  WHERE (d.req_job_count = 1 AND a.JOB_ID = d.job_id)
     OR (d.req_job_count > 1 AND a.ARCHIVE_REQUEST_ID = d.archive_request_id)
  RETURNING a.JOB_ID, a.STATUS
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  // Three names bind the same ReadyForDeletion value: the statement parser rejects a repeated
  // :name, so each textual occurrence needs its own.
  stmt.bindString(":STATUS_TERMINAL_FAILURE", to_string(ArchiveJobStatus::ReadyForDeletion));
  stmt.bindString(":STATUS_TERMINAL_FAILURE2", to_string(ArchiveJobStatus::ReadyForDeletion));
  stmt.bindString(":STATUS_TERMINAL_FAILURE3", to_string(ArchiveJobStatus::ReadyForDeletion));
  stmt.bindString(":STATUS_ALREADY_DECIDED_SUCCESS", to_string(ArchiveJobStatus::AJS_ToReportToUserForSuccess));
  stmt.bindString(":STATUS_ALREADY_DECIDED_FAILURE", to_string(ArchiveJobStatus::AJS_ToReportToUserForFailure));
  stmt.bindString(":STATUS_WAIT_FAILURE", to_string(ArchiveJobStatus::AJS_WaitReplicasBeforeReportingFailureToDisk));
  for (size_t i = 0; i < jobs.size(); ++i) {
    const auto* row = jobs[i];
    const std::string s = std::to_string(i);
    stmt.bindUint64(":JID" + s, row->jobId);
    stmt.bindUint32(":TRR" + s, row->totalReportRetries);
    stmt.bindString(":RFL" + s, row->reportFailureLogs.value_or(""));
    stmt.bindUint64(":REQID" + s, row->reqId);
    stmt.bindUint32(":RJC" + s, row->reqJobCount);
  }

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbFailReportBatchArchive);
  // Only the rows that reached ReadyForDeletion continue to statement 2. A row parked at
  // AJS_WaitReplicasBeforeReportingFailureToDisk stays in ARCHIVE_ACTIVE_QUEUE until the last
  // copy of its group settles. The database supplies these JOB_IDs, so the statement can embed
  // them. The Rset has its own scope, because the connection runs single-row queries: every
  // other statement on it throws until this result is complete or released.
  std::string settledJobIds;
  uint64_t touchedRows = 0;
  {
    auto rset = stmt.executeQuery();
    while (rset.next()) {
      ++touchedRows;
      if (rset.columnString("STATUS") != to_string(ArchiveJobStatus::ReadyForDeletion)) {
        continue;
      }
      if (!settledJobIds.empty()) {
        settledJobIds += ",";
      }
      settledJobIds += std::to_string(rset.columnUint64("JOB_ID"));
    }
  }
  if (settledJobIds.empty()) {
    // No row reached ReadyForDeletion. Either no row matched, because the jobs were cancelled or
    // collected, or every row that the UPDATE touched parks and waits for a sibling.
    txn.setRowCountForTelemetry(touchedRows);
    return 0;
  }

  std::string moveSql = R"SQL(
    WITH MOVED_ROWS AS (
        DELETE FROM ARCHIVE_ACTIVE_QUEUE
        WHERE JOB_ID IN ()SQL";
  moveSql += settledJobIds;
  moveSql += R"SQL()
        RETURNING *
    ) INSERT INTO ARCHIVE_FAILED_QUEUE SELECT * FROM MOVED_ROWS
  )SQL";
  auto moveStmt = txn.getConn().createStmt(moveSql);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbFailReportBatchArchive);
  moveStmt.executeNonQuery();
  auto nrows = moveStmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(touchedRows + nrows);
  return nrows;
}

uint64_t ArchiveJobQueueRow::releaseSameMountRequeues(Transaction& txn,
                                                      const std::string& tapePool,
                                                      uint64_t mountId,
                                                      bool isRepack) {
  const std::string repack_prefix = isRepack ? "REPACK_" : "";
  std::string sql = "UPDATE " + repack_prefix + R"SQL(ARCHIVE_PENDING_QUEUE SET
    MOUNT_ID = NULL
  WHERE TAPE_POOL = :TAPE_POOL AND MOUNT_ID = :MOUNT_ID
  )SQL";
  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":TAPE_POOL", tapePool);
  stmt.bindUint64(":MOUNT_ID", mountId);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateArchive);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

uint64_t ArchiveJobQueueRow::updateMultiCopyJobSuccess(Transaction& txn, const std::vector<std::string>& jobIDs) {
  if (jobIDs.empty()) {
    return 0;
  }
  ArchiveJobStatus newStatus = ArchiveJobStatus::AJS_ToReportToUserForSuccess;
  std::string jobids_sqlpart;
  for (const auto& piece : jobIDs) {
    if (!jobids_sqlpart.empty()) {
      jobids_sqlpart += ",";
    }
    jobids_sqlpart += piece;
  }

  // Before reading completion state: otherwise two mounts finishing the last two copies each read
  // the other as unsettled and both park, stranding the group.
  std::set<uint64_t> requestIds;
  {
    std::string sql =
      "SELECT DISTINCT ARCHIVE_REQUEST_ID FROM ARCHIVE_ACTIVE_QUEUE WHERE JOB_ID IN (" + jobids_sqlpart + ")";
    auto stmt = txn.getConn().createStmt(sql);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectArchiveMulticopy);
    auto rset = stmt.executeQuery();
    while (rset.next()) {
      requestIds.insert(rset.columnUint64NoOpt("ARCHIVE_REQUEST_ID"));
    }
  }
  if (requestIds.empty()) {
    return 0;
  }
  lockArchiveRequestGroupRows(txn, requestIds);

  /* One statement, so the group settles exactly once and the reporter needs no completeness check:
   * siblings at a wait status or terminally failed count toward REQUEST_JOB_COUNT; an incomplete
   * group parks only the target rows, a complete one widens the UPDATE to the whole request.
   *
   * The sibling tally counts DISTINCT: one call's batch can hold two copies of the same request,
   * and each would otherwise join the third sibling again and inflate the count.
   */
  std::string sql = R"SQL(
      WITH target_success_multicopy AS (
        SELECT JOB_ID, ARCHIVE_REQUEST_ID, STATUS, REQUEST_JOB_COUNT
        FROM ARCHIVE_ACTIVE_QUEUE scj
        WHERE scj.JOB_ID IN (
      )SQL";
  sql += jobids_sqlpart;
  sql += R"SQL( )
      ),
      sibling_settlement AS (
        SELECT combined.ARCHIVE_REQUEST_ID,
               COUNT(DISTINCT combined.JOB_ID) AS settled_count,
               MAX(combined.REQUEST_JOB_COUNT) AS expected_count,
               BOOL_OR(combined.STATUS = ANY(ARRAY[:STATUS_COND_REPLICAS_FAILURE, :STATUS_FAILED]
                                             ::ARCHIVE_JOB_STATUS[])) AS any_failed
        FROM (
          SELECT t.JOB_ID, t.ARCHIVE_REQUEST_ID, t.STATUS, t.REQUEST_JOB_COUNT
          FROM target_success_multicopy t

          UNION ALL

          SELECT aj.JOB_ID, aj.ARCHIVE_REQUEST_ID, aj.STATUS, aj.REQUEST_JOB_COUNT
          FROM ARCHIVE_ACTIVE_QUEUE aj
          JOIN target_success_multicopy t USING (ARCHIVE_REQUEST_ID)
          WHERE aj.JOB_ID <> t.JOB_ID
            AND aj.STATUS = ANY(ARRAY[:STATUS_COND_REPLICAS, :STATUS_COND_REPLICAS_FAILURE2, :STATUS_FAILED2]
                                ::ARCHIVE_JOB_STATUS[])
        ) AS combined
        GROUP BY combined.ARCHIVE_REQUEST_ID
      ),
      ready_groups AS (
        SELECT ARCHIVE_REQUEST_ID, any_failed
        FROM sibling_settlement
        WHERE settled_count >= expected_count
      )
      UPDATE ARCHIVE_ACTIVE_QUEUE aj2
      SET STATUS = CASE
          WHEN rg.ARCHIVE_REQUEST_ID IS NOT NULL AND rg.any_failed
            THEN :STATUS_FAILED3::ARCHIVE_JOB_STATUS
          WHEN rg.ARCHIVE_REQUEST_ID IS NOT NULL
            THEN :STATUS_READY_FOR_REPORTING::ARCHIVE_JOB_STATUS
          ELSE :STATUS_WAIT_FOR_ALL_BEFORE_REPORT::ARCHIVE_JOB_STATUS
      END,
      LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
      FROM target_success_multicopy tsm
          LEFT JOIN ready_groups rg
              ON rg.ARCHIVE_REQUEST_ID = tsm.ARCHIVE_REQUEST_ID
      WHERE aj2.ARCHIVE_REQUEST_ID = tsm.ARCHIVE_REQUEST_ID
        AND (aj2.JOB_ID = tsm.JOB_ID OR rg.ARCHIVE_REQUEST_ID IS NOT NULL)
        AND aj2.STATUS <> :STATUS_FAILED4::ARCHIVE_JOB_STATUS
        AND aj2.STATUS <> :STATUS_ALREADY_SUCCESS::ARCHIVE_JOB_STATUS;
  )SQL";
  // Keeps the transition monotonic: a replay of a committed-but-unacked write must not demote an
  // already-settled row back to the wait status. The names repeat because the parser rejects a
  // reused :name, not because the values differ.
  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":STATUS_READY_FOR_REPORTING", to_string(newStatus));
  stmt.bindString(":STATUS_ALREADY_SUCCESS", to_string(newStatus));
  stmt.bindString(":STATUS_COND_REPLICAS", to_string(ArchiveJobStatus::AJS_WaitReplicasBeforeReportingSuccessToDisk));
  stmt.bindString(":STATUS_COND_REPLICAS_FAILURE",
                  to_string(ArchiveJobStatus::AJS_WaitReplicasBeforeReportingFailureToDisk));
  stmt.bindString(":STATUS_COND_REPLICAS_FAILURE2",
                  to_string(ArchiveJobStatus::AJS_WaitReplicasBeforeReportingFailureToDisk));
  stmt.bindString(":STATUS_WAIT_FOR_ALL_BEFORE_REPORT",
                  to_string(ArchiveJobStatus::AJS_WaitReplicasBeforeReportingSuccessToDisk));
  stmt.bindString(":STATUS_FAILED", to_string(ArchiveJobStatus::AJS_ToReportToUserForFailure));
  stmt.bindString(":STATUS_FAILED2", to_string(ArchiveJobStatus::AJS_ToReportToUserForFailure));
  stmt.bindString(":STATUS_FAILED3", to_string(ArchiveJobStatus::AJS_ToReportToUserForFailure));
  stmt.bindString(":STATUS_FAILED4", to_string(ArchiveJobStatus::AJS_ToReportToUserForFailure));
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateArchiveMulticopy);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

uint64_t ArchiveJobQueueRow::updateJobStatus(Transaction& txn,
                                             ArchiveJobStatus newStatus,
                                             const std::vector<std::string>& jobIDs) {
  if (jobIDs.empty()) {
    return 0;
  }
  std::string sqlpart;
  for (const auto& piece : jobIDs) {
    sqlpart += piece + ",";
  }
  if (!sqlpart.empty()) {
    sqlpart.pop_back();
  }
  if (newStatus == ArchiveJobStatus::AJS_Complete || newStatus == ArchiveJobStatus::AJS_Failed
      || newStatus == ArchiveJobStatus::ReadyForDeletion) {
    std::string sql = R"SQL(
        DELETE FROM ARCHIVE_ACTIVE_QUEUE
        WHERE
          JOB_ID IN (
        )SQL";
    sql += sqlpart + std::string(")");
    auto stmt1 = txn.getConn().createStmt(sql);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteArchive);
    stmt1.executeNonQuery();
    auto nrows = stmt1.getNbAffectedRows();
    txn.setRowCountForTelemetry(nrows);
    return nrows;
  }
  std::string sql = "UPDATE ARCHIVE_ACTIVE_QUEUE SET STATUS = :NEWSTATUS1::ARCHIVE_JOB_STATUS, ";
  sql += "        LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT WHERE JOB_ID IN (" + sqlpart + ")";
  auto stmt2 = txn.getConn().createStmt(sql);
  stmt2.bindString(":NEWSTATUS1", to_string(newStatus));
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateArchive);
  stmt2.executeNonQuery();
  auto nrows = stmt2.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
};

uint64_t ArchiveJobQueueRow::updateRepackJobSuccess(Transaction& txn, const std::vector<std::string>& jobIDs) {
  if (jobIDs.empty()) {
    return 0;
  }
  std::string sqlpart;
  for (const auto& piece : jobIDs) {
    if (!sqlpart.empty()) {
      sqlpart += ",";
    }
    sqlpart += piece;
  }
  // Rules of the statements below.
  // - Lock the whole group in sorted order, with lockRepackGroupRows(), before a new statement
  //   reads the state of the group.
  // - Use COUNT(DISTINCT JOB_ID), so that one call with two siblings of one file cannot count
  //   one copy twice.
  // - Do not touch a row that is already at ReadyForDeletion. That group is complete. A write
  //   would undo the result, and would also compete with the maintd routine that can hold the
  //   rows.
  // - The test for a complete group is "at least", and not "exactly". An unexpected extra row
  //   then lets the group finish, and does not block it for ever.
  uint64_t nrows = 0;

  // A single-copy job has no sibling, so it settles at once. A second call is safe. It writes
  // the same STATUS to a row that has it already, or it matches no row. In the second case the
  // row is at ReadyForDeletion or later.
  {
    std::string sql = "UPDATE REPACK_ARCHIVE_ACTIVE_QUEUE SET STATUS = :STATUS::ARCHIVE_JOB_STATUS "
                      "WHERE JOB_ID IN ("
                      + sqlpart + ") AND REQUEST_JOB_COUNT = 1";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindString(":STATUS", to_string(ArchiveJobStatus::ReadyForDeletion));
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackArchiveSuccess);
    stmt.executeNonQuery();
    nrows += stmt.getNbAffectedRows();
  }

  // For multi-copy jobs, find the (REPACK_REQUEST_ID, ARCHIVE_FILE_ID) groups of this call. The
  // query skips a row that is already at ReadyForDeletion. A second call for a complete group
  // has no work, and must not take the lock of that group. The maintd routine that deletes the
  // group can hold those rows.
  std::set<std::pair<uint64_t, uint64_t>> groupKeys;
  {
    std::string sql = "SELECT REPACK_REQUEST_ID, ARCHIVE_FILE_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE "
                      "WHERE JOB_ID IN ("
                      + sqlpart + ") AND REQUEST_JOB_COUNT > 1 AND STATUS <> :STATUS_ALREADY_DONE::ARCHIVE_JOB_STATUS";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindString(":STATUS_ALREADY_DONE", to_string(ArchiveJobStatus::ReadyForDeletion));
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectRepack);
    auto rset = stmt.executeQuery();
    while (rset.next()) {
      groupKeys.emplace(rset.columnUint64NoOpt("REPACK_REQUEST_ID"), rset.columnUint64NoOpt("ARCHIVE_FILE_ID"));
    }
  }
  if (groupKeys.empty()) {
    txn.setRowCountForTelemetry(nrows);
    return nrows;
  }

  // Lock the rows of every group of this call, in one round trip, before the next statement
  // reads the state of a group.
  lockRepackGroupRows(txn, groupKeys);

  std::string sql = R"SQL(
  WITH target_success_multicopy AS (
      SELECT JOB_ID, REPACK_REQUEST_ID, ARCHIVE_FILE_ID, STATUS, REQUEST_JOB_COUNT
      FROM REPACK_ARCHIVE_ACTIVE_QUEUE
      WHERE REQUEST_JOB_COUNT > 1 AND STATUS <> :STATUS_ALREADY_DONE::ARCHIVE_JOB_STATUS AND JOB_ID IN (
  )SQL";
  sql += sqlpart;
  sql += R"SQL( )
  ),
  locked_siblings AS (
    SELECT DISTINCT aj.JOB_ID, aj.REPACK_REQUEST_ID, aj.ARCHIVE_FILE_ID, aj.STATUS, aj.REQUEST_JOB_COUNT
     FROM REPACK_ARCHIVE_ACTIVE_QUEUE aj
     JOIN target_success_multicopy t USING (REPACK_REQUEST_ID, ARCHIVE_FILE_ID)
     WHERE aj.JOB_ID <> t.JOB_ID AND aj.STATUS = :STATUS_COND_REPLICAS::ARCHIVE_JOB_STATUS
  ),
  ready_for_deletion AS (
    SELECT combined.REPACK_REQUEST_ID, combined.ARCHIVE_FILE_ID
    FROM (
      SELECT t.JOB_ID, t.REPACK_REQUEST_ID, t.ARCHIVE_FILE_ID, t.STATUS, t.REQUEST_JOB_COUNT
      FROM target_success_multicopy t

      UNION ALL

      SELECT ls.JOB_ID, ls.REPACK_REQUEST_ID, ls.ARCHIVE_FILE_ID, ls.STATUS, ls.REQUEST_JOB_COUNT
      FROM locked_siblings ls
     ) AS combined
     GROUP BY combined.REPACK_REQUEST_ID, combined.ARCHIVE_FILE_ID
     HAVING COUNT(DISTINCT combined.JOB_ID) >= MAX(combined.REQUEST_JOB_COUNT)
   )
  UPDATE REPACK_ARCHIVE_ACTIVE_QUEUE aj2
  SET STATUS = CASE
      WHEN rfd.ARCHIVE_FILE_ID IS NOT NULL
        THEN :STATUS_READY_FOR_DELETION::ARCHIVE_JOB_STATUS
      ELSE :STATUS_SUCCESS::ARCHIVE_JOB_STATUS
  END
  FROM target_success_multicopy tsm
        LEFT JOIN ready_for_deletion rfd
            ON rfd.ARCHIVE_FILE_ID = tsm.ARCHIVE_FILE_ID
           AND rfd.REPACK_REQUEST_ID = tsm.REPACK_REQUEST_ID
  WHERE aj2.ARCHIVE_FILE_ID = tsm.ARCHIVE_FILE_ID
    AND aj2.REPACK_REQUEST_ID = tsm.REPACK_REQUEST_ID
    AND (aj2.JOB_ID = tsm.JOB_ID OR aj2.STATUS = :STATUS_COND_REPLICAS2::ARCHIVE_JOB_STATUS);
  )SQL";
  auto stmt1 = txn.getConn().createStmt(sql);
  stmt1.bindString(":STATUS_ALREADY_DONE", to_string(ArchiveJobStatus::ReadyForDeletion));
  stmt1.bindString(":STATUS_COND_REPLICAS", to_string(ArchiveJobStatus::AJS_ToReportToRepackForSuccess));
  stmt1.bindString(":STATUS_COND_REPLICAS2", to_string(ArchiveJobStatus::AJS_ToReportToRepackForSuccess));
  stmt1.bindString(":STATUS_SUCCESS", to_string(ArchiveJobStatus::AJS_ToReportToRepackForSuccess));
  stmt1.bindString(":STATUS_READY_FOR_DELETION", to_string(ArchiveJobStatus::ReadyForDeletion));
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackArchiveSuccess);
  stmt1.executeNonQuery();
  nrows += stmt1.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
};

rdbms::Rset ArchiveJobQueueRow::getNextSuccessfulArchiveRepackReportBatch(Transaction& txn, const size_t limit) {
  std::string sql = R"SQL(
        SELECT SRC_URL, JOB_ID FROM REPACK_ARCHIVE_ACTIVE_QUEUE
            WHERE STATUS = :STATUS
                ORDER BY PRIORITY DESC, JOB_ID
                LIMIT :LIMIT FOR UPDATE SKIP LOCKED
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":STATUS", to_string(ArchiveJobStatus::ReadyForDeletion));
  stmt.bindUint32(":LIMIT", static_cast<uint32_t>(limit));
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectRepackArchiveToReport);
  auto rset = stmt.executeQuery();
  return rset;
}

rdbms::Rset ArchiveJobQueueRow::deleteSuccessfulRepackArchiveJobBatch(Transaction& txn,
                                                                      std::vector<std::string>& jobIDs) {
  std::string sql = R"SQL(
    WITH DELETED_ROWS AS (
        DELETE FROM REPACK_ARCHIVE_ACTIVE_QUEUE
  )SQL";
  if (!jobIDs.empty()) {
    std::string sqlpart;
    for (const auto& jid : jobIDs) {
      sqlpart += jid + ",";
    }
    if (!sqlpart.empty()) {
      sqlpart.pop_back();
    }
    sql += std::string("WHERE JOB_ID IN (") + sqlpart + std::string(")");
  } else {
    rdbms::Rset rset;
    return rset;
  }
  sql += R"SQL(
        RETURNING REPACK_REQUEST_ID, VID, SIZE_IN_BYTES
    )
    SELECT
        REPACK_REQUEST_ID, VID,
        COUNT(*) AS ARCHIVED_COUNT,
        COALESCE(SUM(SIZE_IN_BYTES), 0) AS ARCHIVED_BYTES
    FROM DELETED_ROWS
    GROUP BY REPACK_REQUEST_ID, VID;
  )SQL";
  auto stmt = txn.getConn().createStmt(sql);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteRepackArchive);
  auto rset = stmt.executeQuery();
  return rset;
}

void ArchiveJobQueueRow::updateJobRowFailureLog(const std::string& reason, bool is_report_log) {
  std::string failureLog = cta::utils::getCurrentLocalTime() + " " + cta::utils::getShortHostname() + " " + reason;

  if (auto& logField = is_report_log ? reportFailureLogs : failureLogs; logField.has_value()) {
    logField.value() += failureLog;
  } else {
    logField.emplace(failureLog);
  }
  if (is_report_log) {
    ++totalReportRetries;
  }
};

void ArchiveJobQueueRow::updateRetryCounts(uint64_t mountId) {
  if (lastMountWithFailure == mountId) {
    retriesWithinMount += 1;
  } else {
    retriesWithinMount = 1;
    lastMountWithFailure = mountId;
  }
  totalRetries += 1;
};

uint64_t ArchiveJobQueueRow::requeueJobBatch(Transaction& txn,
                                             ArchiveJobStatus newStatus,
                                             const std::list<std::string>& jobIDs,
                                             bool isRepack) {
  std::string repack_prefix = isRepack ? "REPACK_" : "";
  std::string sql = R"SQL(
    WITH MOVED_ROWS AS (
        DELETE FROM
  )SQL";
  sql += repack_prefix + "ARCHIVE_ACTIVE_QUEUE ";
  if (!jobIDs.empty()) {
    std::string sqlpart;
    for (const auto& jid : jobIDs) {
      sqlpart += jid + ",";
    }
    if (!sqlpart.empty()) {
      sqlpart.pop_back();
    }
    sql += std::string("WHERE JOB_ID IN (") + sqlpart + std::string(")");
  } else {
    return 0;
  }
  // Guarded on the row still being at the active-transfer status: a sibling or a concurrent mount
  // may have settled the whole request already, and requeueing would silently undo that.
  sql += " AND STATUS = :ACTIVE_STATUS::ARCHIVE_JOB_STATUS";
  sql += R"SQL(
        RETURNING *
    )
    INSERT INTO
  )SQL";
  sql += repack_prefix + "ARCHIVE_PENDING_QUEUE ( ";
  if (isRepack) {
    sql += "REPACK_REQUEST_ID,";
  }
  sql += R"SQL(
    JOB_ID,
    ARCHIVE_REQUEST_ID,
    REQUEST_JOB_COUNT,
    TAPE_POOL,
    MOUNT_POLICY,
    PRIORITY,
    MIN_ARCHIVE_REQUEST_AGE,
    ARCHIVE_FILE_ID,
    SIZE_IN_BYTES,
    COPY_NB,
    START_TIME,
    CHECKSUMBLOB,
    CREATION_TIME,
    DISK_INSTANCE,
    DISK_FILE_ID,
    DISK_FILE_OWNER_UID,
    DISK_FILE_GID,
    DISK_FILE_PATH,
    ARCHIVE_REPORT_URL,
    ARCHIVE_ERROR_REPORT_URL,
    REQUESTER_NAME,
    REQUESTER_GROUP,
    SRC_URL,
    STORAGE_CLASS,
    RETRIES_WITHIN_MOUNT,
    MAX_RETRIES_WITHIN_MOUNT,
    TOTAL_RETRIES,
    MAX_TOTAL_RETRIES,
    TOTAL_REPORT_RETRIES,
    MAX_REPORT_RETRIES,
    LAST_MOUNT_WITH_FAILURE,
    VID,
    DRIVE,
    HOST,
    MOUNT_TYPE,
    LOGICAL_LIBRARY,
    STATUS,
    MOUNT_ID,
    FAILURE_LOG)
        SELECT
  )SQL";
  if (isRepack) {
    sql += " M.REPACK_REQUEST_ID,";
  }
  sql += R"SQL(
            M.JOB_ID,
            M.ARCHIVE_REQUEST_ID,
            M.REQUEST_JOB_COUNT,
            M.TAPE_POOL,
            M.MOUNT_POLICY,
            M.PRIORITY,
            M.MIN_ARCHIVE_REQUEST_AGE,
            M.ARCHIVE_FILE_ID,
            M.SIZE_IN_BYTES,
            M.COPY_NB,
            M.START_TIME,
            M.CHECKSUMBLOB,
            M.CREATION_TIME,
            M.DISK_INSTANCE,
            M.DISK_FILE_ID,
            M.DISK_FILE_OWNER_UID,
            M.DISK_FILE_GID,
            M.DISK_FILE_PATH,
            M.ARCHIVE_REPORT_URL,
            M.ARCHIVE_ERROR_REPORT_URL,
            M.REQUESTER_NAME,
            M.REQUESTER_GROUP,
            M.SRC_URL,
            M.STORAGE_CLASS,
            M.RETRIES_WITHIN_MOUNT,
            M.MAX_RETRIES_WITHIN_MOUNT,
            M.TOTAL_RETRIES,
            M.MAX_TOTAL_RETRIES,
            M.TOTAL_REPORT_RETRIES,
            M.MAX_REPORT_RETRIES,
            M.LAST_MOUNT_WITH_FAILURE,
            M.VID,
            M.DRIVE,
            M.HOST,
            M.MOUNT_TYPE,
            M.LOGICAL_LIBRARY,
            :STATUS AS STATUS,
            NULL AS MOUNT_ID,
            FAILURE_LOG || :FAILURE_LOG AS FAILURE_LOG
        FROM MOVED_ROWS M;
  )SQL";
  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":STATUS", to_string(newStatus));
  // Same value as :STATUS; a separate name because the parser rejects a reused one.
  stmt.bindString(":ACTIVE_STATUS", to_string(newStatus));
  stmt.bindString(":FAILURE_LOG", "UNPROCESSED_TASK_QUEUE_JOB_REQUEUED");
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbMoveArchiveBackToPending);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

// The rows to move are named by JOB_ID so the DELETE is a plain primary-key join. Probing with
// EXISTS instead would scan the whole active queue on every sweep.
rdbms::Rset ArchiveJobQueueRow::moveFailedRepackJobBatchToFailedQueueTable(Transaction& txn, uint64_t limit) {
  // Rules of the statement below.
  // - A single-copy group does not use the group logic.
  // - The statement finds the complete groups first, with no lock and no row limit. :LIMIT2
  //   then limits the number of complete groups that move. A complete group therefore never
  //   waits behind an incomplete one.
  // - Every lock uses SKIP LOCKED. Two reporters that each hold one copy of a file would
  //   otherwise deadlock. A skipped row moves later, and never earlier.
  std::string sql = R"SQL(
    WITH multi_failed_rows AS (
        SELECT JOB_ID, REPACK_REQUEST_ID, ARCHIVE_FILE_ID, PRIORITY
        FROM REPACK_ARCHIVE_ACTIVE_QUEUE
        WHERE STATUS = :STATUS_FAILURE2::ARCHIVE_JOB_STATUS AND REQUEST_JOB_COUNT > 1
    ),
    multi_siblings_unlocked AS (
        SELECT aj.REPACK_REQUEST_ID, aj.ARCHIVE_FILE_ID, aj.REQUEST_JOB_COUNT
        FROM REPACK_ARCHIVE_ACTIVE_QUEUE aj
        WHERE EXISTS (
            SELECT 1 FROM multi_failed_rows mcf
            WHERE mcf.ARCHIVE_FILE_ID = aj.ARCHIVE_FILE_ID
              AND mcf.REPACK_REQUEST_ID = aj.REPACK_REQUEST_ID
          )
          AND aj.STATUS IN (:STATUS_SUCCESS::ARCHIVE_JOB_STATUS, :STATUS_FAILURE3::ARCHIVE_JOB_STATUS)
    ),
    multi_groups_eligible AS (
        SELECT REPACK_REQUEST_ID, ARCHIVE_FILE_ID
        FROM multi_siblings_unlocked
        GROUP BY REPACK_REQUEST_ID, ARCHIVE_FILE_ID
        HAVING COUNT(*) >= MAX(REQUEST_JOB_COUNT)
    ),
    multi_groups_limited AS (
        SELECT g.REPACK_REQUEST_ID, g.ARCHIVE_FILE_ID
        FROM multi_groups_eligible g
        JOIN multi_failed_rows mcf
          ON mcf.REPACK_REQUEST_ID = g.REPACK_REQUEST_ID AND mcf.ARCHIVE_FILE_ID = g.ARCHIVE_FILE_ID
        GROUP BY g.REPACK_REQUEST_ID, g.ARCHIVE_FILE_ID
        ORDER BY MAX(mcf.PRIORITY) DESC, MIN(mcf.JOB_ID)
        LIMIT :LIMIT2
    ),
    multi_siblings_locked AS (
        SELECT aj.JOB_ID, aj.REPACK_REQUEST_ID, aj.ARCHIVE_FILE_ID, aj.REQUEST_JOB_COUNT
        FROM REPACK_ARCHIVE_ACTIVE_QUEUE aj
        WHERE EXISTS (
            SELECT 1 FROM multi_groups_limited g
            WHERE g.ARCHIVE_FILE_ID = aj.ARCHIVE_FILE_ID
              AND g.REPACK_REQUEST_ID = aj.REPACK_REQUEST_ID
          )
          AND aj.STATUS IN (:STATUS_SUCCESS2::ARCHIVE_JOB_STATUS, :STATUS_FAILURE4::ARCHIVE_JOB_STATUS)
        FOR UPDATE SKIP LOCKED
    ),
    multi_groups_complete AS (
        SELECT REPACK_REQUEST_ID, ARCHIVE_FILE_ID
        FROM multi_siblings_locked
        GROUP BY REPACK_REQUEST_ID, ARCHIVE_FILE_ID
        HAVING COUNT(*) >= MAX(REQUEST_JOB_COUNT)
    ),
    single_copy_candidates AS (
        SELECT JOB_ID, REPACK_REQUEST_ID, ARCHIVE_FILE_ID
        FROM REPACK_ARCHIVE_ACTIVE_QUEUE
        WHERE STATUS = :STATUS_FAILURE::ARCHIVE_JOB_STATUS AND REQUEST_JOB_COUNT = 1
        ORDER BY PRIORITY DESC, JOB_ID
        LIMIT :LIMIT
        FOR UPDATE SKIP LOCKED
    ),
    jobs_to_move AS (
        SELECT JOB_ID FROM single_copy_candidates
        UNION ALL
        SELECT ls.JOB_ID
        FROM multi_siblings_locked ls
        JOIN multi_groups_complete g
          ON g.REPACK_REQUEST_ID = ls.REPACK_REQUEST_ID AND g.ARCHIVE_FILE_ID = ls.ARCHIVE_FILE_ID
    ),
    MOVED_ROWS AS (
        DELETE FROM REPACK_ARCHIVE_ACTIVE_QUEUE aq
        USING jobs_to_move j
        WHERE aq.JOB_ID = j.JOB_ID
        RETURNING aq.*
    )
    INSERT INTO REPACK_ARCHIVE_FAILED_QUEUE
        SELECT * FROM MOVED_ROWS
        RETURNING REPACK_REQUEST_ID, SIZE_IN_BYTES, SRC_URL, STATUS, VID
  )SQL";
  auto stmt = txn.getConn().createStmt(sql);
  // :LIMIT and :LIMIT2 hold the same batch size. They have two names, because the statement
  // parser rejects a repeated :name. They also limit two different things. The first limits the
  // single-copy rows that move directly. The second limits the multi-copy groups that the
  // statement locks after it finds the complete groups. They are not one budget for both.
  stmt.bindUint64(":LIMIT", limit);
  stmt.bindUint64(":LIMIT2", limit);
  stmt.bindString(":STATUS_FAILURE", to_string(ArchiveJobStatus::AJS_ToReportToRepackForFailure));
  stmt.bindString(":STATUS_FAILURE2", to_string(ArchiveJobStatus::AJS_ToReportToRepackForFailure));
  stmt.bindString(":STATUS_FAILURE3", to_string(ArchiveJobStatus::AJS_ToReportToRepackForFailure));
  stmt.bindString(":STATUS_FAILURE4", to_string(ArchiveJobStatus::AJS_ToReportToRepackForFailure));
  stmt.bindString(":STATUS_SUCCESS", to_string(ArchiveJobStatus::AJS_ToReportToRepackForSuccess));
  stmt.bindString(":STATUS_SUCCESS2", to_string(ArchiveJobStatus::AJS_ToReportToRepackForSuccess));
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbMoveRepackArchiveToFailed);
  auto rset = stmt.executeQuery();
  return rset;
}

rdbms::Rset ArchiveJobQueueRow::flagReportingJobsByStatus(Transaction& txn,
                                                          std::list<ArchiveJobStatus> statusList,
                                                          uint64_t limit) {
  // This statement makes no test on the group. A row reaches ToReportToUserForSuccess or
  // ToReportToUserForFailure only after its whole group settles. The write side gives that, with
  // the wait statuses and with the last copy that promotes the group (docs: pgsched
  // failure-handling.md, "Who fails together"). A second test here gives a second definition of
  // a complete group.
  std::string sql = R"SQL(
      WITH candidates AS (
        SELECT JOB_ID FROM ARCHIVE_ACTIVE_QUEUE
        WHERE STATUS = ANY(ARRAY[
    )SQL";
  // we can move this to new bindArray method for stmt
  std::vector<std::string> statusVec;
  std::vector<std::string> placeholderVec;
  size_t j = 1;
  for (const auto& jstatus : statusList) {
    statusVec.emplace_back(to_string(jstatus));
    std::string plch = std::string(":STATUS") + std::to_string(j);
    placeholderVec.emplace_back(plch);
    sql += plch;
    if (&jstatus != &statusList.back()) {
      sql += std::string(",");
    }
    j++;
  }
  sql += R"SQL(
        ]::ARCHIVE_JOB_STATUS[]) AND IS_REPORTING IS FALSE
        LIMIT :LIMIT FOR UPDATE SKIP LOCKED)
      UPDATE ARCHIVE_ACTIVE_QUEUE SET
        IS_REPORTING = TRUE,
        LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
      FROM candidates
      WHERE ARCHIVE_ACTIVE_QUEUE.JOB_ID = candidates.JOB_ID
      RETURNING ARCHIVE_ACTIVE_QUEUE.*
    )SQL";
  auto stmt = txn.getConn().createStmt(sql);
  // we can move the array binding to new bindArray method for STMT
  size_t sz = statusVec.size();
  for (size_t i = 0; i < sz; ++i) {
    stmt.bindString(placeholderVec[i], statusVec[i]);
  }
  stmt.bindUint64(":LIMIT", limit);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateArchive);
  return stmt.executeQuery();
}

uint64_t ArchiveJobQueueRow::getNextArchiveRequestID(rdbms::Conn& conn) {
  const char* const sql = R"SQL(
        SELECT NEXTVAL('ARCHIVE_REQUEST_ID_SEQ') AS ARCHIVE_REQUEST_ID
      )SQL";
  auto stmt = conn.createStmt(sql);
  auto rset = stmt.executeQuery();
  if (!rset.next()) {
    throw exception::Exception("Result set is unexpectedly empty");
  }
  return rset.columnUint64("ARCHIVE_REQUEST_ID");
}

uint64_t
ArchiveJobQueueRow::cancelArchiveJob(Transaction& txn, const std::string& diskInstance, uint64_t archiveFileID) {
  /* All jobs which were already picked up by the
   * mount to the task queue will run and not be deleted.
   * Deletes only from ARCHIVE_PENDING_QUEUE
   */
  std::string sqlActive = R"SQL(
    DELETE FROM ARCHIVE_PENDING_QUEUE
    WHERE
      DISK_INSTANCE = :DISK_INSTANCE AND
      ARCHIVE_FILE_ID = :ARCHIVE_FILE_ID
  )SQL";
  auto stmt = txn.getConn().createStmt(sqlActive);
  stmt.bindString(":DISK_INSTANCE", diskInstance);
  stmt.bindUint64(":ARCHIVE_FILE_ID", archiveFileID);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteArchive);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

uint64_t ArchiveJobQueueRow::deleteFailedArchiveJob(Transaction& txn, uint64_t jobID, bool repack) {
  std::string tableName = "ARCHIVE_FAILED_QUEUE";
  if (repack) {
    tableName = "REPACK_ARCHIVE_FAILED_QUEUE";
  }
  std::string sqlActive = R"SQL(
    DELETE FROM
 )SQL";
  sqlActive += tableName;
  sqlActive += R"SQL(
    WHERE
      JOB_ID = :JOB_ID
  )SQL";
  auto stmt = txn.getConn().createStmt(sqlActive);
  stmt.bindUint64(":JOB_ID", jobID);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteArchive);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}
}  // namespace cta::schedulerdb::postgres
