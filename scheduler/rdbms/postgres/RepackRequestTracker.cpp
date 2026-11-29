/*
 * SPDX-FileCopyrightText: 2023 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/postgres/RepackRequestTracker.hpp"

#include "rdbms/wrapper/PostgresColumn.hpp"
#include "rdbms/wrapper/PostgresStmt.hpp"
#include "scheduler/rdbms/postgres/CommonQueueUtils.hpp"

#include <set>

namespace cta::schedulerdb::postgres {

uint64_t RepackRequestTrackingRow::cancelRepack(Transaction& txn, const std::string& vid) {
  // Cancels a repack request in ANY state (including a running one): the tracking row is deleted and
  // the ON DELETE CASCADE foreign keys remove every row in the REPACK_* queue tables. An in-flight
  // session's later reports against the deleted jobs fail and are tolerated (see the caller's note).
  // Marking active jobs as 'Cancelled' and deleting buffer files are upgrades left for a later MR.
  const std::string statusFilter =
    "STATUS = ANY(ARRAY['RRS_Pending','RRS_ToExpand','RRS_Starting','RRS_Running','RRS_Complete','RRS_Failed']"
    "::REPACK_REQ_STATUS[])";
  // Read the matching request ids without locking; everything below re-matches by id.
  std::string requestIds;
  {
    auto stmt = txn.getConn().createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING WHERE VID = :VID AND "
                                         + statusFilter);
    stmt.bindString(":VID", vid);
    auto rset = stmt.executeQuery();
    while (rset.next()) {
      if (!requestIds.empty()) {
        requestIds += ",";
      }
      requestIds += std::to_string(rset.columnUint64NoOpt("REPACK_REQUEST_ID"));
    }
  }
  if (requestIds.empty()) {
    return 0;
  }
  // LOCK ORDER: the report sweeps lock {repack queue rows} FIRST and the tracking row SECOND
  // (FOR NO KEY UPDATE), then touch REPACK_REQUEST_DESTINATION_STATISTICS. The parent DELETE's
  // cascade acquires the child queue rows AFTER the tracking row - the reverse - so a cancel racing
  // a sweep settling the same request could AB-BA deadlock. Pre-lock the request's queue rows here,
  // in the sweeps' object order, BEFORE deleting the parent: both paths then acquire
  // {queue rows -> tracking -> destination statistics} and can only wait on each other, never cycle.
  // WITHIN each table the rows are locked by (REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID) - the
  // SAME canonical order the settlement and rescue group locks use (lockRepackGroupRows,
  // lockOrphanRepackGroupsForRescue): two files of one request whose JOB_IDs sort opposite to their
  // ARCHIVE_FILE_IDs would otherwise be taken in reverse and AB-BA inside the table itself.
  // DESTINATION_STATISTICS is deliberately NOT pre-locked: the sweeps reach it after the tracking
  // row, and so does the cascade, so it is already in order.
  //
  // The pre-lock REPEATS until the row count across all tables is stable: a job can move BETWEEN
  // tables mid-scan (dispatch pending->active, the retrieve->archive transform) and land in a table
  // already scanned, leaving it unlocked when the cascade reaches it - the parent/child inversion
  // again. A fresh READ COMMITTED snapshot per pass sees the landed rows.
  //
  // The passes must never WAIT while holding: a row that lands in a table we already locked can sort
  // BEFORE rows we hold (lower ARCHIVE_FILE_ID), and an ordered competitor (a settlement group lock)
  // may hold that earlier row while waiting for our later one - blocking on it would be the AB-BA we
  // are preventing, just one level up. So only the FIRST pass of an attempt, which holds no queue
  // rows yet, locks blocking (ordered waits from an empty lock set are deadlock-free against the
  // canonical-order lockers); every verification pass locks NOWAIT, and on any conflict - or when
  // the count will not settle - ALL queue-row locks are released (ROLLBACK TO SAVEPOINT) and the
  // attempt restarts from nothing. Bounded attempts throw, and the caller's transaction aborts
  // cleanly for the admin to retry; normally the first verification pass already confirms stability.
  auto lockPass = [&txn, &requestIds](bool nowait) -> uint64_t {
    uint64_t lockedRows = 0;
    for (const char* queueTable : {"REPACK_ARCHIVE_ACTIVE_QUEUE",
                                   "REPACK_ARCHIVE_PENDING_QUEUE",
                                   "REPACK_ARCHIVE_FAILED_QUEUE",
                                   "REPACK_RETRIEVE_ACTIVE_QUEUE",
                                   "REPACK_RETRIEVE_PENDING_QUEUE",
                                   "REPACK_RETRIEVE_FAILED_QUEUE"}) {
      std::string lockSql = "SELECT COUNT(*) AS LOCKED_ROWS FROM (SELECT JOB_ID FROM ";
      lockSql += queueTable;
      lockSql += " WHERE REPACK_REQUEST_ID = ANY(ARRAY[" + requestIds
                 + "]::BIGINT[]) ORDER BY REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID FOR UPDATE";
      lockSql += nowait ? " NOWAIT) AS L" : ") AS L";
      auto lockStmt = txn.getConn().createStmt(lockSql);
      auto lockRset = lockStmt.executeQuery();
      lockRset.next();
      lockedRows += lockRset.columnUint64NoOpt("LOCKED_ROWS");
    }
    return lockedRows;
  };
  bool stable = false;
  txn.getConn().executeNonQuery("SAVEPOINT CANCEL_PRELOCK");
  for (int attempt = 0; attempt < 5 && !stable; ++attempt) {
    try {
      uint64_t previousLockedRows = lockPass(false /* blocking: nothing held yet */);
      for (int verifyPass = 0; verifyPass < 3 && !stable; ++verifyPass) {
        const uint64_t lockedRows = lockPass(true /* NOWAIT: we hold rows now */);
        stable = lockedRows == previousLockedRows;
        previousLockedRows = lockedRows;
      }
    } catch (exception::Exception&) {
      // A landed row is locked elsewhere; waiting for it while holding later-sorting rows could
      // deadlock an ordered competitor. Fall through to the release below and start over.
    }
    if (!stable) {
      // Releases every queue-row lock taken since the savepoint (also clears the aborted state a
      // failed NOWAIT left), so the next attempt's blocking pass again starts from an empty set.
      txn.getConn().executeNonQuery("ROLLBACK TO SAVEPOINT CANCEL_PRELOCK");
    }
  }
  if (!stable) {
    throw exception::Exception("In RepackRequestTrackingRow::cancelRepack(): the repack request's queue rows kept "
                               "changing under the cancellation pre-lock; aborting for a clean retry.");
  }
  txn.getConn().executeNonQuery("RELEASE SAVEPOINT CANCEL_PRELOCK");
  std::string sql = "DELETE FROM REPACK_REQUEST_TRACKING WHERE REPACK_REQUEST_ID = ANY(ARRAY[" + requestIds
                    + "]::BIGINT[]) AND " + statusFilter;
  auto stmt = txn.getConn().createStmt(sql);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteRepack);
  stmt.executeNonQuery();
  return stmt.getNbAffectedRows();
}

uint64_t RepackRequestTrackingRow::updateRepackRequestForExpansion(Transaction& txn, const uint32_t requestCount) {
  const char* const sql = R"SQL(
      WITH TO_BE_UPDATED AS (
        SELECT REPACK_REQUEST_ID
        FROM REPACK_REQUEST_TRACKING
        WHERE STATUS = 'RRS_Pending'
        ORDER BY CREATE_TIME ASC
        LIMIT :REQUEST_COUNT
        FOR UPDATE SKIP LOCKED
      )
      UPDATE REPACK_REQUEST_TRACKING r
      SET STATUS = :STATUS::REPACK_REQ_STATUS
      WHERE r.REPACK_REQUEST_ID IN (SELECT REPACK_REQUEST_ID FROM TO_BE_UPDATED)
    )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindUint64(":REQUEST_COUNT", requestCount);
  stmt.bindString(":STATUS", "RRS_ToExpand");
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackStatus);
  stmt.executeNonQuery();
  return stmt.getNbAffectedRows();
}

uint64_t RepackRequestTrackingRow::updateRepackRequestWithExpansionStats(
  Transaction& txn,
  const uint64_t& reqId,
  const cta::SchedulerDatabase::RepackRequest::TotalStatsFiles& totalStatsFiles,
  const uint64_t nbRetrieveSubrequestsCreated,
  const uint64_t lastExpandedFseq,
  const RepackJobStatus& newStatus) {
  const char* const sql = R"SQL(
    UPDATE REPACK_REQUEST_TRACKING
    SET STATUS = :STATUS::REPACK_REQ_STATUS,
        TOTAL_FILES_ON_TAPE_AT_START = :TOTAL_FILES_ON_TAPE_AT_START,
        TOTAL_BYTES_ON_TAPE_AT_START = :TOTAL_BYTES_ON_TAPE_AT_START,
        ALL_FILES_SELECTED_AT_START   = :ALL_FILES_SELECTED_AT_START,
        TOTAL_FILES_TO_RETRIEVE       = :TOTAL_FILES_TO_RETRIEVE,
        TOTAL_BYTES_TO_RETRIEVE       = :TOTAL_BYTES_TO_RETRIEVE,
        TOTAL_FILES_TO_ARCHIVE        = :TOTAL_FILES_TO_ARCHIVE,
        TOTAL_BYTES_TO_ARCHIVE        = :TOTAL_BYTES_TO_ARCHIVE,
        USER_PROVIDED_FILES           = :USER_PROVIDED_FILES,
        LAST_EXPANDED_FSEQ            = :LAST_EXPANDED_FSEQ,
        RETRIEVE_SUBREQUESTS_EXPANDED = :RETRIEVE_SUBREQUESTS_EXPANDED,
        IS_COMPLETE = :IS_COMPLETE
    WHERE REPACK_REQUEST_ID = :REQID
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);

  // Bind job status
  if (nbRetrieveSubrequestsCreated == 0) {
    // Zero jobs with work selected means expansion failed to queue it.
    const bool hasWork = totalStatsFiles.totalFilesToRetrieve != 0 || totalStatsFiles.totalFilesToArchive != 0;
    stmt.bindString(":STATUS", to_string(hasWork ? RepackJobStatus::RRS_Failed : RepackJobStatus::RRS_Complete));
    stmt.bindBool(":IS_COMPLETE", true);
  } else {
    stmt.bindString(":STATUS", to_string(newStatus));
    stmt.bindBool(":IS_COMPLETE", false);
  }

  // Bind TotalStatsFiles values
  stmt.bindUint64(":TOTAL_FILES_ON_TAPE_AT_START", totalStatsFiles.totalFilesOnTapeAtStart);
  stmt.bindUint64(":TOTAL_BYTES_ON_TAPE_AT_START", totalStatsFiles.totalBytesOnTapeAtStart);
  stmt.bindBool(":ALL_FILES_SELECTED_AT_START", totalStatsFiles.allFilesSelectedAtStart);
  stmt.bindUint64(":TOTAL_FILES_TO_RETRIEVE", totalStatsFiles.totalFilesToRetrieve);
  stmt.bindUint64(":TOTAL_BYTES_TO_RETRIEVE", totalStatsFiles.totalBytesToRetrieve);
  stmt.bindUint64(":TOTAL_FILES_TO_ARCHIVE", totalStatsFiles.totalFilesToArchive);
  stmt.bindUint64(":TOTAL_BYTES_TO_ARCHIVE", totalStatsFiles.totalBytesToArchive);
  stmt.bindUint64(":USER_PROVIDED_FILES", totalStatsFiles.userProvidedFiles);

  // Bind other function parameters
  stmt.bindUint64(":LAST_EXPANDED_FSEQ", lastExpandedFseq);
  stmt.bindUint64(":RETRIEVE_SUBREQUESTS_EXPANDED", nbRetrieveSubrequestsCreated);
  stmt.bindUint64(":REQID", reqId);

  // Execute
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackProgress);
  stmt.executeNonQuery();
  return stmt.getNbAffectedRows();
}

/* The row lock below is FOR NO KEY UPDATE, deliberately, not FOR UPDATE.
 *
 * Inserting into any of the six FK child tables (the repack queue tables, and UPSERT_DEST below)
 * takes FOR KEY SHARE on the referenced tracking row - and the retrieve transform performs such
 * inserts in the SAME transaction as this call. FOR KEY SHARE is self-compatible but conflicts
 * with FOR UPDATE, so two workers on the same repack request would each hold KEY SHARE and wait
 * on the other's: a circular wait PostgreSQL resolves by killing one after deadlock_timeout.
 *
 * FOR NO KEY UPDATE does not conflict with FOR KEY SHARE yet still conflicts with itself, so
 * concurrent counter updates stay serialized - and it is exactly the lock the following UPDATE
 * takes anyway, since only non-key columns are written. FOR UPDATE was stronger than needed.
 */
rdbms::Rset RepackRequestTrackingRow::updateRepackRequestsProgress(Transaction& txn,
                                                                   const std::vector<RepackRequestProgress>& updates) {
  if (updates.empty()) {
    rdbms::Rset rset;
    return rset;
  }

  // Lock the tracking rows first, sorted, in their own statement. This is the lock-order rule
  // shared with the failure sweep (REPACK_REQUEST_TRACKING before
  // REPACK_REQUEST_DESTINATION_STATISTICS): inside the combined statement below PostgreSQL gives
  // NO ordering guarantee between the UPSERT_DEST data-modifying CTE and the tracking UPDATE, so
  // without this pre-lock one transaction could take a destination row first while a concurrent
  // sweep of the same request holds the tracking row and waits on that same destination row - an
  // AB-BA deadlock PostgreSQL resolves by aborting one batch (40P01).
  {
    std::set<uint64_t> reqIds;
    for (const auto& u : updates) {
      reqIds.insert(u.reqId);
    }
    std::string ids;
    for (size_t i = 0; i < reqIds.size(); ++i) {
      if (i > 0) {
        ids += ",";
      }
      ids += ":LOCK_REQID" + std::to_string(i);
    }
    auto lockStmt = txn.getConn().createStmt("SELECT REPACK_REQUEST_ID FROM REPACK_REQUEST_TRACKING "
                                             "WHERE REPACK_REQUEST_ID IN ("
                                             + ids + ") ORDER BY REPACK_REQUEST_ID FOR NO KEY UPDATE");
    size_t i = 0;
    for (const auto& reqId : reqIds) {
      lockStmt.bindUint64(":LOCK_REQID" + std::to_string(i), reqId);
      ++i;
    }
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbLock);
    auto lockRset = lockStmt.executeQuery();
    while (lockRset.next()) {
      // Draining is the point - nothing to do with each row.
    }
  }

  // Build SQL with placeholders for each row
  std::string sql = "WITH UPDATE_TABLE (REPACK_REQUEST_ID, DEST_VID, RETRIEVED_FILES, RETRIEVED_BYTES, ARCHIVED_FILES, "
                    "ARCHIVED_BYTES, REARCHIVE_COPYNBS, REARCHIVE_BYTES) AS (VALUES ";

  for (size_t i = 0; i < updates.size(); ++i) {
    if (i > 0) {
      sql += ",";
    }
    sql += "("
           ":REQID"
           + std::to_string(i)
           + "::BIGINT,"
             ":DEST_VID"
           + std::to_string(i)
           + "::TEXT,"
             ":RETR_FILES"
           + std::to_string(i)
           + "::BIGINT,"
             ":RETR_BYTES"
           + std::to_string(i)
           + "::BIGINT,"
             ":ARCH_FILES"
           + std::to_string(i)
           + "::BIGINT,"
             ":ARCH_BYTES"
           + std::to_string(i)
           + "::BIGINT,"
             ":REARCH_COPY"
           + std::to_string(i)
           + "::BIGINT,"
             ":REARCH_BYTES"
           + std::to_string(i) + "::BIGINT" + ")";
  }

  sql += R"SQL()
           , UPSERT_DEST AS (INSERT INTO REPACK_REQUEST_DESTINATION_STATISTICS (
                   REPACK_REQUEST_ID, VID,
                   ARCHIVED_FILES, ARCHIVED_BYTES
               )
               SELECT
                   upd.REPACK_REQUEST_ID, upd.DEST_VID,
                   upd.ARCHIVED_FILES, upd.ARCHIVED_BYTES
               FROM UPDATE_TABLE upd
               WHERE upd.DEST_VID IS NOT NULL AND upd.DEST_VID <> ''
               -- Consistent upsert (and so row-lock) order across concurrent batches.
               ORDER BY upd.REPACK_REQUEST_ID, upd.DEST_VID
               ON CONFLICT (REPACK_REQUEST_ID, VID) DO UPDATE
               SET
                   ARCHIVED_FILES = REPACK_REQUEST_DESTINATION_STATISTICS.ARCHIVED_FILES + EXCLUDED.ARCHIVED_FILES,
                   ARCHIVED_BYTES = REPACK_REQUEST_DESTINATION_STATISTICS.ARCHIVED_BYTES + EXCLUDED.ARCHIVED_BYTES
           ),
           AGG AS (
             SELECT REPACK_REQUEST_ID,
                    SUM(ARCHIVED_FILES) AS ARCHIVED_FILES_INC,
                    SUM(ARCHIVED_BYTES) AS ARCHIVED_BYTES_INC,
                    SUM(RETRIEVED_FILES) AS RETRIEVED_FILES_INC,
                    SUM(RETRIEVED_BYTES) AS RETRIEVED_BYTES_INC,
                    SUM(REARCHIVE_COPYNBS) AS REARCHIVE_COPYNBS_INC,
                    SUM(REARCHIVE_BYTES) AS REARCHIVE_BYTES_INC
             FROM UPDATE_TABLE
             GROUP BY REPACK_REQUEST_ID
           ),
    )SQL";
  RepackRequestStatusSqlInputs statusInputs {"trk.IS_EXPAND_FINISHED",
                                             "trk.RETRIEVED_FILES + agg.RETRIEVED_FILES_INC",
                                             "trk.FAILED_TO_RETRIEVE_FILES",
                                             "trk.TOTAL_FILES_TO_RETRIEVE",
                                             "trk.ARCHIVED_FILES + agg.ARCHIVED_FILES_INC",
                                             "trk.FAILED_TO_ARCHIVE_FILES",
                                             "trk.FAILED_TO_CREATE_ARCHIVE_REQ",
                                             "trk.TOTAL_FILES_TO_ARCHIVE"};
  sql += R"SQL(
           CALC AS (
             SELECT trk.REPACK_REQUEST_ID,
                    trk.VID,
                    trk.BUFFER_URL,
                    trk.RETRIEVED_FILES + agg.RETRIEVED_FILES_INC AS NEW_RETRIEVED_FILES,
                    trk.RETRIEVED_BYTES + agg.RETRIEVED_BYTES_INC AS NEW_RETRIEVED_BYTES,
                    trk.ARCHIVED_FILES + agg.ARCHIVED_FILES_INC AS NEW_ARCHIVED_FILES,
                    trk.ARCHIVED_BYTES + agg.ARCHIVED_BYTES_INC AS NEW_ARCHIVED_BYTES,
                    trk.REARCHIVE_COPYNBS + agg.REARCHIVE_COPYNBS_INC AS NEW_REARCHIVE_COPYNBS,
                    trk.REARCHIVE_BYTES + agg.REARCHIVE_BYTES_INC AS NEW_REARCHIVE_BYTES,
                    trk.IS_COMPLETE AS OLD_IS_COMPLETE,
             )SQL";
  sql += repackRequestIsCompleteSql(statusInputs) + " AS NEW_IS_COMPLETE, ";
  sql += repackRequestStatusSql(statusInputs) + " AS NEW_STATUS ";
  sql += R"SQL(
             FROM REPACK_REQUEST_TRACKING trk
             JOIN AGG agg ON trk.REPACK_REQUEST_ID = agg.REPACK_REQUEST_ID
             WHERE trk.IS_COMPLETE = FALSE
             -- Sorted before locking, so concurrent batches over overlapping requests acquire
             -- their row locks in the same order instead of deadlocking A-then-B vs B-then-A.
             ORDER BY trk.REPACK_REQUEST_ID
             FOR NO KEY UPDATE of trk
           )

    )SQL";
  sql += R"SQL(
    UPDATE REPACK_REQUEST_TRACKING trkfn
    SET
      STATUS = calc.NEW_STATUS,
      IS_COMPLETE = calc.NEW_IS_COMPLETE,
      RETRIEVED_FILES = calc.NEW_RETRIEVED_FILES,
      RETRIEVED_BYTES = calc.NEW_RETRIEVED_BYTES,
      ARCHIVED_FILES = calc.NEW_ARCHIVED_FILES,
      ARCHIVED_BYTES = calc.NEW_ARCHIVED_BYTES,
      REARCHIVE_COPYNBS = calc.NEW_REARCHIVE_COPYNBS,
      REARCHIVE_BYTES = calc.NEW_REARCHIVE_BYTES,
      LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
    FROM CALC calc
    WHERE trkfn.REPACK_REQUEST_ID = calc.REPACK_REQUEST_ID
    RETURNING
      calc.VID,
      (calc.OLD_IS_COMPLETE = FALSE AND calc.NEW_IS_COMPLETE = TRUE) AS IS_COMPLETE_CHANGED,
      calc.BUFFER_URL
    )SQL";

  auto stmt = txn.getConn().createStmt(sql);

  // Bind each row's values
  for (size_t i = 0; i < updates.size(); ++i) {
    const auto& u = updates[i];
    std::string idx = std::to_string(i);

    stmt.bindUint64(":REQID" + idx, u.reqId);
    if (u.vid == "") {
      stmt.bindString(":DEST_VID" + idx, std::nullopt);
    } else {
      stmt.bindString(":DEST_VID" + idx, u.vid);
    }
    stmt.bindUint64(":RETR_FILES" + idx, u.retrievedFiles);
    stmt.bindUint64(":RETR_BYTES" + idx, u.retrievedBytes);
    stmt.bindUint64(":ARCH_FILES" + idx, u.archivedFiles);
    stmt.bindUint64(":ARCH_BYTES" + idx, u.archivedBytes);
    stmt.bindUint64(":REARCH_COPY" + idx, u.rearchiveCopyNbs);
    stmt.bindUint64(":REARCH_BYTES" + idx, u.rearchiveBytes);
  }
  stmt.bindString(":STATUS_RUNNING", to_string(cta::schedulerdb::RepackJobStatus::RRS_Running));
  stmt.bindString(":STATUS_STARTING", to_string(cta::schedulerdb::RepackJobStatus::RRS_Starting));
  stmt.bindString(":STATUS_COMPLETE", to_string(cta::schedulerdb::RepackJobStatus::RRS_Complete));
  stmt.bindString(":STATUS_FAILED", to_string(cta::schedulerdb::RepackJobStatus::RRS_Failed));
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackProgress);

  return stmt.executeQuery();
}

uint64_t RepackRequestTrackingRow::updateRRRetrieveCreationFailures(Transaction& txn,
                                                                    uint64_t reqId,
                                                                    uint64_t failedFilesToRetrieve,
                                                                    uint64_t failedBytesToRetrieve,
                                                                    uint64_t failedToCreateArchiveReq) {
  std::string sql = R"SQL(
        UPDATE REPACK_REQUEST_TRACKING
        SET FAILED_TO_RETRIEVE_FILES     = COALESCE(FAILED_TO_RETRIEVE_FILES, 0) + :FAILED_FILES,
            FAILED_TO_RETRIEVE_BYTES     = COALESCE(FAILED_TO_RETRIEVE_BYTES, 0) + :FAILED_BYTES,
            FAILED_TO_CREATE_ARCHIVE_REQ = COALESCE(FAILED_TO_CREATE_ARCHIVE_REQ, 0) + :FAILED_ARCH_REQS
        WHERE REPACK_REQUEST_ID = :REQID
    )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindUint64(":FAILED_FILES", failedFilesToRetrieve);
  stmt.bindUint64(":FAILED_BYTES", failedBytesToRetrieve);
  stmt.bindUint64(":FAILED_ARCH_REQS", failedToCreateArchiveReq);
  stmt.bindUint64(":REQID", reqId);

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackFailures);
  stmt.executeNonQuery();
  return stmt.getNbAffectedRows();
}

uint64_t RepackRequestTrackingRow::upsertDestinationStatistics(Transaction& txn,
                                                               const std::vector<uint64_t>& reqIds,
                                                               const std::vector<std::string>& vids,
                                                               const std::vector<uint64_t>& archivedFiles,
                                                               const std::vector<uint64_t>& archivedBytes) {
  if (reqIds.empty()) {
    return 0;
  }
  if (reqIds.size() != vids.size() || reqIds.size() != archivedFiles.size() || reqIds.size() != archivedBytes.size()) {
    throw cta::exception::Exception(
      "In RepackRequestTrackingRow::upsertDestinationStatistics(): Input vector size mismatch.");
  }
  std::string sql = "WITH DEST_TABLE (REPACK_REQUEST_ID, VID, ARCHIVED_FILES, ARCHIVED_BYTES) AS (VALUES ";
  for (size_t i = 0; i < reqIds.size(); ++i) {
    if (i > 0) {
      sql += ",";
    }
    const std::string idx = std::to_string(i);
    sql += "(:REQID" + idx + "::BIGINT, :DEST_VID" + idx + "::TEXT, :ARCH_FILES" + idx + "::BIGINT, :ARCH_BYTES" + idx
           + "::BIGINT)";
  }
  sql += R"SQL(
    )
    INSERT INTO REPACK_REQUEST_DESTINATION_STATISTICS (REPACK_REQUEST_ID, VID, ARCHIVED_FILES, ARCHIVED_BYTES)
    SELECT REPACK_REQUEST_ID, VID, ARCHIVED_FILES, ARCHIVED_BYTES
    FROM DEST_TABLE
    -- Consistent upsert (and so row-lock) order across concurrent batches, matching
    -- updateRepackRequestsProgress()'s UPSERT_DEST.
    ORDER BY REPACK_REQUEST_ID, VID
    ON CONFLICT (REPACK_REQUEST_ID, VID) DO UPDATE
    SET ARCHIVED_FILES = REPACK_REQUEST_DESTINATION_STATISTICS.ARCHIVED_FILES + EXCLUDED.ARCHIVED_FILES,
        ARCHIVED_BYTES = REPACK_REQUEST_DESTINATION_STATISTICS.ARCHIVED_BYTES + EXCLUDED.ARCHIVED_BYTES
  )SQL";
  auto stmt = txn.getConn().createStmt(sql);
  for (size_t i = 0; i < reqIds.size(); ++i) {
    const std::string idx = std::to_string(i);
    stmt.bindUint64(":REQID" + idx, reqIds[i]);
    stmt.bindString(":DEST_VID" + idx, vids[i]);
    stmt.bindUint64(":ARCH_FILES" + idx, archivedFiles[i]);
    stmt.bindUint64(":ARCH_BYTES" + idx, archivedBytes[i]);
  }
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackProgress);
  stmt.executeNonQuery();
  return stmt.getNbAffectedRows();
}

uint64_t RepackRequestTrackingRow::updateRepackRequestFailuresBatch(Transaction& txn,
                                                                    const std::vector<uint64_t>& reqIds,
                                                                    const std::vector<uint64_t>& failedFiles,
                                                                    const std::vector<uint64_t>& failedBytes,
                                                                    const std::vector<uint64_t>& preventedArchiveReqs,
                                                                    const std::vector<uint64_t>& archivedFiles,
                                                                    const std::vector<uint64_t>& archivedBytes,
                                                                    bool isRetrieve) {
  if (reqIds.empty()) {
    return 0;
  }
  if (reqIds.size() != failedFiles.size() || reqIds.size() != failedBytes.size()) {
    throw cta::exception::Exception(
      "In RepackRequestTrackingRow::updateRepackRequestFailuresBatch(): Input vector size mismatch.");
  }
  // FAILED_TO_CREATE_ARCHIVE_REQ is per destination copy (TOTAL_FILES_TO_ARCHIVE is counted per
  // copy at expansion), while failedFiles is per file - the retrieve caller must supply the
  // per-copy count explicitly, and the archive side never touches that counter.
  if (isRetrieve ? (reqIds.size() != preventedArchiveReqs.size()) : !preventedArchiveReqs.empty()) {
    throw cta::exception::Exception(
      "In RepackRequestTrackingRow::updateRepackRequestFailuresBatch(): preventedArchiveReqs size mismatch.");
  }
  // Archived counts are optional: empty means this batch swept no already-successful sibling copy
  // (and is always the case for isRetrieve). Anything else must line up with reqIds.
  const bool hasArchived = !archivedFiles.empty() || !archivedBytes.empty();
  if (hasArchived && (reqIds.size() != archivedFiles.size() || reqIds.size() != archivedBytes.size())) {
    throw cta::exception::Exception(
      "In RepackRequestTrackingRow::updateRepackRequestFailuresBatch(): Archived vector size mismatch.");
  }
  std::string sql = "WITH FAILURE_TABLE (REPACK_REQUEST_ID, FAILED_FILES, FAILED_BYTES, PREVENTED_ARCH_REQS, "
                    "ARCHIVED_FILES, ARCHIVED_BYTES) AS (VALUES ";

  for (size_t i = 0; i < reqIds.size(); ++i) {
    if (i > 0) {
      sql += ",";
    }
    sql += "("
           ":REQID"
           + std::to_string(i)
           + "::BIGINT,"
             ":FAILED_FILES"
           + std::to_string(i)
           + "::BIGINT,"
             ":FAILED_BYTES"
           + std::to_string(i)
           + "::BIGINT,"
             ":PREVENTED_ARCH_REQS"
           + std::to_string(i)
           + "::BIGINT,"
             ":ARCHIVED_FILES"
           + std::to_string(i)
           + "::BIGINT,"
             ":ARCHIVED_BYTES"
           + std::to_string(i)
           + "::BIGINT"
             ")";
  }
  sql += R"SQL(
    ),
    AGG AS (
      SELECT
        REPACK_REQUEST_ID,
        SUM(FAILED_FILES) AS FAILED_FILES_INC,
        SUM(FAILED_BYTES) AS FAILED_BYTES_INC,
        SUM(PREVENTED_ARCH_REQS) AS PREVENTED_ARCH_INC,
        SUM(ARCHIVED_FILES) AS ARCHIVED_FILES_INC,
        SUM(ARCHIVED_BYTES) AS ARCHIVED_BYTES_INC
      FROM FAILURE_TABLE
      GROUP BY REPACK_REQUEST_ID
    ),
  )SQL";
  RepackRequestStatusSqlInputs statusInputs {
    "trk.IS_EXPAND_FINISHED",

    // Successful retrieval count is unchanged by this method.
    "trk.RETRIEVED_FILES",

    isRetrieve ? "trk.FAILED_TO_RETRIEVE_FILES + agg.FAILED_FILES_INC" : "trk.FAILED_TO_RETRIEVE_FILES",

    "trk.TOTAL_FILES_TO_RETRIEVE",

    // Retrieve never archives anything; the archive side may have swept an already-successful
    // sibling copy along with the failed one, and the completeness test has to see both.
    isRetrieve ? "trk.ARCHIVED_FILES" : "trk.ARCHIVED_FILES + agg.ARCHIVED_FILES_INC",

    isRetrieve ? "trk.FAILED_TO_ARCHIVE_FILES" : "trk.FAILED_TO_ARCHIVE_FILES + agg.FAILED_FILES_INC",

    // A retrieve failure means the archive requests can never be created for that file - one per
    // destination copy, matching how TOTAL_FILES_TO_ARCHIVE was counted at expansion. The per-file
    // FAILED_FILES_INC undercounts multi-copy files and strands the request short of completeness.
    isRetrieve ? "trk.FAILED_TO_CREATE_ARCHIVE_REQ + agg.PREVENTED_ARCH_INC" : "trk.FAILED_TO_CREATE_ARCHIVE_REQ",
    "trk.TOTAL_FILES_TO_ARCHIVE"};
  sql += R"SQL(
    CALC AS (
      SELECT
        trk.REPACK_REQUEST_ID,
        trk.IS_COMPLETE AS OLD_IS_COMPLETE,
        trk.REPACK_FINISHED_TIME AS OLD_REPACK_FINISHED_TIME,
  )SQL";
  if (isRetrieve) {
    sql += R"SQL(
        trk.FAILED_TO_RETRIEVE_FILES + agg.FAILED_FILES_INC AS NEW_FAILED_TO_RETRIEVE_FILES,
        trk.FAILED_TO_RETRIEVE_BYTES + agg.FAILED_BYTES_INC AS NEW_FAILED_TO_RETRIEVE_BYTES,
        trk.FAILED_TO_ARCHIVE_FILES AS NEW_FAILED_TO_ARCHIVE_FILES,
        trk.FAILED_TO_ARCHIVE_BYTES AS NEW_FAILED_TO_ARCHIVE_BYTES,
        trk.FAILED_TO_CREATE_ARCHIVE_REQ + agg.PREVENTED_ARCH_INC AS NEW_FAILED_TO_CREATE_ARCHIVE_REQ,
        trk.ARCHIVED_FILES AS NEW_ARCHIVED_FILES,
        trk.ARCHIVED_BYTES AS NEW_ARCHIVED_BYTES,
    )SQL";
  } else {
    sql += R"SQL(
        trk.FAILED_TO_RETRIEVE_FILES AS NEW_FAILED_TO_RETRIEVE_FILES,
        trk.FAILED_TO_RETRIEVE_BYTES AS NEW_FAILED_TO_RETRIEVE_BYTES,
        trk.FAILED_TO_ARCHIVE_FILES + agg.FAILED_FILES_INC AS NEW_FAILED_TO_ARCHIVE_FILES,
        trk.FAILED_TO_ARCHIVE_BYTES + agg.FAILED_BYTES_INC AS NEW_FAILED_TO_ARCHIVE_BYTES,
        trk.FAILED_TO_CREATE_ARCHIVE_REQ AS NEW_FAILED_TO_CREATE_ARCHIVE_REQ,
        trk.ARCHIVED_FILES + agg.ARCHIVED_FILES_INC AS NEW_ARCHIVED_FILES,
        trk.ARCHIVED_BYTES + agg.ARCHIVED_BYTES_INC AS NEW_ARCHIVED_BYTES,
    )SQL";
  }
  sql += repackRequestIsCompleteSql(statusInputs) + " AS NEW_IS_COMPLETE,";

  sql += repackRequestStatusSql(statusInputs) + " AS NEW_STATUS";
  sql += R"SQL(
      FROM REPACK_REQUEST_TRACKING trk
      JOIN AGG agg
        ON trk.REPACK_REQUEST_ID = agg.REPACK_REQUEST_ID
      WHERE trk.IS_COMPLETE = FALSE
      -- FOR NO KEY UPDATE, not FOR UPDATE - same reason as updateRepackRequestsProgress(): must
      -- not conflict with the FOR KEY SHARE locks that FK child-table inserts take on this row
      -- if a caller ever merges the failed-queue move into this transaction. Sorted before
      -- locking so concurrent batches acquire their row locks in a consistent order.
      ORDER BY trk.REPACK_REQUEST_ID
      FOR NO KEY UPDATE OF trk
    )
     UPDATE REPACK_REQUEST_TRACKING trk
     SET
       LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT,
       FAILED_TO_RETRIEVE_FILES = calc.NEW_FAILED_TO_RETRIEVE_FILES,
       FAILED_TO_RETRIEVE_BYTES = calc.NEW_FAILED_TO_RETRIEVE_BYTES,
       FAILED_TO_ARCHIVE_FILES = calc.NEW_FAILED_TO_ARCHIVE_FILES,
       FAILED_TO_ARCHIVE_BYTES = calc.NEW_FAILED_TO_ARCHIVE_BYTES,
       FAILED_TO_CREATE_ARCHIVE_REQ = calc.NEW_FAILED_TO_CREATE_ARCHIVE_REQ,
       ARCHIVED_FILES = calc.NEW_ARCHIVED_FILES,
       ARCHIVED_BYTES = calc.NEW_ARCHIVED_BYTES,
       STATUS = calc.NEW_STATUS,
       IS_COMPLETE = calc.NEW_IS_COMPLETE,
       REPACK_FINISHED_TIME =
         CASE
             WHEN calc.OLD_IS_COMPLETE = FALSE
               AND calc.NEW_IS_COMPLETE = TRUE
             THEN EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
             ELSE calc.OLD_REPACK_FINISHED_TIME
         END
       FROM CALC calc
       WHERE trk.REPACK_REQUEST_ID = calc.REPACK_REQUEST_ID
       )SQL";

  auto stmt = txn.getConn().createStmt(sql);

  // Bind each row's values
  for (size_t i = 0; i < reqIds.size(); ++i) {
    const auto& rId = reqIds[i];
    const auto& ffl = failedFiles[i];
    const auto& fb = failedBytes[i];
    const std::string idx = std::to_string(i);

    stmt.bindUint64(":REQID" + idx, rId);
    stmt.bindUint64(":FAILED_FILES" + idx, ffl);
    stmt.bindUint64(":FAILED_BYTES" + idx, fb);
    stmt.bindUint64(":PREVENTED_ARCH_REQS" + idx, isRetrieve ? preventedArchiveReqs[i] : 0);
    stmt.bindUint64(":ARCHIVED_FILES" + idx, hasArchived ? archivedFiles[i] : 0);
    stmt.bindUint64(":ARCHIVED_BYTES" + idx, hasArchived ? archivedBytes[i] : 0);
  }
  stmt.bindString(":STATUS_RUNNING", to_string(cta::schedulerdb::RepackJobStatus::RRS_Running));
  stmt.bindString(":STATUS_STARTING", to_string(cta::schedulerdb::RepackJobStatus::RRS_Starting));
  stmt.bindString(":STATUS_COMPLETE", to_string(cta::schedulerdb::RepackJobStatus::RRS_Complete));
  stmt.bindString(":STATUS_FAILED", to_string(cta::schedulerdb::RepackJobStatus::RRS_Failed));

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackFailures);
  stmt.executeNonQuery();

  return stmt.getNbAffectedRows();
}

rdbms::Rset RepackRequestTrackingRow::markStartOfExpansion(Transaction& txn) {
  const char* const sql = R"SQL(
    WITH NEXT_JOB AS (
      SELECT REPACK_REQUEST_ID
      FROM REPACK_REQUEST_TRACKING
      WHERE STATUS = :STATUS::REPACK_REQ_STATUS
        AND IS_EXPAND_STARTED = '0'
      ORDER BY CREATE_TIME ASC
      LIMIT 1
      FOR UPDATE
    )
    UPDATE REPACK_REQUEST_TRACKING
    SET IS_EXPAND_STARTED = '1',
    LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
    WHERE REPACK_REQUEST_ID IN (SELECT REPACK_REQUEST_ID FROM NEXT_JOB)
    RETURNING *
    )SQL";
  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":STATUS", "RRS_ToExpand");
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackStatus);
  auto result = stmt.executeQuery();
  return result;
}

uint64_t RepackRequestTrackingRow::updateRepackRequestExpansionFailure(Transaction& txn,
                                                                       const uint64_t& reqId,
                                                                       const bool isExpandFinished,
                                                                       const uint64_t& finishTime) {
  // This method is called only in case the expansion fails.
  // We need to notify the operator that the request is failed
  // so we change the status to Failed. We prevent further statistics update by
  // setting IS_COMPLETE to TRUE and we delete retrieve pending job
  // to limit the workload on the tape drive.
  std::string sql = R"SQL(
    UPDATE REPACK_REQUEST_TRACKING
    SET STATUS = :STATUS,
        IS_COMPLETE = TRUE,
        LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT,
        REPACK_FINISHED_TIME = :REPACK_FINISHED_TIME
  )SQL";
  if (isExpandFinished) {
    sql += ", IS_EXPAND_FINISHED = '1' ";
  }
  sql += " WHERE REPACK_REQUEST_ID = :REQID";

  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":STATUS", to_string(cta::schedulerdb::RepackJobStatus::RRS_Failed));
  stmt.bindUint64(":REPACK_FINISHED_TIME", finishTime);
  stmt.bindUint64(":REQID", reqId);

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackStatus);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  // At the same time we need to prevent this request to be picked up by the taped,
  // so we delete the jobs from the pending table.
  std::string sql2 = R"SQL(
    DELETE FROM REPACK_RETRIEVE_PENDING_QUEUE
    WHERE
      REPACK_REQUEST_ID = :REQID
    )SQL";
  auto stmt2 = txn.getConn().createStmt(sql2);
  stmt2.bindUint64(":REQID", reqId);
  stmt2.executeNonQuery();

  return nrows;
}

uint64_t RepackRequestTrackingRow::updateRepackRequestExpansionStatus(Transaction& txn,
                                                                      const uint64_t& reqId,
                                                                      const bool isExpandFinished) {
  std::string sql = R"SQL(
    UPDATE REPACK_REQUEST_TRACKING
    SET STATUS = :STATUS::REPACK_REQ_STATUS
  )SQL";
  if (isExpandFinished) {
    sql += ", IS_EXPAND_FINISHED = '1' ";
  }
  sql += R"SQL(
    WHERE REPACK_REQUEST_ID = :REQID
      AND IS_COMPLETE = FALSE
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  stmt.bindString(":STATUS", to_string(cta::schedulerdb::RepackJobStatus::RRS_Starting));
  stmt.bindUint64(":REQID", reqId);

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateRepackStatus);
  stmt.executeNonQuery();
  return stmt.getNbAffectedRows();
}
}  // namespace cta::schedulerdb::postgres
