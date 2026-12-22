/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/DeadMountArchiveRecovery.hpp"

#include "common/exception/Exception.hpp"
#include "common/semconv/Attributes.hpp"
#include "common/semconv/Logging.hpp"
#include "scheduler/rdbms/postgres/ArchiveJobQueue.hpp"
#include "scheduler/rdbms/postgres/CommonQueueUtils.hpp"
#include "scheduler/rdbms/postgres/QueueNames.hpp"

namespace cta::schedulerdb {

DeadMountArchiveRecovery::DeadMountArchiveRecovery(rdbms::ConnPool& connPool,
                                                   const RelationalDB::OrphanedArchiveJobPage& page)
    : m_connPool(connPool),
      m_page(page),
      m_mountIdsArray(postgres::joinMountIds(page.deadMountIds)),
      m_queueTypePrefix(queuePrefix(page.isRepack ? QueueUseCase::RepackArchive : QueueUseCase::Archive)),
      m_transferStatus(page.isRepack ? ArchiveJobStatus::AJS_ToTransferForRepack :
                                       ArchiveJobStatus::AJS_ToTransferForUser) {}

void DeadMountArchiveRecovery::appendId(std::string& list, uint64_t jobId) {
  if (!list.empty()) {
    list += ",";
  }
  list += std::to_string(jobId);
}

RunOutcome DeadMountArchiveRecovery::run(log::LogContext& lc) {
  RunOutcome outcome;
  if (m_page.deadMountIds.empty() || m_page.candidates.empty()) {
    return outcome;
  }
  // A non-empty page was attempted: selected is never 0 here, so the caller cannot retire the
  // mount's heartbeat while jobs may remain. committed stays 0 unless the transaction commits.
  outcome.selected = m_page.candidates.size();
  partitionCandidates();
  Transaction txn(m_connPool, lc);
  txn.takeNamedLock(m_queueTypePrefix + "handleInactiveMountActiveQueues");
  try {
    preLockTouchedGroups(txn);
    revalidateConfirmedUnderLock(txn);
    buildConfirmedBuckets();
    applyVidCorrections(txn);
    const uint64_t nrequeued = requeueUnconfirmed(txn);
    const uint64_t ncompleted = replayCompletions(txn);
    txn.setRowCountForTelemetry(m_page.candidates.size());
    txn.commit();
    outcome.committed = nrequeued + ncompleted;
    cta::log::ScopedParamContainer(lc)
      .add("ncandidates", m_page.candidates.size())
      .add("nrows_requeued", nrequeued)
      .add("nrows_completed", ncompleted)
      .add("queueTypePrefix", m_queueTypePrefix)
      .log(cta::log::INFO, "In DeadMountArchiveRecovery::run(): requeued and/or completed orphaned archive jobs.");
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(log::ERROR, "In DeadMountArchiveRecovery::run(): failed to recover orphaned archive jobs.");
    txn.abort();
    // Nothing committed on rollback: deferred keeps the heartbeat and leaves the page for next cycle.
    outcome.deferred = true;
  }
  return outcome;
}

void DeadMountArchiveRecovery::partitionCandidates() {
  // Sort the candidates in memory, and use only the candidates that went to the catalogue. A
  // new scan here could requeue a copy that the catalogue never saw. Every candidate ends in
  // one of the two groups, and none waits for an operator. The answer of the catalogue is
  // sometimes out of date at lock time. Each group therefore takes only the rows that the code
  // checks again under the lock (docs: pgsched garbage-collection.md, catalogue
  // reconciliation).
  for (const auto& candidate : m_page.candidates) {
    if (candidate.cataloguedVid.has_value()) {
      m_confirmedJobVids.emplace_back(candidate.jobId, candidate.vid);
    } else {
      appendId(m_requeueCandidateIdList, candidate.jobId);
    }
  }
  // Multi-copy candidates whose group this transaction touches in one of the two buckets. The
  // problem case is a requeued sibling and a replayed sibling of one group. A single-copy job,
  // user or repack, takes no group lock, so it needs no lock here.
  for (const auto& candidate : m_page.candidates) {
    if (candidate.requestJobCount > 1) {
      m_groupLockJobIds.emplace_back(std::to_string(candidate.jobId));
    }
  }
}

void DeadMountArchiveRecovery::preLockTouchedGroups(Transaction& txn) {
  // Lock the rows of every group in the canonical order, before any write to the two groups.
  // Without that lock, the requeue group can take a sibling with a higher id first. The replay
  // then asks for a sibling with a lower id. A live settlement uses the opposite order, and the
  // two deadlock. With the canonical order, the later requeue of each row and the group locks
  // of the replay take the same rows again at no cost. No settlement comes between them.
  if (!m_groupLockJobIds.empty()) {
    if (m_page.isRepack) {
      postgres::ArchiveJobQueueRow::lockOrphanRepackGroupsForRecovery(txn, m_groupLockJobIds);
    } else {
      postgres::ArchiveJobQueueRow::lockOrphanArchiveGroupsForRecovery(txn, m_groupLockJobIds);
    }
  }
}

void DeadMountArchiveRecovery::revalidateConfirmedUnderLock(Transaction& txn) {
  // Check the confirmed jobs again under the lock, before any correction or replay. See the
  // note above the build of confirmedJobVids. A row is the same attempt under four conditions.
  // A dead mount owns it, its status is the transfer status, IS_REPORTING is false, and its VID
  // has not changed. Every other row is a new attempt, and waits for a later pass. SKIP LOCKED
  // leaves out a row that another session holds.
  if (!m_confirmedJobVids.empty()) {
    std::string sql = "SELECT a.JOB_ID FROM " + m_queueTypePrefix + "ACTIVE_QUEUE a JOIN (VALUES ";
    for (size_t i = 0; i < m_confirmedJobVids.size(); ++i) {
      if (i > 0) {
        sql += ",";
      }
      const std::string s = std::to_string(i);
      sql += "(:J" + s + "::BIGINT, :V" + s + "::VARCHAR)";
    }
    sql += ") v(job_id, vid) ON a.JOB_ID = v.job_id AND a.VID = v.vid WHERE a.MOUNT_ID = ANY(ARRAY[";
    sql += m_mountIdsArray
           + "]::BIGINT[]) AND a.STATUS = :STATUS AND a.IS_REPORTING IS FALSE "
             "ORDER BY a.JOB_ID FOR UPDATE OF a SKIP LOCKED";
    auto stmt = txn.getConn().createStmt(sql);
    for (size_t i = 0; i < m_confirmedJobVids.size(); ++i) {
      const std::string s = std::to_string(i);
      stmt.bindUint64(":J" + s, m_confirmedJobVids[i].first);
      stmt.bindString(":V" + s, m_confirmedJobVids[i].second);
    }
    stmt.bindString(":STATUS", to_string(m_transferStatus));
    auto rset = stmt.executeQuery();
    while (rset.next()) {
      m_revalidatedConfirmed.insert(rset.columnUint64NoOpt("JOB_ID"));
    }
  }
}

void DeadMountArchiveRecovery::buildConfirmedBuckets() {
  // The confirmed buckets hold the checked jobs only. Every repack job goes to the repack
  // bucket, whatever its copy count: updateRepackJobSuccess() settles a repack group of one copy
  // as well.
  for (const auto& candidate : m_page.candidates) {
    if (m_revalidatedConfirmed.count(candidate.jobId) == 0) {
      continue;
    }
    if (m_page.isRepack) {
      m_confirmedRepack.emplace_back(std::to_string(candidate.jobId));
    } else if (candidate.requestJobCount > 1) {
      m_confirmedMultiCopy.emplace_back(std::to_string(candidate.jobId));
    } else {
      appendId(m_confirmedSingleCopyIdList, candidate.jobId);
    }
  }
}

void DeadMountArchiveRecovery::applyVidCorrections(Transaction& txn) {
  // Write the correct VID on a checked copy that the catalogue holds on another tape, before
  // the replay settles it. The success sweep groups the archived counts and bytes by the VID of
  // the row. Without this correction it counts a tape that never received the copy.
  std::vector<std::pair<uint64_t, std::string>> vidFixes;
  for (const auto& candidate : m_page.candidates) {
    if (m_revalidatedConfirmed.count(candidate.jobId) == 0 || !candidate.cataloguedVid.has_value()) {
      continue;
    }
    if (candidate.cataloguedVid.value() != candidate.vid) {
      vidFixes.emplace_back(candidate.jobId, candidate.cataloguedVid.value());
    }
  }
  if (!vidFixes.empty()) {
    std::string sql = R"SQL(UPDATE )SQL";
    sql += m_queueTypePrefix + R"SQL(ACTIVE_QUEUE a SET VID = v.vid
        FROM (VALUES )SQL";
    for (size_t i = 0; i < vidFixes.size(); ++i) {
      if (i > 0) {
        sql += ",";
      }
      const std::string s = std::to_string(i);
      sql += "(:J" + s + "::BIGINT, :V" + s + "::VARCHAR)";
    }
    sql += R"SQL() AS v(job_id, vid)
        WHERE a.JOB_ID = v.job_id AND a.STATUS = :STATUS)SQL";
    auto stmt = txn.getConn().createStmt(sql);
    for (size_t i = 0; i < vidFixes.size(); ++i) {
      const std::string s = std::to_string(i);
      stmt.bindUint64(":J" + s, vidFixes[i].first);
      stmt.bindString(":V" + s, vidFixes[i].second);
    }
    stmt.bindString(":STATUS", to_string(m_transferStatus));
    stmt.executeNonQuery();
  }
}

uint64_t DeadMountArchiveRecovery::requeueUnconfirmed(Transaction& txn) {
  // The requeue group selects the rows by id again, and checks the mount, the status and
  // IS_REPORTING under FOR UPDATE SKIP LOCKED. A row that changed, or that another session
  // holds, leaves the group. A later pass reads it again, and no row returns to the queue
  // without a check.
  uint64_t nrequeued = 0;
  if (!m_requeueCandidateIdList.empty()) {
    std::string sql = R"SQL(
        WITH TMP_INACTIVE_MOUNT_IDS(MOUNT_ID) AS (
          SELECT unnest(ARRAY[
      )SQL";
    sql += m_mountIdsArray + R"SQL( ]::BIGINT[]) AS MOUNT_ID
        ) SELECT a.JOB_ID
            FROM
      )SQL";
    sql += m_queueTypePrefix + R"SQL(ACTIVE_QUEUE a
          JOIN TMP_INACTIVE_MOUNT_IDS t
            ON a.mount_id = t.mount_id
          WHERE a.JOB_ID IN ()SQL";
    sql += m_requeueCandidateIdList + R"SQL()
            AND a.IS_REPORTING IS FALSE
            AND a.STATUS = :STATUS
          ORDER BY a.JOB_ID
          FOR UPDATE SKIP LOCKED
      )SQL";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindString(":STATUS", to_string(m_transferStatus));
    auto rset = stmt.executeQuery();
    std::list<std::string> revalidatedRequeueIds;
    while (rset.next()) {
      revalidatedRequeueIds.emplace_back(std::to_string(rset.columnUint64NoOpt("JOB_ID")));
    }
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectInactiveMountInActiveQueue);
    if (!revalidatedRequeueIds.empty()) {
      nrequeued =
        postgres::ArchiveJobQueueRow::requeueJobBatch(txn, m_transferStatus, revalidatedRequeueIds, m_page.isRepack);
    }
  }
  return nrequeued;
}

uint64_t DeadMountArchiveRecovery::replayCompletions(Transaction& txn) {
  // The completion replays. A single-copy job changes in place, and the statement checks the
  // mount and the status itself. That bucket holds user jobs only, because
  // buildConfirmedBuckets() sends every repack job to the repack bucket. The statement therefore
  // names the user table and the user status. A multi-copy job and a repack job go through the
  // settlement functions. The locks of their groups are already taken above, in the canonical
  // order, so these calls take them again at no cost. The guards in those functions make a
  // replay of a settled group do nothing, and a row that changed no longer matches.
  uint64_t ncompleted = 0;
  if (!m_confirmedSingleCopyIdList.empty()) {
    std::string sql = R"SQL(
        WITH TMP_INACTIVE_MOUNT_IDS(MOUNT_ID) AS (
          SELECT unnest(ARRAY[
      )SQL";
    sql += m_mountIdsArray + R"SQL( ]::BIGINT[]) AS MOUNT_ID
        )
        UPDATE ARCHIVE_ACTIVE_QUEUE a
        SET STATUS = :NEW_STATUS,
            LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
        FROM TMP_INACTIVE_MOUNT_IDS t
        WHERE a.MOUNT_ID = t.MOUNT_ID
          AND a.JOB_ID IN ()SQL";
    sql += m_confirmedSingleCopyIdList + R"SQL()
          AND a.STATUS = :OLD_STATUS
      )SQL";
    auto updStmt = txn.getConn().createStmt(sql);
    updStmt.bindString(":NEW_STATUS", to_string(ArchiveJobStatus::AJS_ToReportToUserForSuccess));
    updStmt.bindString(":OLD_STATUS", to_string(m_transferStatus));
    updStmt.executeNonQuery();
    ncompleted += updStmt.getNbAffectedRows();
  }
  if (!m_confirmedMultiCopy.empty()) {
    ncompleted += postgres::ArchiveJobQueueRow::updateMultiCopyJobSuccess(txn, m_confirmedMultiCopy);
  }
  if (!m_confirmedRepack.empty()) {
    ncompleted += postgres::ArchiveJobQueueRow::updateRepackJobSuccess(txn, m_confirmedRepack);
  }
  return ncompleted;
}

}  // namespace cta::schedulerdb
