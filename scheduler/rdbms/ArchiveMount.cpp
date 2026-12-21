/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/ArchiveMount.hpp"

#include "catalogue/TapeDrivesCatalogueState.hpp"
#include "common/dataStructures/TapeFile.hpp"
#include "common/exception/Exception.hpp"
#include "common/exception/NoSuchObject.hpp"
#include "common/log/TimingList.hpp"
#include "common/utils/Timer.hpp"
#include "common/utils/utils.hpp"
#include "scheduler/rdbms/postgres/ArchiveJobQueue.hpp"
#include "scheduler/rdbms/postgres/CommonQueueUtils.hpp"
#include "scheduler/rdbms/postgres/Transaction.hpp"

#include <algorithm>
#include <unordered_map>

namespace cta::schedulerdb {

const SchedulerDatabase::ArchiveMount::MountInfo& ArchiveMount::getMountInfo() {
  return mountInfo;
}

void ArchiveMount::setIsRepack(log::LogContext& lc) {
  if (mountInfo.mountType == common::dataStructures::MountType::ArchiveForRepack) {
    m_isRepack = true;
    lc.log(cta::log::INFO, "In ArchiveMount::setIsRepack(): Marked ArchiveMount for repack.");
  }
}

std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>>
ArchiveMount::getNextJobBatch(uint64_t filesRequested, uint64_t bytesRequested, log::LogContext& lc) {
  lc.log(cta::log::DEBUG, "Entering ArchiveMount::getNextJobBatch()");
  using queueType = common::dataStructures::JobQueueType;
  ArchiveJobStatus queriedJobStatus = (m_queueType == queueType::JobsToTransferForUser) ?
                                        ArchiveJobStatus::AJS_ToTransferForUser :
                                        ArchiveJobStatus::AJS_ToTransferForRepack;
  std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>> ret;
  {
    // new scope to destroy the transaction before recreating new one
    // (to get the connection back to pool)
    // start a new transaction
    cta::schedulerdb::Transaction txn(m_connPool, lc);
    // require tapePool named lock in order to minimise tapePool fragmentation of the rows
    txn.takeNamedLock(mountInfo.tapePool);
    cta::log::TimingList timings;
    cta::utils::Timer t;
    // using vector instead of list, since we can preallocate the size,
    // better cache locality for search/loop, faster insertion (less pointer manipulations)
    std::vector<std::unique_ptr<SchedulerDatabase::ArchiveJob>> retVector;
    cta::log::ScopedParamContainer params(lc);
    try {
      auto queuedJobs = postgres::ArchiveJobQueueRow::moveJobsToDbActiveQueue(txn,
                                                                              queriedJobStatus,
                                                                              mountInfo,
                                                                              bytesRequested,
                                                                              filesRequested,
                                                                              m_isRepack);
      timings.insertAndReset("mountUpdateBatchTime", t);
      params.add("MountID", mountInfo.mountId);
      retVector.reserve(filesRequested);
      // Fetch job info only in case there were jobs found and updated
      if (!queuedJobs.isEmpty()) {
        // Construct the return value
        // Precompute the maximum value before the loop
        common::dataStructures::TapeFile tpfile;
        auto maxBlockId = std::numeric_limits<decltype(tpfile.blockId)>::max();
        while (queuedJobs.next()) {
          auto job = m_jobPool->acquireJob();
          if (!job) {
            throw exception::Exception("In ArchiveMount::getNextJobBatch(): Failed to acquire job from pool.");
          }
          retVector.emplace_back(std::move(job));
          retVector.back()->initialize(queuedJobs, m_isRepack);
          auto& tapeFile = retVector.back()->tapeFile;
          tapeFile.fSeq = ++nbFilesCurrentlyOnTape;
          tapeFile.blockId = maxBlockId;
        }
        // Create/refresh the dead-mount heartbeat in the SAME transaction as the dispatch. A crash
        // between the move and a separate heartbeat write would otherwise leave active rows whose
        // mount has no discovery record, so dead-mount cleanup could never find them.
        postgres::updateMountQueueLastFetch(txn,
                                            mountInfo.mountId,
                                            true /* isActive */,
                                            m_isRepack,
                                            true /* isArchive */,
                                            false /* recordTelemetry: the dispatch owns this txn's telemetry */);
        // TESTING getNbRowsRetrieved()
        //txn.setRowCountForTelemetry(queuedJobs.getNbRowsRetrieved());
        txn.setRowCountForTelemetry(retVector.size());
        txn.commit();
        params.add("queuedJobCount", retVector.size());
        timings.insertAndReset("mountJobInitBatchTime", t);
        lc.log(cta::log::INFO,
               "In postgres::ArchiveJobQueueRow::moveJobsToDbActiveQueue: successfully queued to the DB.");
      } else {
        lc.log(cta::log::WARNING, "In postgres::ArchiveJobQueueRow::moveJobsToDbActiveQueue: no jobs queued.");
        txn.setRowCountForTelemetry(0);
        txn.commit();
        return ret;
      }
    } catch (exception::Exception& ex) {
      params.add(semconv::log::exceptionMessage, ex.getMessageValue());
      lc.log(cta::log::ERROR, "In postgres::ArchiveJobQueueRow::moveJobsToDbActiveQueue: failed to queue jobs.");
      txn.abort();
      throw;
    }
    // Convert vector to list (which is expected as return type)
    ret.assign(std::make_move_iterator(retVector.begin()), std::make_move_iterator(retVector.end()));
    cta::log::ScopedParamContainer logParams(lc);
    timings.insertAndReset("mountTransformBatchTime", t);
    timings.addToLog(logParams);
    lc.log(cta::log::INFO, "In ArchiveMount::getNextJobBatch(): Finished fetching new jobs for execution.");
  }
  return ret;
}

void ArchiveMount::reportTapeSessionState(common::dataStructures::TapeSessionState state, time_t reportTime) {
  using namespace common::dataStructures;
  DriveInfo driveInfo;
  driveInfo.driveName = mountInfo.drive;
  driveInfo.logicalLibrary = mountInfo.logicalLibrary;
  driveInfo.host = mountInfo.host;
  const auto session = mountInfo.makeTapeSessionReport(state);
  log::LogContext lc(m_RelationalDB.m_logger);
  m_RelationalDB.m_tapeDrivesState->reportDriveState(
    driveInfo,
    {.state = ReportedDriveState::Up, .tapeSession = session, .reportTime = reportTime},
    lc);
}

void ArchiveMount::setTapeSessionStats(const cta::tape::daemon::TapeTransferStats& stats) {
  // We just report the tape session statistics as instructed by the tape thread.
  // Reset the drive state.
  common::dataStructures::DriveInfo driveInfo;
  driveInfo.driveName = mountInfo.drive;
  driveInfo.logicalLibrary = mountInfo.logicalLibrary;
  driveInfo.host = mountInfo.host;

  ReportDriveStatsInputs inputs;
  inputs.reportTime = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  inputs.bytesTransferred = stats.dataVolume;
  inputs.filesTransferred = stats.filesCount;

  log::LogContext lc(m_RelationalDB.m_logger);
  m_RelationalDB.m_tapeDrivesState->updateDriveStatistics(driveInfo, inputs, lc);
}

uint64_t ArchiveMount::requeueJobBatch(const std::list<std::string>& jobIDsList, cta::log::LogContext& lc) const {
  // here we will do ALMOST the same as for ArchiveRdbJob::failTransfer for a bunch of jobs,
  // but it will not update the statistics on the number of retries as `failTransfer` does!
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  uint64_t nrows = 0;
  auto status = m_isRepack ? ArchiveJobStatus::AJS_ToTransferForRepack : ArchiveJobStatus::AJS_ToTransferForUser;

  try {
    nrows = postgres::ArchiveJobQueueRow::requeueJobBatch(txn, status, jobIDsList, m_isRepack);
    if (nrows != jobIDsList.size()) {
      cta::log::ScopedParamContainer params(lc);
      params.add("jobsToRequeue", jobIDsList.size());
      params.add("jobsRequeued", nrows);
      lc.log(cta::log::ERROR, "In schedulerdb::ArchiveMount::requeueJobBatch(): failed to requeue all jobs !");
    }
    txn.commit();
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERROR,
           "In schedulerdb::ArchiveMount::requeueJobBatch(): failed to update job status for failed task queue.");
    txn.abort();
    return 0;
  }
  return nrows;
}

void ArchiveMount::setJobBatchTransferred(std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>>& jobsBatch,
                                          log::LogContext& lc) {
  if (m_isRepack) {
    // Repack copies of one file settle as a (REPACK_REQUEST_ID, ARCHIVE_FILE_ID) group: the
    // whole group reaches ReadyForDeletion only when every copy has succeeded (docs: pgsched
    // failure-handling.md, "Who fails together").
    setRepackJobBatchTransferred(jobsBatch, lc);
    return;
  }
  std::vector<std::string> jobIDsList_single_copy;
  std::vector<std::string> jobIDsList_multi_copy;
  jobIDsList_single_copy.reserve(jobsBatch.size());
  jobIDsList_multi_copy.reserve(jobsBatch.size());
  auto jobsBatchItor = jobsBatch.begin();
  while (jobsBatchItor != jobsBatch.end()) {
    const auto& job = *jobsBatchItor;
    if (job->requestJobCount == 1) {
      jobIDsList_single_copy.emplace_back(std::to_string(job->jobID));
    } else {
      jobIDsList_multi_copy.emplace_back(std::to_string(job->jobID));
    }
    log::ScopedParamContainer(lc)
      .add("jobID", job->jobID)
      .add("tapeVid", job->tapeFile.vid)
      .add("archiveFileID", job->archiveFile.archiveFileID)
      .add("diskInstance", job->archiveFile.diskInstance)
      .add("archiveRequestId", job->archiveRequestId)
      .add("requestJobCount", job->requestJobCount)
      .log(log::INFO,
           "In schedulerdb::ArchiveMount::setJobBatchTransferred(): received a job to send to report queue.");
    jobsBatchItor++;
  }
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    auto totalRows = 0;
    // all jobs for which setJobBatchTransferred is called shall be reported as successful
    auto status = ArchiveJobStatus::AJS_ToReportToUserForSuccess;
    if (!jobIDsList_single_copy.empty()) {
      uint64_t nrows = 0;
      nrows = postgres::ArchiveJobQueueRow::updateJobStatus(txn, status, jobIDsList_single_copy);
      totalRows += nrows;
      if (nrows != jobIDsList_single_copy.size()) {
        log::ScopedParamContainer(lc)
          .add("updatedRows", nrows)
          .add("jobListSize", jobIDsList_single_copy.size())
          .log(log::ERROR,
               "In ArchiveMount::setJobBatchTransferred(): Failed to ArchiveJobQueueRow::updateJobStatus() for "
               "entire job list provided.");
      }
    }
    if (!jobIDsList_multi_copy.empty()) {
      uint64_t nrows = 0;
      nrows = postgres::ArchiveJobQueueRow::updateMultiCopyJobSuccess(txn, jobIDsList_multi_copy);
      totalRows += nrows;
      log::ScopedParamContainer(lc)
        .add("updatedRows", nrows)
        .add("jobListSize", jobIDsList_multi_copy.size())
        .log(log::INFO,
             "In ArchiveMount::setJobBatchTransferred(): Finished ArchiveJobQueueRow::updateJobStatus() for "
             "the job list provided.");
    }
    // Refresh the dead-mount heartbeat in THIS transaction (reusing its connection, and self-throttled
    // server-side by updateMountQueueLastFetch()'s 5s ON CONFLICT guard): a reporting-only mount must
    // stay discoverable, and opening a second transaction here could self-block a small pool.
    postgres::updateMountQueueLastFetch(
      txn,
      mountInfo.mountId,
      true /* isActive */,
      m_isRepack,
      true /* isArchive */,
      false /* recordTelemetry: this transaction's own statement owns its telemetry */);
    txn.setRowCountForTelemetry(totalRows);
    txn.commit();
    // After processing, return the job object to the job pool for re-use
    recycleTransferredJobs(jobsBatch, lc);
  } catch (exception::Exception& ex) {
    txn.abort();
    throw exception::Exception(
      "In schedulerdb::ArchiveMount::setJobBatchTransferred(): Failed to update job status for "
      "reporting. Aborting the transaction."
      + ex.getMessageValue());
  }
}

void ArchiveMount::setRepackJobBatchTransferred(std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>>& jobsBatch,
                                                log::LogContext& lc) {
  if (!m_isRepack) {
    throw exception::Exception("In ArchiveMount::setRepackJobBatchTransferred(): This method must not be used for "
                               "Archive mounts which are not repack.");
  }
  std::vector<std::string> jobIDsList;
  auto jobsBatchItor = jobsBatch.begin();
  while (jobsBatchItor != jobsBatch.end()) {
    jobIDsList.emplace_back(std::to_string((*jobsBatchItor)->jobID));
    log::ScopedParamContainer(lc)
      .add("jobID", (*jobsBatchItor)->jobID)
      .add("tapeVid", (*jobsBatchItor)->tapeFile.vid)
      .add("archiveFileID", (*jobsBatchItor)->archiveFile.archiveFileID)
      .add("diskInstance", (*jobsBatchItor)->archiveFile.diskInstance)
      .add("archiveRequestId", (*jobsBatchItor)->archiveRequestId)
      .add("requestJobCount", (*jobsBatchItor)->requestJobCount)
      .log(log::INFO,
           "In schedulerdb::ArchiveMount::setJobBatchTransferred(): received a job to send to report queue.");
    jobsBatchItor++;
  }
  // Repack copies of one file settle as a (REPACK_REQUEST_ID, ARCHIVE_FILE_ID) group: the
  // whole group reaches ReadyForDeletion only when every copy has succeeded (docs: pgsched
  // failure-handling.md, "Who fails together").
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    // all jobs for which setRepackJobBatchTransferred is called shall be reported as successful
    uint64_t nrows = 0;
    if (!jobIDsList.empty()) {
      nrows = postgres::ArchiveJobQueueRow::updateRepackJobSuccess(txn, jobIDsList);
    }
    log::ScopedParamContainer(lc)
      .add("updatedRows", nrows)
      .add("jobListSize", jobIDsList.size())
      .log(log::INFO, "In ArchiveMount::updateRepackJobSuccess(): Finished DB report for job list provided.");
    // Refresh the dead-mount heartbeat in THIS transaction (reused connection, server-side 5s
    // throttle); see setJobBatchTransferred().
    postgres::updateMountQueueLastFetch(
      txn,
      mountInfo.mountId,
      true /* isActive */,
      m_isRepack,
      true /* isArchive */,
      false /* recordTelemetry: this transaction's own statement owns its telemetry */);
    txn.commit();
    // After processing, return the job object to the job pool for re-use
    recycleTransferredJobs(jobsBatch, lc);
  } catch (exception::Exception& ex) {
    txn.abort();
    throw exception::Exception(
      "In schedulerdb::ArchiveMount::updateRepackJobSuccess(): Failed to update job status for "
      "reporting. Aborting the transaction."
      + ex.getMessageValue());
  }
}

void ArchiveMount::failTransferBatch(std::vector<cta::SchedulerDatabase::ArchiveJob*>& batch, log::LogContext& lc) {
  if (batch.empty()) {
    return;
  }

  std::vector<postgres::ArchiveJobQueueRow*> exceedUser, exceedRepack, requeueUser, requeueRepack;
  for (auto* dbJob : batch) {
    auto* rdbJob = dynamic_cast<ArchiveRdbJob*>(dbJob);
    if (!rdbJob) {
      throw exception::Exception("In ArchiveMount::failTransferBatch(): unexpected job type (not ArchiveRdbJob)");
    }
    auto* row = &rdbJob->m_jobRow;
    const bool exceed = row->totalRetries >= row->maxTotalRetries;
    if (exceed) {
      (rdbJob->isRepack ? exceedRepack : exceedUser).push_back(row);
    } else {
      (rdbJob->isRepack ? requeueRepack : requeueUser).push_back(row);
    }
  }

  {
    cta::log::ScopedParamContainer params(lc);
    params.add("batchSize", batch.size())
      .add("nExceededRetries", exceedUser.size() + exceedRepack.size())
      .add("nRequeued", requeueUser.size() + requeueRepack.size());
    lc.log(log::INFO, "In ArchiveMount::failTransferBatch(): processing failed archive job batch.");
  }

  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t totalRows = 0;
    totalRows += postgres::ArchiveJobQueueRow::failTransferBatchExceedRetries(txn, exceedUser, false);
    totalRows += postgres::ArchiveJobQueueRow::failTransferBatchExceedRetries(txn, exceedRepack, true);
    totalRows += postgres::ArchiveJobQueueRow::failTransferBatchRequeue(txn, requeueUser, false);
    totalRows += postgres::ArchiveJobQueueRow::failTransferBatchRequeue(txn, requeueRepack, true);
    // A mount reporting only failures is still alive: refresh its heartbeat in this transaction too.
    postgres::updateMountQueueLastFetch(
      txn,
      mountInfo.mountId,
      true /* isActive */,
      m_isRepack,
      true /* isArchive */,
      false /* recordTelemetry: this transaction's own statement owns its telemetry */);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbFailTransferBatchArchive);
    txn.setRowCountForTelemetry(totalRows);
    txn.commit();
  } catch (...) {
    txn.abort();
    throw;
  }

  // Remember (post-commit) which pending tables now hold rows pinned to this mount, so the
  // end-of-session releaseSameMountRequeues() knows whether and where to act.
  auto anyPinned = [](const std::vector<postgres::ArchiveJobQueueRow*>& rows) {
    return std::ranges::any_of(rows,
                               [](const auto* row) { return postgres::ArchiveJobQueueRow::keepsMountOnRequeue(*row); });
  };
  m_pinnedUserRequeues = m_pinnedUserRequeues || anyPinned(requeueUser);
  m_pinnedRepackRequeues = m_pinnedRepackRequeues || anyPinned(requeueRepack);
}

void ArchiveMount::releaseSameMountRequeues(log::LogContext& lc) {
  if (!m_pinnedUserRequeues && !m_pinnedRepackRequeues) {
    return;
  }
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t released = 0;
    if (m_pinnedUserRequeues) {
      released +=
        postgres::ArchiveJobQueueRow::releaseSameMountRequeues(txn, mountInfo.tapePool, mountInfo.mountId, false);
    }
    if (m_pinnedRepackRequeues) {
      released +=
        postgres::ArchiveJobQueueRow::releaseSameMountRequeues(txn, mountInfo.tapePool, mountInfo.mountId, true);
    }
    txn.commit();
    m_pinnedUserRequeues = false;
    m_pinnedRepackRequeues = false;
    cta::log::ScopedParamContainer params(lc);
    params.add("mountId", mountInfo.mountId).add("tapePool", mountInfo.tapePool).add("releasedJobs", released);
    lc.log(cta::log::INFO, "In ArchiveMount::releaseSameMountRequeues(): released same-mount retries for requeuing.");
  } catch (const exception::Exception& ex) {
    txn.abort();
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERROR,
           "In ArchiveMount::releaseSameMountRequeues(): failed to release pins; the dead-mount "
           "pending-queue cleanup will release them once this mount is classified dead.");
  }
}

void ArchiveMount::failReportBatch(std::vector<cta::SchedulerDatabase::ArchiveJob*>& batch, log::LogContext& lc) {
  // Called after FailedReportMoveToQueue: tape write and catalogue update succeeded, only the
  // scheduler-DB bookkeeping write failed; prepareFailReport() already bumped the counters.
  // Under-budget jobs get IS_REPORTING reset for another attempt; over-budget ones go terminal.
  // Repack always takes the exceed branch, which for it is the updateRepackJobSuccess() recovery,
  // safe on every attempt. The split is on isRepack and the counters, never reportType, which is
  // a stale NoReportRequired for every job here (docs: pgsched failure-handling.md, note 1).
  if (batch.empty()) {
    return;
  }

  std::vector<postgres::ArchiveJobQueueRow*> exceedUser, exceedRepack, requeueUser, requeueRepack;
  for (auto* dbJob : batch) {
    auto* rdbJob = dynamic_cast<ArchiveRdbJob*>(dbJob);
    if (!rdbJob) {
      throw exception::Exception("In ArchiveMount::failReportBatch(): unexpected job type (not ArchiveRdbJob)");
    }
    auto* row = &rdbJob->m_jobRow;
    const bool exceed = rdbJob->isRepack || (row->totalReportRetries >= row->maxReportRetries);
    if (exceed) {
      (rdbJob->isRepack ? exceedRepack : exceedUser).push_back(row);
    } else {
      (rdbJob->isRepack ? requeueRepack : requeueUser).push_back(row);
    }
  }

  {
    cta::log::ScopedParamContainer params(lc);
    params.add("batchSize", batch.size())
      .add("nTerminalFailures", exceedUser.size() + exceedRepack.size())
      .add("nRetryReport", requeueUser.size() + requeueRepack.size());
    lc.log(log::INFO, "In ArchiveMount::failReportBatch(): processing failed report batch.");
  }

  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t totalRows = 0;
    totalRows += postgres::ArchiveJobQueueRow::failReportBatchExceedRetries(txn, exceedUser, false);
    totalRows += postgres::ArchiveJobQueueRow::failReportBatchExceedRetries(txn, exceedRepack, true);
    totalRows += postgres::ArchiveJobQueueRow::failReportBatchRequeue(txn, requeueUser, false);
    totalRows += postgres::ArchiveJobQueueRow::failReportBatchRequeue(txn, requeueRepack, true);
    // A mount reporting only failures is still alive: refresh its heartbeat in this transaction too.
    postgres::updateMountQueueLastFetch(
      txn,
      mountInfo.mountId,
      true /* isActive */,
      m_isRepack,
      true /* isArchive */,
      false /* recordTelemetry: this transaction's own statement owns its telemetry */);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbFailReportBatchArchive);
    txn.setRowCountForTelemetry(totalRows);
    txn.commit();
  } catch (...) {
    txn.abort();
    throw;
  }
}

void ArchiveMount::recycleTransferredJobs(std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>>& jobsBatch,
                                          log::LogContext& lc) {
  try {
    for (auto& job : jobsBatch) {
      if (job->releaseToPool()) {
        // Prevent deletion via unique_ptr - correct handling here would be
        // to introduce custom deleter for the unique_ptr (would make recycleTransferredJobs obsolete),
        // but this would mean changing types all across the CTA code
        job.release();
      } else {
        // Let unique_ptr delete it
      }
    }
  } catch (const exception::Exception& ex) {
    cta::log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERROR,
           "In ArchiveMount::recycleTransferredJobs(): Failed to recycle all job objects for the job pool: ");
  }
  jobsBatch.clear();
}
}  // namespace cta::schedulerdb
