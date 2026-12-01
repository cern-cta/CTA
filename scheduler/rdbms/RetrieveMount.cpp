/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/RetrieveMount.hpp"

#include "catalogue/Catalogue.hpp"
#include "common/exception/Exception.hpp"
#include "common/exception/NotImplementedException.hpp"
#include "common/log/TimingList.hpp"
#include "common/utils/Timer.hpp"
#include "common/utils/utils.hpp"
#include "scheduler/rdbms/postgres/CommonQueueUtils.hpp"
#include "scheduler/rdbms/postgres/Transaction.hpp"

#include <algorithm>

namespace cta::schedulerdb {

const SchedulerDatabase::RetrieveMount::MountInfo& RetrieveMount::getMountInfo() {
  return mountInfo;
}

void RetrieveMount::setIsRepack(std::string_view defaultRepackVO, log::LogContext& lc) {
  m_isRepack = false;
  if (defaultRepackVO.empty()) {
    lc.log(cta::log::WARNING,
           "In RetrieveMount::setIsRepack(): no default repack VO found, no repack jobs will get picked up !");
  }
  if (mountInfo.vo == defaultRepackVO) {
    lc.log(cta::log::INFO, "In RetrieveMount::setIsRepack(): Marked RetrieveMount for repack.");
    m_isRepack = true;
  }
}

std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
RetrieveMount::getNextJobBatch(uint64_t filesRequested, uint64_t bytesRequested, log::LogContext& lc) {
  lc.log(cta::log::DEBUG, "Entering RetrieveMount::getNextJobBatch()");
  RetrieveJobStatus queriedJobStatus = RetrieveJobStatus::RJS_ToTransfer;
  std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>> ret;

  {
    // new scope to destroy the transaction before recreating new one
    // (to get the connection back to pool)
    // start a new transaction
    cta::schedulerdb::Transaction txn(m_connPool, lc);
    // require VID named lock in order to minimise tapePool fragmentation of the rows
    txn.takeNamedLock(mountInfo.vid);

    cta::log::TimingList timings;
    cta::utils::Timer t;
    std::vector<std::unique_ptr<SchedulerDatabase::RetrieveJob>> retVector;
    cta::log::ScopedParamContainer params(lc);
    try {
      // The transaction in hand is passed on: a nested connection acquisition here, while this
      // one is held and holds the VID named lock, can exhaust the connection pool and deadlock it
      auto noSpaceDiskSystemNamesMap = m_RelationalDB.getActiveSleepDiskSystemNames(txn, lc);
      std::vector<std::string> noSpaceDiskSystemNames;
      noSpaceDiskSystemNames.reserve(noSpaceDiskSystemNamesMap.size());
      for (const auto& pair : noSpaceDiskSystemNamesMap) {
        noSpaceDiskSystemNames.push_back(pair.first);
      }
      auto queuedJobs = postgres::RetrieveJobQueueRow::moveJobsToDbActiveQueue(txn,
                                                                               queriedJobStatus,
                                                                               mountInfo,
                                                                               noSpaceDiskSystemNames,
                                                                               bytesRequested,
                                                                               filesRequested,
                                                                               m_isRepack);
      timings.insertAndReset("mountUpdateBatchTime", t);
      params.add("MountID", mountInfo.mountId);
      lc.log(cta::log::INFO,
             "In postgres::RetrieveJobQueueRow::moveJobsToDbActiveQueue: successfully assigned Mount ID to DB jobs.");
      retVector.reserve(filesRequested);
      // Fetch job info only in case there were jobs found and updated
      if (!queuedJobs.isEmpty()) {
        while (queuedJobs.next()) {
          auto job = m_jobPool->acquireJob();
          if (!job) {
            throw exception::Exception("In RetrieveMount::getNextJobBatch(): Failed to acquire job from pool.");
          }
          retVector.emplace_back(std::move(job));
          retVector.back()->initialize(queuedJobs, m_isRepack);
        }
        // Create/refresh the dead-mount heartbeat in the SAME transaction as the dispatch. A crash
        // between the move and a separate heartbeat write would otherwise leave active rows whose
        // mount has no discovery record, so dead-mount cleanup could never find them.
        postgres::updateMountQueueLastFetch(txn,
                                            mountInfo.mountId,
                                            true /* isActive */,
                                            m_isRepack,
                                            false /* isArchive */);
        txn.setRowCountForTelemetry(queuedJobs.getNbRowsRetrieved());
        txn.commit();
        params.add("queuedJobCount", retVector.size());
        timings.insertAndReset("mountJobInitBatchTime", t);
        lc.log(cta::log::INFO,
               "In postgres::RetrieveJobQueueRow::moveJobsToDbActiveQueue: successfully queued to the DB.");
      } else {
        lc.log(cta::log::WARNING, "In postgres::RetrieveJobQueueRow::moveJobsToDbActiveQueue: no jobs queued.");
        txn.setRowCountForTelemetry(0);
        txn.commit();
        return ret;
      }
    } catch (exception::Exception& ex) {
      params.add(semconv::log::exceptionMessage, ex.getMessageValue());
      lc.log(
        cta::log::ERR,
        "In postgres::RetrieveJobQueueRow::moveJobsToDbActiveQueue: failed to queue jobs. Aborting the transaction.");
      txn.abort();
      throw;
    }
    // Convert vector to list (which is expected as return type)
    ret.assign(std::make_move_iterator(retVector.begin()), std::make_move_iterator(retVector.end()));
    cta::log::ScopedParamContainer logParams(lc);
    timings.insertAndReset("mountTransformBatchTime", t);
    timings.addToLog(logParams);
    lc.log(cta::log::INFO, "In RetrieveMount::getNextJobBatch(): Finished fetching new jobs for execution.");
  }
  return ret;
}

uint64_t RetrieveMount::requeueJobBatch(const std::list<std::string>& jobIDsList, cta::log::LogContext& lc) const {
  // here we will do ALMOST the same as for RetrieveRdbJob::failTransfer for a bunch of jobs,
  // but it will not update the statistics on the number of retries as `failTransfer` does!
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  uint64_t nrows = 0;
  try {
    nrows =
      postgres::RetrieveJobQueueRow::requeueJobBatch(txn, RetrieveJobStatus::RJS_ToTransfer, jobIDsList, m_isRepack);
    if (nrows != jobIDsList.size()) {
      cta::log::ScopedParamContainer params(lc);
      params.add("jobsToRequeue", jobIDsList.size());
      params.add("jobsRequeued", nrows);
      lc.log(cta::log::ERR, "In schedulerdb::RetrieveMount::requeueJobBatch(): failed to requeue all jobs !");
    }
    txn.commit();
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR,
           "In schedulerdb::RetrieveMount::requeueJobBatch(): failed to update job status for failed task queue.");
    txn.abort();
    return 0;
  }
  return nrows;
}

void RetrieveMount::requeueJobBatch(std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>& jobBatch,
                                    cta::log::LogContext& lc) {
  std::list<std::string> jobIDsList;
  for (const auto& job : jobBatch) {
    jobIDsList.push_back(std::to_string(job->jobID));
  }
  uint64_t njobs = RetrieveMount::requeueJobBatch(jobIDsList, lc);
  if (njobs != jobIDsList.size()) {
    // handle the case of failed bunch update of the jobs !
    std::string jobIDsString;
    for (const auto& piece : jobIDsList) {
      jobIDsString += piece + ",";
    }
    if (!jobIDsString.empty()) {
      jobIDsString.pop_back();
    }
    lc.log(cta::log::ERR,
           std::string("In RetrieveMount::requeueJobBatch(): Did not requeue all task jobs of "
                       "the queue, there was no space on disk or jobs got cancelled/deleted from the DB, "
                       "job IDs attempting to update were: ")
             + jobIDsString);
  }
}

void RetrieveMount::reportTapeSessionState(common::dataStructures::TapeSessionState state, time_t reportTime) {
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

void RetrieveMount::setTapeSessionStats(const cta::tape::daemon::TapeTransferStats& stats) {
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

void RetrieveMount::updateRetrieveJobStatusWrapper(const std::vector<std::string>& jobIDs,
                                                   cta::schedulerdb::RetrieveJobStatus newStatus,
                                                   log::LogContext& lc) {
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    cta::utils::Timer t;

    if (!jobIDs.empty()) {
      uint64_t nrows = schedulerdb::postgres::RetrieveJobQueueRow::updateJobStatus(txn, newStatus, jobIDs, m_isRepack);

      if (nrows != jobIDs.size()) {
        log::ScopedParamContainer(lc)
          .add("updatedRows", nrows)
          .add("jobListSize", jobIDs.size())
          .add("targetStatus", to_string(newStatus))
          .log(log::ERR,
               "In RetrieveMount::updateRetrieveJobStatusWrapper(): Failed to update all jobs to target status. "
               "Could be due to previous job cancellation.");
        // For some cancelled/deleted jobs (e.g. repack) which were cancelled and
        // do not exist anymore in the DB we need to ignore these errors.
        // This is why we are not aborting the txn here and letting it silently
        // ignore these cases.
        return;
      }
      // Refresh the dead-mount heartbeat in THIS transaction (reused connection, server-side 5s
      // throttle) so a reporting-only mount stays discoverable - see ArchiveMount's equivalent.
      postgres::updateMountQueueLastFetch(txn,
                                          mountInfo.mountId,
                                          true /* isActive */,
                                          m_isRepack,
                                          false /* isArchive */);
      txn.commit();
      log::ScopedParamContainer(lc)
        .add("rowUpdateCount", nrows)
        .add("rowUpdateTime", t.secs())
        .add("targetStatus", to_string(newStatus))
        .log(log::INFO, "In RetrieveMount::updateRetrieveJobStatusWrapper(): updated job statuses.");
    }
  } catch (const exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR,
           "In RetrieveMount::updateRetrieveJobStatusWrapper(): Exception while updating job status. Aborting "
           "transaction.");
    txn.abort();
  }
}

void RetrieveMount::setJobBatchTransferred(std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>& jobsBatch,
                                           log::LogContext& lc) {
  std::vector<std::string> jobIDs_success, jobIDs_repackSuccess, jobIDs_reportToUser;
  // This method will remove the rows of the jobs from the DB or update jobs to get reported to the disk buffer
  // we update/release the space reservation of the drive in the catalogue
  cta::DiskSpaceReservationRequest diskSpaceReservationRequest;
  jobIDs_success.reserve(jobsBatch.size());
  for (const auto& rdbJob : jobsBatch) {
    if (rdbJob->diskSystemName) {
      diskSpaceReservationRequest.addRequest(rdbJob->diskSystemName.value(), rdbJob->archiveFile.fileSize);
    }
    // Once we implement Repack we can compare mountInfo.vo with the defaultRepack VO of the scheduler
    if (m_isRepack) {
      // If the job is from a repack subrequest, we change its status (to report
      // for repack success).
      jobIDs_repackSuccess.push_back(std::to_string(rdbJob->jobID));
    } else if (rdbJob->retrieveRequest.retrieveReportURL.empty()) {
      // Set the user transfer request as successful (delete it).
      jobIDs_success.push_back(std::to_string(rdbJob->jobID));
    } else {
      // else we change its status (to report for transfer success).
      jobIDs_reportToUser.push_back(std::to_string(rdbJob->jobID));
    }
  }
  this->m_RelationalDB.m_catalogue.DriveState()->releaseDiskSpace(mountInfo.drive,
                                                                  mountInfo.mountId,
                                                                  diskSpaceReservationRequest,
                                                                  lc);
  if (!jobIDs_success.empty()) {
    updateRetrieveJobStatusWrapper(jobIDs_success, RetrieveJobStatus::ReadyForDeletion, lc);
  }
  if (!jobIDs_repackSuccess.empty()) {
    updateRetrieveJobStatusWrapper(jobIDs_repackSuccess, RetrieveJobStatus::RJS_ToReportToRepackForSuccess, lc);
  }
  if (!jobIDs_reportToUser.empty()) {
    updateRetrieveJobStatusWrapper(jobIDs_reportToUser, RetrieveJobStatus::RJS_ToReportToUserForSuccess, lc);
  }
  // The heartbeat is refreshed inside updateRetrieveJobStatusWrapper()'s own transaction above, so a
  // reporting-only mount stays discoverable without opening a separate connection here.
  // After processing - we free the memory object
  // in case the flush and DB update failed, we still want to clean the jobs from memory
  // (they need to be garbage collected in case of a crash)
  recycleTransferredJobs(jobsBatch, lc);
}

void RetrieveMount::addDiskSystemToSkip(const DiskSystemToSkip& diskSystemToSkip) {
  // This method is actually not being used anywhere, not even in the OStoreDB code - we should remove it
  throw cta::exception::NotImplementedException();
}

void RetrieveMount::putQueueToSleep(const std::string& diskSystemName, const uint64_t sleepTime, log::LogContext& lc) {
  if (!diskSystemName.empty()) {
    RelationalDB::DiskSleepEntry dse(sleepTime, std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()));
    // Called every time the disk system is found to be out of space, and each call restarts the
    // sleep window: the disk system wakes up sleepTime after the last call, not after the first
    // one. No process local lock is taken around this, the upsert being a single statement, and
    // such a lock could not serialise anything anyway, the table being written by every taped
    // process.
    cta::schedulerdb::Transaction txn(m_connPool, lc);
    try {
      m_RelationalDB.insertOrUpdateDiskSleepEntry(txn, diskSystemName, dse);
      txn.commit();
    } catch (const exception::Exception& ex) {
      cta::log::ScopedParamContainer params(lc);
      params.add(semconv::log::exceptionMessage, ex.getMessageValue());
      lc.log(cta::log::ERR,
             "In RetrieveMount::putQueueToSleep(): Exception while updating job status. Aborting "
             "transaction. ");
      txn.abort();
    }
  }
}

void RetrieveMount::failTransferBatch(std::vector<cta::SchedulerDatabase::RetrieveJob*>& batch, log::LogContext& lc) {
  if (batch.empty()) {
    return;
  }

  std::vector<postgres::RetrieveJobQueueRow*> exceedUser, exceedRepack, requeueUser, requeueRepack;
  for (auto* dbJob : batch) {
    auto* rdbJob = dynamic_cast<RetrieveRdbJob*>(dbJob);
    if (!rdbJob) {
      throw exception::Exception("In RetrieveMount::failTransferBatch(): unexpected job type (not RetrieveRdbJob)");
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
    lc.log(log::INFO, "In RetrieveMount::failTransferBatch(): processing failed retrieve job batch.");
  }

  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t totalRows = 0;
    if (!exceedUser.empty()) {
      totalRows += postgres::RetrieveJobQueueRow::failTransferBatchExceedRetries(txn, exceedUser, false);
    }
    if (!exceedRepack.empty()) {
      totalRows += postgres::RetrieveJobQueueRow::failTransferBatchExceedRetries(txn, exceedRepack, true);
    }
    if (!requeueUser.empty()) {
      totalRows += postgres::RetrieveJobQueueRow::failTransferBatchRequeue(txn, requeueUser, false);
    }
    if (!requeueRepack.empty()) {
      totalRows += postgres::RetrieveJobQueueRow::failTransferBatchRequeue(txn, requeueRepack, true);
    }
    // A mount reporting only failures is still alive: refresh its heartbeat in this transaction too.
    postgres::updateMountQueueLastFetch(txn, mountInfo.mountId, true /* isActive */, m_isRepack, false /* isArchive */);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbFailTransferBatchRetrieve);
    txn.setRowCountForTelemetry(totalRows);
    txn.commit();
  } catch (...) {
    txn.abort();
    throw;
  }

  // Remember (post-commit) which pending tables now hold rows pinned to this mount, so the
  // end-of-session releaseSameMountRequeues() knows whether and where to act.
  auto anyPinned = [](const std::vector<postgres::RetrieveJobQueueRow*>& rows) {
    return std::ranges::any_of(rows, [](const auto* row) {
      return postgres::RetrieveJobQueueRow::keepsMountOnRequeue(*row);
    });
  };
  m_pinnedUserRequeues = m_pinnedUserRequeues || anyPinned(requeueUser);
  m_pinnedRepackRequeues = m_pinnedRepackRequeues || anyPinned(requeueRepack);
}

void RetrieveMount::releaseSameMountRequeues(log::LogContext& lc) {
  if (!m_pinnedUserRequeues && !m_pinnedRepackRequeues) {
    return;
  }
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t released = 0;
    if (m_pinnedUserRequeues) {
      released += postgres::RetrieveJobQueueRow::releaseSameMountRequeues(txn, mountInfo.vid, mountInfo.mountId, false);
    }
    if (m_pinnedRepackRequeues) {
      released += postgres::RetrieveJobQueueRow::releaseSameMountRequeues(txn, mountInfo.vid, mountInfo.mountId, true);
    }
    txn.commit();
    m_pinnedUserRequeues = false;
    m_pinnedRepackRequeues = false;
    cta::log::ScopedParamContainer params(lc);
    params.add("mountId", mountInfo.mountId).add("vid", mountInfo.vid).add("releasedJobs", released);
    lc.log(cta::log::INFO, "In RetrieveMount::releaseSameMountRequeues(): released same-mount retries for requeuing.");
  } catch (const exception::Exception& ex) {
    txn.abort();
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR,
           "In RetrieveMount::releaseSameMountRequeues(): failed to release pins; the dead-mount "
           "pending-queue cleanup will release them once this mount is classified dead.");
  }
}

void RetrieveMount::recycleTransferredJobs(std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>& jobsBatch,
                                           log::LogContext& lc) {
  try {
    for (auto& job : jobsBatch) {
      if (job->releaseToPool()) {
        /* Prevent deletion via unique_ptr - correct handling here would be
           to introduce custom deleter for the unique_ptr
           (would make recycleTransferredJobs obsolete),
           but this would mean changing types all across the CTA code */
        job.release();
      } else {
        // Let unique_ptr delete it
      }
    }
  } catch (const exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR,
           "In RetrieveMount::recycleTransferredJobs(): Failed to recycle all job objects for the job pool.");
  }
  jobsBatch.clear();
}
}  // namespace cta::schedulerdb
