/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/RelationalDB.hpp"

#include "catalogue/Catalogue.hpp"
#include "catalogue/CatalogueItor.hpp"
#include "catalogue/TapeFileSearchCriteria.hpp"
#include "common/dataStructures/ArchiveFile.hpp"
#include "common/exception/Exception.hpp"
#include "common/exception/NotImplementedException.hpp"
#include "common/log/TimingList.hpp"
#include "common/process/threading/MutexLocker.hpp"
#include "common/utils/utils.hpp"
#include "rdbms/NullDbValue.hpp"
#include "scheduler/LogicalLibrary.hpp"
#include "scheduler/Scheduler.hpp"
#include "scheduler/rdbms/ArchiveRdbJob.hpp"
#include "scheduler/rdbms/ArchiveRequest.hpp"
#include "scheduler/rdbms/Helpers.hpp"
#include "scheduler/rdbms/RepackRequest.hpp"
#include "scheduler/rdbms/RetrieveRdbJob.hpp"
#include "scheduler/rdbms/RetrieveRequest.hpp"
#include "scheduler/rdbms/TapeMountDecisionInfo.hpp"
#include "scheduler/rdbms/postgres/ArchiveJobSummary.hpp"
#include "scheduler/rdbms/postgres/RepackRequestTracker.hpp"
#include "scheduler/rdbms/postgres/RetrieveJobSummary.hpp"
#include "scheduler/rdbms/postgres/Transaction.hpp"
#include "telemetry/metrics/SchedulerMetrics.hpp"

#include <charconv>
#include <chrono>
#include <map>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace cta {

RelationalDB::RelationalDB(const std::string& ownerId,
                           log::Logger& logger,
                           catalogue::Catalogue& catalogue,
                           const rdbms::Login& login,
                           const uint64_t nbConns)
    : m_ownerId(ownerId),
      m_connPool(login, nbConns),
      m_catalogue(catalogue),
      m_logger(logger) {
  m_tapeDrivesState = std::make_unique<TapeDrivesCatalogueState>(m_catalogue);
}

RelationalDB::~RelationalDB() = default;

void RelationalDB::waitSubthreadsComplete() {
  // This method is only used by unit tests so calling usleep() is good enough
  std::this_thread::sleep_for(std::chrono::seconds(1));
}

void RelationalDB::ping() {
  auto conn = m_connPool.getConn();
  try {
    // TO-DO: we might prefer to check schema version instead
    const auto names = conn.getTableNames();
    bool found_scheddb = false;
    for (auto& name : names) {
      if ("CTA_SCHEDULER" == name) {
        found_scheddb = true;
      }
    }
    conn.reset();
    if (!found_scheddb) {
      throw cta::exception::Exception("Did not find CTA_SCHEDULER table in the Postgres Scheduler DB.");
    }
  } catch (exception::Exception& ex) {
    conn.rollback();
    throw;
  }
}

std::optional<common::dataStructures::VirtualOrganization> RelationalDB::getDefaultRepackVo() {
  return m_catalogue.VO()->getDefaultVirtualOrganizationForRepack();
}

std::vector<std::string>
RelationalDB::queueArchive(std::vector<cta::common::dataStructures::ArchiveInsertQueueItem>& batch,
                           log::LogContext& lc) {
  std::vector<std::unique_ptr<schedulerdb::postgres::ArchiveJobQueueRow>> rowsToInsert;
  auto sqlconn = m_connPool.getConn();
  uint64_t totalJobCount = 0;
  for (auto& j : batch) {
    totalJobCount += j.copyToPoolMap.size();
  }
  rowsToInsert.reserve(totalJobCount);
  std::vector<uint32_t> groupIds;
  groupIds.reserve(totalJobCount);
  for (size_t i = 0; i < batch.size(); ++i) {
    auto& item = batch[i];

    // Construct the archive request object
    schedulerdb::ArchiveRequest aReq(sqlconn, lc);

    // Summarize all as an archiveFile
    common::dataStructures::ArchiveFile aFile;
    aFile.archiveFileID = item.archiveFileId;
    aFile.checksumBlob = item.request.checksumBlob;
    aFile.creationTime = std::numeric_limits<decltype(aFile.creationTime)>::min();
    aFile.reconciliationTime = 0;
    aFile.diskFileId = item.request.diskFileID;
    aFile.diskFileInfo = item.request.diskFileInfo;
    aFile.diskInstance = item.instanceName;
    aFile.fileSize = item.request.fileSize;
    aFile.storageClass = item.request.storageClass;
    aReq.setArchiveFile(aFile);

    aReq.setMountPolicy(item.mountPolicy);
    aReq.setArchiveReportURL(item.request.archiveReportURL);
    aReq.setArchiveErrorReportURL(item.request.archiveErrorReportURL);
    aReq.setRequester(item.request.requester);
    aReq.setSrcURL(item.request.srcURL);
    aReq.setEntryLog(item.request.creationLog);
    auto archiveRequestId = 0;  //bogus, will be assigned by DB insert itself
                                // cta::schedulerdb::postgres::ArchiveJobQueueRow::getNextArchiveRequestID(sqlconn);
    // Should be unreachable: stage 1 (Scheduler::resolveArchiveInsertCriteria()) resolves
    // copyToPoolMap via the catalogue, which throws a UserError of its own if a storage class has
    // no routes, before the item is ever enqueued into a batch. This is an invariant check on that
    // guarantee, not a per-request user error -- unlike OStoreDB::queueArchive() (where the same
    // exception type fails only the one request), throwing here fails the whole batch via
    // resolveArchiveBatch()'s catch block, since this loop runs once per item while building rows
    // for all of them.
    if (item.copyToPoolMap.empty()) {
      throw schedulerdb::ArchiveRequestHasNoCopies("In RelationalDB::queueArchive: the archive request has no copies");
    }
    for (auto& [key, value] : item.copyToPoolMap) {
      aReq.addJob(key,
                  value,
                  schedulerdb::ArchiveRequest::RETRIES_WITHIN_MOUNT,
                  schedulerdb::ArchiveRequest::TOTAL_RETRIES,
                  schedulerdb::ArchiveRequest::REPORT_RETRIES,
                  archiveRequestId);
    }

    std::vector<std::unique_ptr<schedulerdb::postgres::ArchiveJobQueueRow>> areqrows = aReq.returnRowsToInsert();
    for (size_t j = 0; j < areqrows.size(); ++j) {
      rowsToInsert.emplace_back(std::move(areqrows[j]));
      groupIds.emplace_back(i);
    }
  }
  uint64_t nrows = schedulerdb::postgres::ArchiveJobQueueRow::insertRequestBatch(sqlconn, rowsToInsert, groupIds);
  log::ScopedParamContainer params(lc);
  params.add("nrows", nrows);
  params.add("inputJobCount", totalJobCount);
  if (totalJobCount != nrows) {
    // Do NOT throw: the INSERT above committed immediately (implicit autocommit — PostgresConn only
    // supports AUTOCOMMIT_ON). Throwing here propagates to resolveArchiveBatch/failWholeBatch and
    // tells every client the request failed, while the rows are already durable in the queue —
    // a client retry then double-archives. Log ERR only; a real fix requires wrapping the INSERT
    // in an explicit Transaction so the count check can actually rollback on mismatch.
    lc.log(log::ERR, "In RelationalDB::queueArchive(): enqueued unexpected number of jobs !");
  }

  lc.log(log::INFO, "In RelationalDB::queueArchive(): enqueued archive.");

  // Both the dbClientOperationDuration and dbClientResponseReturnedRows telemetry set up by
  // insertRequestBatch()'s conn.setDbQuerySummary("insert archive") call are only actually emitted
  // from inside Conn::commit() -- without this explicit commit, the transaction still lands (via the
  // connection pool's own implicit commit when the connection is returned, a different, untelemetered
  // code path), but neither metric is ever recorded.
  sqlconn.setRowCountForTelemetry(nrows);
  sqlconn.commit();

  // The scheduler DB does not hand back a real per-request address the way the objectstore did;
  // "bogus" is kept only because callers still expect one string per request, matching
  // ArchiveRequest::getIdStr() (see its own comment), which the single-item queueArchive()
  // overload just below returns for the same reason. Built only now that the insert above is
  // confirmed to have succeeded, so a failed call never returns placeholder entries for requests
  // which were not actually inserted.
  return std::vector<std::string>(batch.size(), "bogus");
}

std::string RelationalDB::queueArchive(const std::string& instanceName,
                                       const cta::common::dataStructures::ArchiveRequest& request,
                                       const cta::common::dataStructures::ArchiveFileQueueCriteriaAndFileId& criteria,
                                       log::LogContext& lc) {
  // Construct the archive request object
  utils::Timer timeTotal;
  utils::Timer timeGetConn;
  auto sqlconn = m_connPool.getConn();
  log::ScopedParamContainer params(lc);
  params.add("connCountOnLoad", m_connPool.getNbConnsOnLoan());
  params.add("getConnTime", timeGetConn.secs());
  schedulerdb::ArchiveRequest aReq(sqlconn, lc);

  // Summarize all as an archiveFile
  common::dataStructures::ArchiveFile aFile;
  aFile.archiveFileID = criteria.fileId;
  aFile.checksumBlob = request.checksumBlob;
  aFile.creationTime = std::numeric_limits<decltype(aFile.creationTime)>::min();
  aFile.reconciliationTime = 0;
  aFile.diskFileId = request.diskFileID;
  aFile.diskFileInfo = request.diskFileInfo;
  aFile.diskInstance = instanceName;
  aFile.fileSize = request.fileSize;
  aFile.storageClass = request.storageClass;
  aReq.setArchiveFile(aFile);

  utils::Timer timeSetters;
  aReq.setMountPolicy(criteria.mountPolicy);
  aReq.setArchiveReportURL(request.archiveReportURL);
  aReq.setArchiveErrorReportURL(request.archiveErrorReportURL);
  aReq.setRequester(request.requester);
  aReq.setSrcURL(request.srcURL);
  aReq.setEntryLog(request.creationLog);
  params.add("timeSetters", timeSetters.secs());
  auto archiveRequestId = 0;  //bogus, will be assigned by DB insert itself
                              // cta::schedulerdb::postgres::ArchiveJobQueueRow::getNextArchiveRequestID(sqlconn);
  int count_jobs = 0;
  for (auto& [key, value] : criteria.copyToPoolMap) {
    count_jobs++;
    aReq.addJob(key,
                value,
                schedulerdb::ArchiveRequest::RETRIES_WITHIN_MOUNT,
                schedulerdb::ArchiveRequest::TOTAL_RETRIES,
                schedulerdb::ArchiveRequest::REPORT_RETRIES,
                archiveRequestId);
  }

  if (count_jobs == 0) {
    throw schedulerdb::ArchiveRequestHasNoCopies("In RelationalDB::queueArchive: the archive request has no copies");
  }

  utils::Timer timeInsert;

  aReq.insert();

  params.add("fileId", aFile.archiveFileID)
    .add("diskInstance", aFile.diskInstance)
    .add("diskFilePath", aFile.diskFileInfo.path)
    .add("diskFileId", aFile.diskFileId)
    .add("insertTime", timeInsert.secs())
    .add("totalTime", timeTotal.secs());
  lc.log(log::INFO, "In RelationalDB::queueArchive(): Finished enqueueing request.");
  return aReq.getIdStr();
}

std::map<std::string, std::list<common::dataStructures::ArchiveJob>, std::less<>> RelationalDB::getArchiveJobs() const {
  std::map<std::string, std::list<common::dataStructures::ArchiveJob>, std::less<>> ret;
  std::list<cta::common::dataStructures::ArchiveJob> archiveJobData = RelationalDB::getArchiveJobs(std::nullopt);
  for (auto job : archiveJobData) {
    ret[job.tapePool].push_back(job);
  }
  return ret;
}

rdbms::Rset RelationalDB::getArchiveJobRows(cta::rdbms::Conn& conn,
                                            common::dataStructures::QueueType queueType,
                                            const std::optional<std::string>& tapePoolName,
                                            bool repack) const {
  std::string tableName = "";
  if (repack) {
    tableName += "REPACK_";
  }
  tableName += "ARCHIVE_";
  tableName += toString(queueType);
  std::string sql = R"SQL(
    SELECT
      JOB_ID,
      TAPE_POOL,
      ARCHIVE_FILE_ID,
      COPY_NB,
      CREATION_TIME,
      ARCHIVE_REPORT_URL,
      ARCHIVE_ERROR_REPORT_URL,
      DISK_INSTANCE,
      DISK_FILE_ID,
      DISK_FILE_PATH,
      DISK_FILE_OWNER_UID,
      DISK_FILE_GID,
      SIZE_IN_BYTES,
      CHECKSUMBLOB,
      STORAGE_CLASS,
      SRC_URL,
      REQUESTER_NAME,
      REQUESTER_GROUP,
      FAILURE_LOG,
      REPORT_FAILURE_LOG,
      TOTAL_RETRIES,
      TOTAL_REPORT_RETRIES,
      MAX_REPORT_RETRIES
    FROM
  )SQL";

  sql += tableName;

  if (tapePoolName.has_value()) {
    sql += " WHERE TAPE_POOL = :TAPE_POOL";
  }
  auto stmt = conn.createStmt(sql);

  if (tapePoolName.has_value()) {
    stmt.bindString(":TAPE_POOL", tapePoolName.value());
  }

  return stmt.executeQuery();
}

std::list<cta::common::dataStructures::ArchiveJob>
RelationalDB::getArchiveJobs(const std::optional<std::string>& tapePoolName) const {
  std::list<cta::common::dataStructures::ArchiveJob> ret;
  auto conn = m_connPool.getConn();
  auto rset = RelationalDB::getArchiveJobRows(conn, common::dataStructures::QueueType::Pending, tapePoolName, false);

  while (rset.next()) {
    common::dataStructures::ArchiveJob job;

    // Extract tape pool
    job.tapePool = rset.columnString("TAPE_POOL");

    // Extract archive file ID and copy number
    job.archiveFileID = rset.columnUint64("ARCHIVE_FILE_ID");
    job.copyNumber = rset.columnUint64("COPY_NB");

    // Fill in the request fields
    job.request.creationLog.time = rset.columnUint64("CREATION_TIME");
    job.request.archiveReportURL = rset.columnString("ARCHIVE_REPORT_URL");
    job.request.archiveErrorReportURL = rset.columnString("ARCHIVE_ERROR_REPORT_URL");
    job.request.diskFileID = rset.columnString("DISK_FILE_ID");
    job.request.diskFileInfo.path = rset.columnString("DISK_FILE_PATH");
    job.request.diskFileInfo.owner_uid = rset.columnUint64("DISK_FILE_OWNER_UID");
    job.request.diskFileInfo.gid = rset.columnUint64("DISK_FILE_GID");
    job.request.fileSize = rset.columnUint64("SIZE_IN_BYTES");
    job.request.storageClass = rset.columnString("STORAGE_CLASS");
    job.request.srcURL = rset.columnString("SRC_URL");
    job.request.requester.name = rset.columnString("REQUESTER_NAME");
    job.request.requester.group = rset.columnString("REQUESTER_GROUP");

    // Extract checksum blob
    std::string checksumBlobStr = rset.columnBlob("CHECKSUMBLOB");

    ret.push_back(job);
  }

  return ret;
}

std::unique_ptr<SchedulerDatabase::IArchiveJobQueueItor>
RelationalDB::getArchiveJobQueueItor(const std::string& tapePoolName,
                                     common::dataStructures::JobQueueType queueType) const {
  throw cta::exception::NotImplementedException();
}

std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>>
RelationalDB::getNextArchiveJobsToReportBatch(uint64_t filesRequested, log::LogContext& lc) {
  // This method is not being used for repack which has a separate workflow !
  log::TimingList timings;
  cta::utils::Timer t;
  cta::log::ScopedParamContainer logParams(lc);
  std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>> ret;
  schedulerdb::Transaction txn(m_connPool, lc);
  // retrieve batch up to file limit
  std::list<schedulerdb::ArchiveJobStatus> statusList;
  statusList.emplace_back(schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForSuccess);
  statusList.emplace_back(schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForFailure);
  rdbms::Rset resultSet;
  try {
    resultSet = schedulerdb::postgres::ArchiveJobQueueRow::flagReportingJobsByStatus(txn, statusList, filesRequested);
    if (resultSet.isEmpty()) {
      lc.log(cta::log::INFO, "In RelationalDB::getNextArchiveJobsToReportBatch(): nothing to report.");
      return ret;
    }
    while (resultSet.next()) {
      // last parameter is false = signaling that this is not a repack workflow
      ret.emplace_back(std::make_unique<schedulerdb::ArchiveRdbJob>(m_connPool, resultSet, false));
    }
    txn.setRowCountForTelemetry(ret.size());
    txn.commit();
    timings.insertAndReset("fetchedArchiveJobs", t);
    timings.addToLog(logParams);
    lc.log(cta::log::INFO, "Successfully flagged jobs for reporting.");
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR, "In RelationalDB::getNextArchiveJobsToReportBatch(): failed to flagReportingJobsByStatus.");
    txn.abort();
    return ret;
  }
  lc.log(log::INFO, "In RelationalDB::getNextArchiveJobsToReportBatch(): Finished getting archive jobs for reporting.");
  return ret;
}

SchedulerDatabase::JobsFailedSummary RelationalDB::getArchiveJobsFailedSummary(log::LogContext& lc) {
  SchedulerDatabase::JobsFailedSummary ret;
  // Get the jobs from DB
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    lc.log(log::INFO, "In RelationalDB::getArchiveJobsFailedSummary(): STARTING ");
    auto rset = cta::schedulerdb::postgres::ArchiveJobSummaryRow::selectFailedJobSummary(txn);
    while (rset.next()) {
      ret.totalFiles += rset.columnUint64("JOBS_COUNT");
      ret.totalBytes += rset.columnUint64("JOBS_TOTAL_SIZE");
    }

    txn.setRowCountForTelemetry(rset.getNbRowsRetrieved());
    txn.commit();
  } catch (cta::exception::Exception& e) {
    std::string bt = e.backtrace();
    lc.log(log::ERR, "In RelationalDB::getArchiveJobsFailedSummary(): Exception thrown: " + bt);
    txn.abort();
  }
  return ret;
}

std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
RelationalDB::getNextRetrieveJobsToTransferBatch(const std::string& vid, uint64_t filesRequested, log::LogContext& lc) {
  throw cta::exception::NotImplementedException();
}

void RelationalDB::requeueRetrieveRequestJobs(std::list<cta::SchedulerDatabase::RetrieveJob*>& jobs,
                                              const std::string& toReportQueueAddress,
                                              log::LogContext& lc) {
  throw cta::exception::NotImplementedException();
}

std::string RelationalDB::blockRetrieveQueueForCleanup(const std::string& vid) {
  throw cta::exception::NotImplementedException();
}

void RelationalDB::unblockRetrieveQueueForCleanup(const std::string& vid) {
  throw cta::exception::NotImplementedException();
};

bool RelationalDB::trimEmptyToReportQueue(const std::string& queueName, log::LogContext& lc) {
  throw cta::exception::NotImplementedException();
}

void RelationalDB::setArchiveJobBatchReported(std::list<SchedulerDatabase::ArchiveJob*>& jobsBatch,
                                              log::TimingList& timingList,
                                              utils::Timer& t,
                                              log::LogContext& lc) {
  // This method is NOT being used for repack which has a separate workflow !
  // If job from a single copy archive request is done, we will delete it
  // For multi-copy we will proceed the same as it would not be in the list unless second copy succeeded
  // (which is ensured by the ArchiveMount when updating successfully transferred jobs)

  std::vector<std::string> jobIDsList_success;
  std::vector<std::string> jobIDsList_failure;
  // reserving space to avoid multiple re-allocations during emplace_back
  jobIDsList_success.reserve(jobsBatch.size());
  jobIDsList_failure.reserve(jobsBatch.size());
  auto jobsBatchItor = jobsBatch.begin();
  while (jobsBatchItor != jobsBatch.end()) {
    switch ((*jobsBatchItor)->reportType) {
      case SchedulerDatabase::ArchiveJob::ReportType::CompletionReport:
        jobIDsList_success.emplace_back(std::to_string((*jobsBatchItor)->jobID));
        break;
      case SchedulerDatabase::ArchiveJob::ReportType::FailureReport:
        jobIDsList_failure.emplace_back(std::to_string((*jobsBatchItor)->jobID));
        break;
      default:
        log::ScopedParamContainer(lc)
          .add("jobID", (*jobsBatchItor)->jobID)
          .add("archiveFileID", (*jobsBatchItor)->archiveFile.archiveFileID)
          .add("diskInstance", (*jobsBatchItor)->archiveFile.diskInstance)
          .log(cta::log::WARNING,
               "In schedulerdb::RelationalDB::setArchiveJobBatchReported(): Skipping handling of a reported job");
        jobsBatchItor++;
        continue;
    }
    log::ScopedParamContainer(lc)
      .add("jobID", (*jobsBatchItor)->jobID)
      .add("archiveRequestId", (*jobsBatchItor)->archiveRequestId)
      .add("requestJobCount", (*jobsBatchItor)->requestJobCount)
      .add("archiveFileID", (*jobsBatchItor)->archiveFile.archiveFileID)
      .add("diskInstance", (*jobsBatchItor)->archiveFile.diskInstance)
      .log(log::INFO,
           "In schedulerdb::RelationalDB::setArchiveJobBatchReported(): received a reported job for a "
           "status change to Failed or Completed.");
    jobsBatchItor++;
  }
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    cta::utils::Timer t2;
    uint64_t deletionCount = 0;
    uint64_t failedCount = 0;
    // false in the updateJobStatus calls below =  this is not repack workflow !!!
    if (!jobIDsList_success.empty()) {
      uint64_t nrows =
        schedulerdb::postgres::ArchiveJobQueueRow::updateJobStatus(txn,
                                                                   cta::schedulerdb::ArchiveJobStatus::ReadyForDeletion,
                                                                   jobIDsList_success);
      deletionCount = nrows;
      if (nrows != jobIDsList_success.size()) {
        log::ScopedParamContainer(lc)
          .add("successfulJobsDeleted", nrows)
          .add("jobListSize", jobIDsList_success.size())
          .log(log::ERR,
               "In RelationalDB::setArchiveJobBatchReported(): Failed to ArchiveJobQueueRow::updateJobStatus() "
               "for successful single copy job list provided.");
      }
    }
    if (!jobIDsList_failure.empty()) {
      uint64_t nrows =
        schedulerdb::postgres::ArchiveJobQueueRow::updateJobStatus(txn,
                                                                   cta::schedulerdb::ArchiveJobStatus::AJS_Failed,
                                                                   jobIDsList_failure);
      failedCount = nrows;
      if (nrows != jobIDsList_failure.size()) {
        log::ScopedParamContainer(lc)
          .add("failedJobsDeleted", nrows)
          .add("jobListSize", jobIDsList_failure.size())
          .log(log::ERR,
               "In RelationalDB::setArchiveJobBatchReported: Failed to ArchiveJobQueueRow::updateJobStatus() "
               "for failed single copy job list provided.");
      }
    }
    txn.setRowCountForTelemetry(deletionCount + failedCount);
    txn.commit();
    log::ScopedParamContainer(lc)
      .add("rowDeletionTime", t2.secs())
      .add("successfulJobsDeleted", deletionCount)
      .add("failedJobsDeleted", failedCount)
      .log(log::INFO,
           "RelationalDB::setArchiveJobBatchReported(): jobs reported to disk were deleted or moved to failed table in "
           "the DB.");

  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR,
           "In schedulerdb::RelationalDB::setArchiveJobBatchReported(): failed to update job status. "
           "Aborting the transaction.");
    txn.abort();
  }
  return;
}

void RelationalDB::failArchiveJobBatchReport(std::vector<SchedulerDatabase::ArchiveJob*>& batch, log::LogContext& lc) {
  if (batch.empty()) {
    return;
  }

  // Archive jobs reaching this point were fetched by getNextArchiveJobsToReportBatch(), which
  // only ever returns user jobs (repack reporting never goes through disk/EOS reporting) - no
  // isRepack bucketing needed here, unlike ArchiveMount::failReportBatch().
  std::vector<schedulerdb::postgres::ArchiveJobQueueRow*> exceed, requeue;
  for (auto* dbJob : batch) {
    auto* rdbJob = dynamic_cast<schedulerdb::ArchiveRdbJob*>(dbJob);
    if (!rdbJob) {
      throw exception::Exception(
        "In RelationalDB::failArchiveJobBatchReport(): unexpected job type (not ArchiveRdbJob)");
    }
    auto* row = &rdbJob->m_jobRow;
    const bool isExceed = (dbJob->reportType == SchedulerDatabase::ArchiveJob::ReportType::NoReportRequired
                           || row->totalReportRetries >= row->maxReportRetries);
    (isExceed ? exceed : requeue).push_back(row);
  }

  {
    cta::log::ScopedParamContainer params(lc);
    params.add("batchSize", batch.size()).add("nExceededRetries", exceed.size()).add("nRequeued", requeue.size());
    lc.log(log::INFO, "In RelationalDB::failArchiveJobBatchReport(): processing failed archive report batch.");
  }

  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    if (!requeue.empty()) {
      schedulerdb::postgres::ArchiveJobQueueRow::failReportBatchRequeue(txn, requeue, false);
    }
    if (!exceed.empty()) {
      schedulerdb::postgres::ArchiveJobQueueRow::failReportBatchExceedRetries(txn, exceed, false);
    }
    txn.commit();
  } catch (...) {
    txn.abort();
    throw;
  }
}

std::list<SchedulerDatabase::RetrieveQueueStatistics>
RelationalDB::getRetrieveQueueStatistics(const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria,
                                         const std::set<std::string>& vidsToConsider) {
  throw cta::exception::NotImplementedException();
}

void RelationalDB::clearStatisticsCache(const std::string& vid) {
  schedulerdb::Helpers::flushStatisticsCacheForVid(vid);
}

void RelationalDB::setStatisticsCacheConfig(const StatisticsCacheConfig& conf) {
  if (conf.retrieveQueueCacheMaxAgeSecs.has_value()) {
    schedulerdb::Helpers::setRetrieveQueueCacheMaxAgeSecs(conf.retrieveQueueCacheMaxAgeSecs.value());
  }
  if (conf.tapeCacheMaxAgeSecs.has_value()) {
    schedulerdb::Helpers::setTapeCacheMaxAgeSecs(conf.tapeCacheMaxAgeSecs.value());
  }
}

SchedulerDatabase::RetrieveRequestInfo
RelationalDB::queueRetrieve(cta::common::dataStructures::RetrieveRequest& rqst,
                            const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria,
                            const std::optional<std::string>& diskSystemName,
                            log::LogContext& lc) {
  utils::Timer timeTotal;
  auto rreqMutex = std::make_unique<cta::threading::Mutex>();
  cta::threading::MutexLocker rreqMutexLock(*rreqMutex);
  SchedulerDatabase::RetrieveRequestInfo ret;
  log::ScopedParamContainer(lc).add("diskSystemName", diskSystemName);
  std::string tfvids = "";
  try {
    // Get the best vid from the cache
    std::set<std::string, std::less<>> candidateVids;
    for (auto& tf : criteria.archiveFile.tapeFiles) {
      candidateVids.insert(tf.vid);
      tfvids += std::string(tf.vid);
    }
    lc.log(cta::log::DEBUG, "In RelationalDB::queueRetrieve(): starting. ");

    auto sqlconn = m_connPool.getConn();
    /* The current selectBestVid4Retrieve implementation makes
     * a query for every single file to the scheduler db summary stats
     * for existing queues, this is very inefficient !
     * to-do options: a) cache, b) query in batches and insert VIDs available in the info
     * about the archive file from the catalogue and decide on the best during the getNextJobBatch phase ! */
    ret.selectedVid = cta::schedulerdb::Helpers::selectBestVid4Retrieve(candidateVids, m_catalogue, sqlconn, false);

    uint8_t bestCopyNb = 0;
    for (auto& tf : criteria.archiveFile.tapeFiles) {
      if (tf.vid == ret.selectedVid) {
        bestCopyNb = tf.copyNb;
        // Appending the file size to the dstURL so that
        // XrootD will fail to retrieve if there is not enough free space
        // in the eos disk
        rqst.appendFileSizeToDstURL(tf.fileSize);
        break;
      }
    }

    // In order to queue the job, construct it first in memory.
    schedulerdb::RetrieveRequest rReq(sqlconn, lc);
    // the order of the following calls in important - we should rewise
    // the whole logic here and metadata object separation
    rReq.setActivityIfNeeded(rqst, criteria);
    ret.requestId = rReq.getIdStr();
    rReq.setSchedulerRequest(rqst);
    rReq.fillJobsSetRetrieveFileQueueCriteria(criteria);  // fills also m_jobs
    rReq.setActiveCopyNumber(bestCopyNb);
    rReq.setIsVerifyOnly(rqst.isVerifyOnly);
    rReq.setDiskSystemName(diskSystemName);
    rreqMutex.release();
    rReq.insert();
    log::ScopedParamContainer(lc)
      .add("totalTime", timeTotal.secs())
      .log(cta::log::INFO, "In RelationalDB::queueRetrieve(): Finished enqueueing request.");
    return ret;
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add("tfvids", tfvids)
      .add("ret.selectedVid", ret.selectedVid)
      .add("totalTime", timeTotal.secs())
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR, "In schedulerdb::RelationalDB::queueRetrieve(): failed to queue retrieve.");
    return ret;
  }
}

std::vector<std::string>
RelationalDB::queueRetrieve(std::vector<cta::common::dataStructures::RetrieveInsertQueueItem>& batch,
                            log::LogContext& lc) {
  // For opportunistic batching of user retrieve requests (Scheduler::queueRetrieve()), following the
  // same shape already used for repack's own bulk retrieve queueing (RepackRequest.cpp): build one
  // RetrieveJobQueueRow per item (VID selection included, same as the single-item overload above),
  // then insert them all in a single statement via RetrieveJobQueueRow::insertBatch(), rather than
  // one INSERT per item.
  utils::Timer timeTotal;
  auto sqlconn = m_connPool.getConn();

  // Pre-warm the tape status cache and the retrieve-queue-statistics cache for every candidate vid
  // across the whole batch in one call each, rather than letting each item's own
  // selectBestVid4Retrieve() call below lazily fetch cold/stale vids one at a time on this same
  // (single, leader) connection.
  std::set<std::string, std::less<>> allCandidateVids;
  for (auto& item : batch) {
    for (auto& tf : item.criteria.archiveFile.tapeFiles) {
      allCandidateVids.insert(tf.vid);
    }
  }
  cta::schedulerdb::Helpers::warmTapeStatusCache(allCandidateVids, m_catalogue);
  cta::schedulerdb::Helpers::warmRetrieveQueueStatisticsCache(allCandidateVids, sqlconn);

  std::vector<std::unique_ptr<schedulerdb::postgres::RetrieveJobQueueRow>> rowsToInsert;
  rowsToInsert.reserve(batch.size());

  for (auto& item : batch) {
    std::set<std::string, std::less<>> candidateVids;
    for (auto& tf : item.criteria.archiveFile.tapeFiles) {
      candidateVids.insert(tf.vid);
    }
    item.selectedVid = cta::schedulerdb::Helpers::selectBestVid4Retrieve(candidateVids, m_catalogue, sqlconn, false);

    uint8_t bestCopyNb = 0;
    for (auto& tf : item.criteria.archiveFile.tapeFiles) {
      if (tf.vid == item.selectedVid) {
        bestCopyNb = tf.copyNb;
        // Appending the file size to the dstURL so that XrootD will fail to retrieve if there is
        // not enough free space in the eos disk.
        item.request.appendFileSizeToDstURL(tf.fileSize);
        break;
      }
    }

    schedulerdb::RetrieveRequest rReq(sqlconn, lc);
    rReq.setActivityIfNeeded(item.request, item.criteria);
    rReq.setSchedulerRequest(item.request);
    rReq.fillJobsSetRetrieveFileQueueCriteria(item.criteria);  // fills also m_jobs
    rReq.setActiveCopyNumber(bestCopyNb);
    rReq.setIsVerifyOnly(item.request.isVerifyOnly);
    rReq.setDiskSystemName(item.diskSystemName);

    rowsToInsert.emplace_back(rReq.makeJobRow());
  }

  uint64_t nrows = schedulerdb::postgres::RetrieveJobQueueRow::insertBatch(sqlconn, rowsToInsert, /*isRepack=*/false);

  if (nrows != rowsToInsert.size()) {
    // Do NOT throw: INSERT already committed (implicit autocommit — same reasoning as queueArchive's
    // bulk overload). Throwing here would fail all clients for rows already in the queue.
    log::ScopedParamContainer(lc)
      .add("nrows", nrows)
      .add("inputRowCount", rowsToInsert.size())
      .log(log::ERR, "In RelationalDB::queueRetrieve(): enqueued unexpected number of retrieve jobs !");
  }

  log::ScopedParamContainer(lc)
    .add("nrows", nrows)
    .add("totalTime", timeTotal.secs())
    .log(log::INFO, "In RelationalDB::queueRetrieve(): Finished enqueueing batch.");

  // See the equivalent comment in queueArchive()'s bulk overload: without an explicit commit here,
  // the dbClientOperationDuration/dbClientResponseReturnedRows telemetry set up by insertBatch()'s
  // own conn.setDbQuerySummary() call is never emitted, even though the transaction itself still
  // lands via the connection pool's own implicit, untelemetered commit on return.
  sqlconn.setRowCountForTelemetry(nrows);
  sqlconn.commit();

  // Same placeholder convention as queueArchive()'s bulk overload: getIdStr() always returns
  // "bogus" too (see RetrieveRequest::getIdStr()'s own comment), so there's no need to call it once
  // per item just to build this.
  return std::vector<std::string>(batch.size(), "bogus");
}

void RelationalDB::cancelRetrieve(const std::string& instanceName,
                                  const cta::common::dataStructures::CancelRetrieveRequest& request,
                                  log::LogContext& lc) {
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t cancelledJobs = schedulerdb::postgres::RetrieveJobQueueRow::cancelRetrieveJob(txn, request.archiveFileID);
    log::ScopedParamContainer(lc)
      .add("archiveFileID", request.archiveFileID)
      .add("cancelledJobs", cancelledJobs)
      .log(log::INFO, "In RelationalDB::cancelRetrieve(): removing retrieve request from the queue");
    if (cancelledJobs != 1) {
      lc.log(cta::log::WARNING,
             "In RelationalDB::cancelRetrieve(): cancellation affected more than 1 job, check if that is expected !");
    }
    txn.commit();
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR,
           "In RelationalDB::cancelRetrieve(): failed to cancel retrieve job. Aborting the transaction.");
    txn.abort();
    throw;
  }
  return;
}

std::map<std::string, std::list<RetrieveRequestDump>> RelationalDB::getRetrieveRequests() const {
  throw cta::exception::NotImplementedException();
}

std::list<RetrieveRequestDump> RelationalDB::getRetrieveRequestsByVid(const std::string& vid) const {
  throw cta::exception::NotImplementedException();
}

std::list<RetrieveRequestDump> RelationalDB::getRetrieveRequestsByRequester(const std::string& vid) const {
  throw cta::exception::NotImplementedException();
}

void RelationalDB::deleteRetrieveRequest(const common::dataStructures::SecurityIdentity& requester,
                                         const std::string& remoteFile) {
  throw cta::exception::NotImplementedException();
}

void RelationalDB::cancelArchive(const common::dataStructures::DeleteArchiveRequest& request, log::LogContext& lc) {
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t cancelledJobs =
      schedulerdb::postgres::ArchiveJobQueueRow::cancelArchiveJob(txn, request.diskInstance, request.archiveFileID);
    log::ScopedParamContainer(lc)
      .add("archiveFileID", request.archiveFileID)
      .add("diskInstance", request.diskInstance)
      .add("cancelledJobs", cancelledJobs)
      .log(log::INFO, "In RelationalDB::cancelArchive(): removing archive request from the queue");
    if (cancelledJobs != 1) {
      lc.log(cta::log::WARNING,
             "In RelationalDB::cancelArchive(): cancellation affected more than 1 job, check if that is expected !");
    }
    txn.commit();
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR, "In RelationalDB::cancelArchive(): failed to cancel archive job. Aborting the transaction.");
    txn.abort();
    throw;
  }
  return;
}

void RelationalDB::deleteFailed(const std::string& objectId, log::LogContext& lc) {
  // Validate the entire ID before opening a transaction.
  std::string_view jobIdText;
  bool isArchive = false;
  bool isRepack = false;
  uint64_t jobID = 0;
  constexpr std::string_view archivePrefix = "a:";
  constexpr std::string_view retrievePrefix = "r:";
  constexpr std::string_view repackArchivePrefix = "ra:";
  constexpr std::string_view repackRetrievePrefix = "rr:";
  if (objectId.starts_with(archivePrefix)) {
    isArchive = true;
    jobIdText = std::string_view(objectId).substr(archivePrefix.size());
  } else if (objectId.starts_with(retrievePrefix)) {
    isArchive = false;
    jobIdText = std::string_view(objectId).substr(retrievePrefix.size());
  } else if (objectId.starts_with(repackArchivePrefix)) {
    isArchive = true;
    isRepack = true;
    jobIdText = std::string_view(objectId).substr(repackArchivePrefix.size());
  } else if (objectId.starts_with(repackRetrievePrefix)) {
    isArchive = false;
    isRepack = true;
    jobIdText = std::string_view(objectId).substr(repackRetrievePrefix.size());
  } else {
    throw exception::UserError("Invalid failed request object ID: " + objectId);
  }
  const auto [end, error] = std::from_chars(jobIdText.data(), jobIdText.data() + jobIdText.size(), jobID);
  if (error != std::errc() || end != jobIdText.data() + jobIdText.size()) {
    throw exception::UserError("Invalid failed request object ID: " + objectId);
  }

  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    uint64_t deletedJobs = 0;
    if (isArchive) {
      deletedJobs = schedulerdb::postgres::ArchiveJobQueueRow::deleteFailedArchiveJob(txn, jobID, isRepack);
    } else {
      deletedJobs = schedulerdb::postgres::RetrieveJobQueueRow::deleteFailedRetrieveJob(txn, jobID, isRepack);
    }
    log::ScopedParamContainer(lc)
      .add("jobID", jobID)
      .add("objectId", objectId)
      .add("deletedJobs", deletedJobs)
      .log(log::INFO, "In RelationalDB::deleteFailed(): removing failed job from the failed queue");
    if (deletedJobs != 1) {
      lc.log(cta::log::WARNING, "In RelationalDB::deleteFailed(): deletion unexpectedly affected more than 1 job !");
    }
    txn.commit();
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR, "In RelationalDB::deleteFailed(): failed to deletefailed job. Aborting the transaction.");
    txn.abort();
    throw;
  }
  return;
}

std::map<std::string, std::list<common::dataStructures::RetrieveJob>, std::less<>>
RelationalDB::getPendingRetrieveJobs() const {
  std::map<std::string, std::list<common::dataStructures::RetrieveJob>, std::less<>> ret;
  std::list<cta::common::dataStructures::RetrieveJob> ret_list = getPendingRetrieveJobs(std::nullopt);
  for (auto& job : ret_list) {
    std::string vid = "";

    if (!job.tapeCopies.empty()) {
      vid = job.tapeCopies.begin()->first;
    }
    ret[vid].push_back(job);
  }
  return ret;
}

std::list<cta::common::dataStructures::RetrieveJob>
RelationalDB::getPendingRetrieveJobs(const std::optional<std::string>& vid) const {
  std::list<cta::common::dataStructures::RetrieveJob> ret;
  // Get a connection
  auto conn = m_connPool.getConn();
  auto rset = getRetrieveJobRows(conn, common::dataStructures::QueueType::Pending, vid);

  while (rset.next()) {
    common::dataStructures::RetrieveJob job;
    std::string vid = rset.columnString("VID");

    // Fill in the request fields
    job.request.archiveFileID = rset.columnUint64("ARCHIVE_FILE_ID");
    job.request.creationLog.time = rset.columnUint64("CREATION_TIME");
    job.request.dstURL = rset.columnString("DST_URL");
    job.request.errorReportURL = rset.columnString("RETRIEVE_ERROR_REPORT_URL");
    job.request.diskFileInfo.path = rset.columnString("DISK_FILE_PATH");
    job.request.diskFileInfo.owner_uid = rset.columnUint64("DISK_FILE_OWNER_UID");
    job.request.diskFileInfo.gid = rset.columnUint64("DISK_FILE_GID");
    job.request.requester.name = rset.columnString("REQUESTER_NAME");
    job.request.requester.group = rset.columnString("REQUESTER_GROUP");

    // Fill in other fields
    job.fileSize = rset.columnUint64("SIZE_IN_BYTES");
    job.diskInstance = rset.columnString("DISK_INSTANCE");
    job.storageClass = rset.columnString("STORAGE_CLASS");
    job.diskFileId = rset.columnString("DISK_FILE_ID");

    // Extract checksum blob
    std::string checksumBlobStr = rset.columnBlob("CHECKSUMBLOB");

    // Create tape copy entry
    uint32_t copyNb = rset.columnUint32("COPY_NB");
    common::dataStructures::TapeFile tf;
    tf.vid = vid;
    tf.fSeq = 0;     // Not available in pending queue
    tf.blockId = 0;  // Not available in pending queue
    tf.fileSize = job.fileSize;
    tf.copyNb = copyNb;
    tf.creationTime = job.request.creationLog.time;
    tf.checksumBlob.deserialize(checksumBlobStr);

    job.tapeCopies[vid] = std::make_pair(copyNb, tf);

    ret.push_back(job);
  }

  return ret;
}

rdbms::Rset RelationalDB::getRetrieveJobRows(cta::rdbms::Conn& conn,
                                             common::dataStructures::QueueType queueType,
                                             const std::optional<std::string>& vid,
                                             bool repack) const {
  std::string tableName = "";
  if (repack) {
    tableName += "REPACK_";
  }
  tableName += "RETRIEVE_";
  tableName += toString(queueType);

  std::string sql = R"SQL(
  SELECT
      JOB_ID,
      VID,
      FSEQ,
      BLOCK_ID,
      ARCHIVE_FILE_ID,
      COPY_NB,
      SIZE_IN_BYTES,
      CREATION_TIME,
      DST_URL,
      RETRIEVE_ERROR_REPORT_URL,
      DISK_INSTANCE,
      DISK_FILE_ID,
      DISK_FILE_PATH,
      DISK_FILE_OWNER_UID,
      DISK_FILE_GID,
      CHECKSUMBLOB,
      STORAGE_CLASS,
      REQUESTER_NAME,
      REQUESTER_GROUP,
      DISK_INSTANCE,
      FAILURE_LOG,
      REPORT_FAILURE_LOG,
      TOTAL_RETRIES,
      TOTAL_REPORT_RETRIES,
      MAX_REPORT_RETRIES
    FROM
  )SQL";

  sql += tableName;

  bool hasWhere = false;
  if (vid.has_value()) {
    sql += hasWhere ? " AND VID = :VID" : " WHERE VID = :VID";
  }

  auto stmt = conn.createStmt(sql);

  if (vid.has_value()) {
    stmt.bindString(":VID", vid.value());
  }

  return stmt.executeQuery();
}

std::unique_ptr<SchedulerDatabase::IRetrieveJobQueueItor>
RelationalDB::getRetrieveJobQueueItor(const std::string& vid, common::dataStructures::JobQueueType queueType) const {
  throw cta::exception::NotImplementedException();
}

std::string RelationalDB::queueRepack(const SchedulerDatabase::QueueRepackRequest& repackRequest, log::LogContext& lc) {
  cta::utils::Timer t;
  auto rr = std::make_unique<cta::schedulerdb::RepackRequest>(m_connPool, m_catalogue, lc);
  rr->setVid(repackRequest.m_vid);
  rr->setType(repackRequest.m_repackType);
  rr->setBufferURL(repackRequest.m_repackBufferURL);
  rr->setMountPolicy(repackRequest.m_mountPolicy);
  rr->setNoRecall(repackRequest.m_noRecall);
  rr->setCreationLog(repackRequest.m_creationLog);
  rr->setMaxFilesToSelect(repackRequest.m_maxFilesToSelect);
  rr->setStorageClass(repackRequest.m_storageClass);
  rr->insert();
  lc.log(log::INFO, "RelationalDB::queueRepack() successfully queued request.");
  return rr->getIdStr();
}

//------------------------------------------------------------------------------
// RelationalDB::repackExists()
//------------------------------------------------------------------------------
bool RelationalDB::repackExists() {
  std::list<common::dataStructures::RepackInfo> repack_list = RelationalDB::fetchRepackInfo("all");
  if (repack_list.empty()) {
    return false;
  } else {
    return true;
  }
}

std::list<common::dataStructures::RepackInfo> RelationalDB::getRepackInfo() {
  return RelationalDB::fetchRepackInfo("all");
}

std::list<common::dataStructures::RepackInfo> RelationalDB::fetchRepackInfo(const std::string& vid) {
  log::LogContext lc(m_logger);
  lc.log(log::DEBUG, "In RelationalDB::getRepackInfo().");
  auto sqlconn = m_connPool.getConn();
  std::list<common::dataStructures::RepackInfo> ret;
  std::unordered_map<uint64_t, common::dataStructures::RepackInfo> repackMap;
  try {
    auto rset = cta::schedulerdb::postgres::RepackRequestTrackingRow::selectRepackRows(sqlconn, vid);
    while (rset.next()) {
      uint64_t reqId = rset.columnUint64NoOpt("REPACK_REQUEST_ID");
      if (!repackMap.contains(reqId)) {
        cta::schedulerdb::postgres::RepackRequestTrackingRow rrtrackrow(rset);
        auto rr = std::make_unique<cta::schedulerdb::RepackRequest>(m_connPool, m_catalogue, lc, rrtrackrow);
        repackMap[reqId] = std::move(rr->repackInfo);
      }
      // Now append the destination info for this VID
      try {
        auto& repackInfo = repackMap[reqId];
        common::dataStructures::RepackInfo::RepackDestinationInfo destInfo;
        destInfo.vid = rset.columnString("DESTINATION_VID");
        destInfo.files = rset.columnUint64NoOpt("DESTINATION_ARCHIVED_FILES");
        destInfo.bytes = rset.columnUint64NoOpt("DESTINATION_ARCHIVED_BYTES");
        repackInfo.destinationInfos.emplace_back(std::move(destInfo));
      } catch (cta::rdbms::NullDbValue&) {  // pass, the string was Null as there is no destination info
      }
    }
    for (auto& kv : repackMap) {
      ret.emplace_back(std::move(kv.second));
    }
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR, "In RelationalDB::getRepackInfo(): failed to get repack info.");
    throw;
  }
  sqlconn.commit();
  return ret;
}

common::dataStructures::RepackInfo RelationalDB::getRepackInfo(const std::string& vid) {
  auto result = RelationalDB::fetchRepackInfo(vid);
  if (result.empty()) {
    throw exception::UserError("No repack request found for VID: " + vid);
  }
  return result.front();
}

// this method now serve more as a delete repack method deleting all the jobs from queues which do not have active jobs
void RelationalDB::cancelRepack(const std::string& vid, log::LogContext& lc) {
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    // The tracking row is deleted and the ON DELETE CASCADE foreign keys remove every row in the
    // REPACK_* queue tables (cancelRepack() pre-locks them first - see its lock-order note). A still
    // running session's later statements against the deleted jobs are tolerated: its batch updates
    // and requeues simply match no rows (logged, as the mismatch could also mean disk problems), and
    // the repack report sweeps no longer find anything to transform or settle - which is the point.
    uint64_t cancelledRepackRequests = schedulerdb::postgres::RepackRequestTrackingRow::cancelRepack(txn, vid);
    log::ScopedParamContainer(lc).add("VID", vid);
    if (cancelledRepackRequests > 1) {
      lc.log(cta::log::WARNING,
             "In RelationalDB::cancelRepack(): deleted more than 1 request for this VID, please "
             "check if that is expected !");
    } else if (cancelledRepackRequests == 1) {
      lc.log(log::INFO, "In RelationalDB::cancelRepack(): deleted repack request.");
    } else if (cancelledRepackRequests == 0) {
      lc.log(cta::log::WARNING,
             "In RelationalDB::cancelRepack(): nothing to cancel, no repack request found for this VID.");
    }
    txn.setRowCountForTelemetry(cancelledRepackRequests);
    txn.commit();
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR,
           "In RelationalDB::cancelRepack(): failed to cancel repack request. Aborting the transaction.");
    txn.abort();
    throw;
  } catch (std::exception& ex) {
    lc.log(cta::log::ERR, std::string("In RelationalDB::cancelRepack(): unexpected std::exception: ") + ex.what());
    txn.abort();
    throw;
  } catch (...) {
    lc.log(cta::log::ERR, "In RelationalDB::cancelRepack(): unknown exception occurred. Aborting the transaction.");
    txn.abort();
    throw;
  }
}

cta::rdbms::Conn RelationalDB::getConn() {
  return m_connPool.getConn();
}

//------------------------------------------------------------------------------
// RelationalDB::RepackRequestPromotionStatistics::RepackRequestPromotionStatistics()
//------------------------------------------------------------------------------
RelationalDB::RepackRequestPromotionStatistics::RepackRequestPromotionStatistics(RelationalDB& parent)
    : m_parentdb(parent) {}

//------------------------------------------------------------------------------
// RelationalDB::RepackRequestPromotionStatistics::promotePendingRequestsForExpansion()
//------------------------------------------------------------------------------
auto RelationalDB::RepackRequestPromotionStatistics::promotePendingRequestsForExpansion(size_t requestCount,
                                                                                        log::LogContext& lc)
  -> PromotionToToExpandResult {
  lc.log(log::INFO,
         "RelationalDB::RepackRequestPromotionStatistics::promotePendingRequestsForExpansion() updating request to "
         "ToExpand state.");
  PromotionToToExpandResult ret;
  using Status = common::dataStructures::RepackInfo::Status;
  ret.pendingBefore = at(Status::Pending);
  ret.toExpandBefore = at(Status::ToExpand);
  schedulerdb::Transaction txn(m_parentdb.m_connPool, lc);
  try {
    txn.takeNamedLock("promotePendingRequestsForExpansion");
    auto nrows = schedulerdb::postgres::RepackRequestTrackingRow::updateRepackRequestForExpansion(txn, requestCount);
    txn.setRowCountForTelemetry(nrows);
    log::ScopedParamContainer(lc).add("updatedRows", nrows).add("requestCount", requestCount);
    if (nrows != requestCount) {
      lc.log(log::WARNING,
             "In RelationalDB::RepackRequestPromotionStatistics::promotePendingRequestsForExpansion(): updated less "
             "rows than specified requestCount. Check if this is expected.");
    }
    ret.promotedRequests = nrows;
    ret.pendingAfter = ret.pendingBefore - nrows;
    ret.toExpandAfter = ret.toExpandBefore + nrows;
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR,
           "In RelationalDB::RepackRequestPromotionStatistics::promotePendingRequestsForExpansion(): failed to update "
           "rows.");
    txn.abort();
  }
  txn.commit();
  return ret;
}

//------------------------------------------------------------------------------
// RelationalDB::populateRepackRequestsStatistics()
//------------------------------------------------------------------------------
void RelationalDB::populateRepackRequestsStatistics(SchedulerDatabase::RepackRequestStatistics& stats) {
  log::LogContext lc(m_logger);
  lc.log(log::INFO,
         "RelationalDB::populateRepackRequestsStatistics(): fetching repack tracking summary from Scheduler DB.");
  auto sqlconn = m_connPool.getConn();
  auto rSet = schedulerdb::postgres::RepackRequestTrackingRow::getRepackRequestStatistics(sqlconn);
  // Ensure existence of stats for important statuses
  using Status = common::dataStructures::RepackInfo::Status;
  for (auto s : {Status::Pending, Status::ToExpand, Status::Starting, Status::Running}) {
    stats[s] = 0;
  }
  while (rSet.next()) {
    auto& row = rSet;
    auto status = from_string<cta::schedulerdb::RepackJobStatus>(row.columnString("STATUS"));
    auto repackInfoStatus = common::dataStructures::RepackInfo::Status::Undefined;
    switch (status) {
      case cta::schedulerdb::RepackJobStatus::RRS_Pending:
        repackInfoStatus = common::dataStructures::RepackInfo::Status::Pending;
        break;
      case cta::schedulerdb::RepackJobStatus::RRS_ToExpand:
        repackInfoStatus = common::dataStructures::RepackInfo::Status::ToExpand;
        break;
      case cta::schedulerdb::RepackJobStatus::RRS_Starting:
        repackInfoStatus = common::dataStructures::RepackInfo::Status::Starting;
        break;
      case cta::schedulerdb::RepackJobStatus::RRS_Running:
        repackInfoStatus = common::dataStructures::RepackInfo::Status::Running;
        break;
      case cta::schedulerdb::RepackJobStatus::RRS_Complete:
        repackInfoStatus = common::dataStructures::RepackInfo::Status::Complete;
        break;
      case cta::schedulerdb::RepackJobStatus::RRS_Failed:
        repackInfoStatus = common::dataStructures::RepackInfo::Status::Failed;
        break;
      default:
        repackInfoStatus = common::dataStructures::RepackInfo::Status::Undefined;
        break;
    }
    stats[repackInfoStatus] += row.columnUint64("JOBS_COUNT");
  }
}

auto RelationalDB::getRepackStatisticsNoLock() -> std::unique_ptr<SchedulerDatabase::RepackRequestStatistics> {
  log::LogContext lc(m_logger);
  lc.log(
    log::INFO,
    "RelationalDB::getRepackStatisticsNoLock(): calling populateRepackRequestsStatistics() select call to the DB.");

  auto ret = std::make_unique<RelationalDB::RepackRequestPromotionStatistics>(*this);
  populateRepackRequestsStatistics(*ret);
  return ret;
}

auto RelationalDB::getRepackStatistics() -> std::unique_ptr<SchedulerDatabase::RepackRequestStatistics> {
  log::LogContext lc(m_logger);
  lc.log(log::WARNING,
         "RelationalDB::getRepackStatistics() calling getRepackStatisticsNoLock as no lock is taken anyway !");
  return getRepackStatisticsNoLock();
}

std::unique_ptr<SchedulerDatabase::RepackRequest> RelationalDB::getNextRepackJobToExpand() {
  log::LogContext lc(m_logger);
  lc.log(log::INFO, "In RelationalDB::getNextRepackJobToExpand(): marking one request as IS_EXPAND_STARTED.");
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock("getNextRepackJobToExpand");
  cta::schedulerdb::postgres::RepackRequestTrackingRow rrjtr;
  bool found = false;
  try {
    auto rset = schedulerdb::postgres::RepackRequestTrackingRow::markStartOfExpansion(txn);
    while (rset.next()) {
      found = true;
      rrjtr = cta::schedulerdb::postgres::RepackRequestTrackingRow(rset);
      log::ScopedParamContainer params(lc);
      params.add("row.vid", rrjtr.vid);
      params.add("row.bufferUrl", rrjtr.bufferUrl);
      lc.log(log::DEBUG, "In RelationalDB::getNextRepackJobToExpand(): RepackRequest row constructed.");
    }
    txn.setRowCountForTelemetry(rset.getNbRowsRetrieved());
    txn.commit();
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR, "In RelationalDB::getNextRepackJobToExpand(): failed to mark IS_EXPAND_STARTED.");
    txn.abort();
    return nullptr;
  }
  if (!found) {
    lc.log(log::DEBUG, "In RelationalDB::getNextRepackJobToExpand(): no repack request found, returning nullptr.");
    return nullptr;
  }
  lc.log(log::DEBUG, "In RelationalDB::getNextRepackJobToExpand(): finished marking IS_EXPAND_STARTED.");
  auto rreq = std::make_unique<schedulerdb::RepackRequest>(m_connPool, m_catalogue, lc, rrjtr);
  return rreq;
}

std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
RelationalDB::getNextRetrieveJobsToReportBatch(uint64_t filesRequested, log::LogContext& lc) {
  log::TimingList timings;
  cta::utils::Timer t;
  cta::log::ScopedParamContainer logParams(lc);
  std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>> ret;
  schedulerdb::Transaction txn(m_connPool, lc);
  // retrieve batch up to file limit
  std::list<schedulerdb::RetrieveJobStatus> statusList;
  statusList.emplace_back(schedulerdb::RetrieveJobStatus::RJS_ToReportToUserForSuccess);
  statusList.emplace_back(schedulerdb::RetrieveJobStatus::RJS_ToReportToUserForFailure);
  rdbms::Rset resultSet;
  try {
    resultSet = schedulerdb::postgres::RetrieveJobQueueRow::flagReportingJobsByStatus(txn, statusList, filesRequested);
    if (resultSet.isEmpty()) {
      lc.log(cta::log::INFO, "In RelationalDB::getNextRetrieveJobsToReportBatch(): nothing to report.");
      return ret;
    }
    while (resultSet.next()) {
      ret.emplace_back(std::make_unique<schedulerdb::RetrieveRdbJob>(m_connPool, resultSet, false));
    }
    txn.setRowCountForTelemetry(ret.size());
    txn.commit();
    timings.insertAndReset("fetchedRetrieveJobs", t);
    timings.addToLog(logParams);
    lc.log(cta::log::INFO, "Successfully flagged jobs for reporting.");
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR, "In RelationalDB::getNextRetrieveJobsToReportBatch(): failed to flagReportingJobsByStatus: ");
    txn.abort();
    return ret;
  }
  lc.log(log::INFO,
         "In RelationalDB::getNextRetrieveJobsToReportBatch(): Finished getting retrieve jobs for reporting.");
  return ret;
}

std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
RelationalDB::getRetrieveJobs(uint64_t filesRequested, bool fetchFailed, log::LogContext& lc) const {
  std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>> ret;
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    auto resultSet = schedulerdb::postgres::RetrieveJobQueueRow::getRetrieveJobs(txn, filesRequested, fetchFailed);
    if (resultSet.isEmpty()) {
      lc.log(cta::log::INFO, "In RelationalDB::getRetrieveJobs(): no jobs found.");
      return ret;
    }
    while (resultSet.next()) {
      // last parameter is false = signaling that this is not for a repack workflow
      ret.emplace_back(std::make_unique<schedulerdb::RetrieveRdbJob>(m_connPool, resultSet, false /* isRepack */));
    }
    txn.setRowCountForTelemetry(ret.size());
    txn.commit();
    lc.log(cta::log::INFO, "Successfully fetched jobs for unit test.");
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR, "In RelationalDB::getRetrieveJobs(): fetched retrieve jobs for unit test.");
    txn.abort();
    return ret;
  }
  return ret;
}

std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
RelationalDB::getNextRetrieveJobsFailedBatch(uint64_t filesRequested, log::LogContext& lc) {
  return getRetrieveJobs(filesRequested, true, lc);
}

std::unique_ptr<SchedulerDatabase::RepackReportBatch> RelationalDB::getNextRepackReportBatch(log::LogContext& lc) {
  lc.log(log::WARNING, "RelationalDB::getNextRepackReportBatch() dummy implementation !");
  return nullptr;
}

std::unique_ptr<SchedulerDatabase::RepackReportBatch>
RelationalDB::getNextSuccessfulRetrieveRepackReportBatch(log::LogContext& lc) {
  lc.log(log::INFO,
         "RelationalDB::getNextSuccessfulRetrieveRepackReportBatch(): starting job transformation and reporting.");
  cta::utils::Timer t;
  log::TimingList timings;
  std::unique_ptr<SchedulerDatabase::RepackReportBatch> ret;
  std::vector<schedulerdb::postgres::RepackRequestProgress> statUpdates;
  // The transform and the progress update share one transaction and commit together:
  // transformJobBatchToArchive() removes rows for good (no later batch revisits them), so a
  // separate commit before updateRepackRequestsProgress() could permanently lose this batch's
  // counter credit on a failure in between - the repack request would then never detect
  // completion. Atomicity relies on there being NO intermediate txn.commit(): commit() does not
  // re-BEGIN, so any statement after it would autocommit on its own.
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    // move all finished REPACK_RETRIEVE_ACTIVE_QUEUE to the REPACK_ARCHIVE_PENDING_QUEUE
    // return back statistics for:
    //   1) all retrieve rows moved to archive table
    //   2) all rearchive copies inserted additionally
    // 1)+2) = the total number of columns being queued to the REPACK_ARCHIVE_PENDING_QUEUE
    auto count_rset =
      schedulerdb::postgres::RetrieveJobQueueRow::transformJobBatchToArchive(txn, c_repackRetrieveReportBatchSize);
    auto count = 0;
    uint64_t retrievedTotal = 0;
    while (count_rset.next()) {
      schedulerdb::postgres::RepackRequestProgress update;
      update.reqId = count_rset.columnUint64("REPACK_REQUEST_ID");
      // RETRIEVED_FILES/BYTES come from the RETRIEVED_FILE_STATS CTE: every moved row genuinely
      // retrieved from tape (user-provided, never-mounted files excluded), independent of which
      // archive insert the copy fed. Deriving this from BASE_INSERTED_COUNT (as before) credited
      // zero for AddCopiesOnly - BASE_INSERT never fires there - and subtracting the
      // user-provided count from it underflowed the unsigned value, failing the BIGINT bind in
      // updateRepackRequestsProgress().
      update.retrievedFiles = count_rset.columnUint64("RETRIEVED_FILES");
      update.retrievedBytes = count_rset.columnUint64("RETRIEVED_BYTES");
      update.rearchiveCopyNbs = count_rset.columnUint64("ALTERNATE_INSERTED_COUNT");
      update.rearchiveBytes = count_rset.columnUint64("ALTERNATE_INSERTED_BYTES");
      // Archive jobs actually queued = BASE_INSERT + ALTERNATE_INSERT rows - never
      // retrievedFiles, which is unrelated to the number of archive rows produced: for
      // AddCopiesOnly BASE_INSERT never fires, so retrievedFiles + rearchiveCopyNbs would report
      // a 1-file recall queuing one archive job as two.
      auto baseInsertedFiles = count_rset.columnUint64("BASE_INSERTED_COUNT");
      auto baseInsertedBytes = count_rset.columnUint64("BASE_INSERTED_BYTES");
      count += update.retrievedFiles + baseInsertedFiles + update.rearchiveCopyNbs;
      retrievedTotal += update.retrievedFiles;
      log::ScopedParamContainer params(lc);
      params.add("repackRequestId", update.reqId);
      params.add("retrievedFiles", update.retrievedFiles);
      params.add("retrievedBytes", update.retrievedBytes);
      params.add("rearchiveCopyNbs", update.rearchiveCopyNbs);
      params.add("rearchiveBytes", update.rearchiveBytes);
      params.add("totalToBeArchivedFiles", baseInsertedFiles + update.rearchiveCopyNbs);
      params.add("totalToBeArchivedBytes", baseInsertedBytes + update.rearchiveBytes);
      lc.log(cta::log::INFO,
             "In RelationalDB::getNextSuccessfulRetrieveRepackReportBatch(): Successfully transformed repack retrieve "
             "rows to archive queue table.");
      statUpdates.emplace_back(update);
    }
    timings.insertAndReset("movedRetrieveRepackJobs", t);
    log::ScopedParamContainer params(lc);
    timings.addToLog(params);

    if (statUpdates.empty()) {
      // Nothing was moved, so there is nothing to report back either - commit (a no-op write-wise)
      // and return, without opening a second statement for updateRepackRequestsProgress().
      txn.setRowCountForTelemetry(count);
      txn.commit();
      lc.log(cta::log::INFO,
             "In RelationalDB::getNextSuccessfulRetrieveRepackReportBatch(): no Repack Retrieve jobs finished, nothing "
             "to archive.");
      return ret;
    }

    // report back to the REPACK_REQUEST_TRACKING table, in the same transaction as the transform above
    auto vidrset = schedulerdb::postgres::RepackRequestTrackingRow::updateRepackRequestsProgress(txn, statUpdates);
    while (vidrset.next()) {}
    log::ScopedParamContainer progressParams(lc);
    progressParams.add("updatedRepackRequests", vidrset.getNbRowsRetrieved());
    lc.log(cta::log::INFO,
           "In RelationalDB::getNextSuccessfulRetrieveRepackReportBatch(): updated repack request progress after "
           "converting jobs to archive jobs.");

    txn.setRowCountForTelemetry(count + vidrset.getNbRowsRetrieved());
    txn.commit();
    if (retrievedTotal > 0 && cta::telemetry::metrics::ctaSchedulerRepackReportCount) {
      cta::telemetry::metrics::ctaSchedulerRepackReportCount->Add(
        retrievedTotal,
        {
          {cta::semconv::attr::kCtaRepackReportType, cta::semconv::attr::CtaRepackReportTypeValues::kRetrieveSuccess}
      });
    }
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR,
           "In RelationalDB::getNextSuccessfulRetrieveRepackReportBatch(): failed to transform retrieve jobs to "
           "archive jobs and/or update repack request progress - rolling back both: ");
    txn.abort();
  }
  // return empty report batch since the rest of the original OStoreDB logic is not needed here
  return ret;
}

bool RelationalDB::deleteDiskFiles(const std::unordered_set<std::string>& jobSrcUrls, log::LogContext& lc) {
  struct PendingDeletion {
    std::unique_ptr<cta::disk::AsyncDiskFileRemover> remover;
    std::string jobUrl;
  };

  std::vector<PendingDeletion> pendingDeletions;
  pendingDeletions.reserve(jobSrcUrls.size());

  bool success = true;

  cta::disk::AsyncDiskFileRemoverFactory removerFactory;

  // Start all deletions.
  for (const auto& jobUrl : jobSrcUrls) {
    try {
      auto remover =
        std::unique_ptr<cta::disk::AsyncDiskFileRemover>(removerFactory.createAsyncDiskFileRemover(jobUrl));

      // Only store the remover if the operation was successfully started.
      remover->asyncDelete();

      pendingDeletions.push_back(PendingDeletion {std::move(remover), jobUrl});

      log::ScopedParamContainer(lc)
        .add("jobUrl", jobUrl)
        .log(
          log::DEBUG,
          "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Started asynchronous deletion of disk file.");
    } catch (const cta::exception::Exception& ex) {
      const bool fileNotFound = ex.getMessageValue().find("No such file or directory") != std::string::npos;

      log::ScopedParamContainer params(lc);
      params.add("jobUrl", jobUrl).add(semconv::log::exceptionMessage, ex.getMessageValue());

      if (fileNotFound) {
        // Deletion is idempotent: an absent file is already deleted.
        params.log(log::WARNING,
                   "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Disk file was already absent when "
                   "deletion was started.");
      } else {
        params.log(log::ERR,
                   "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Failed to start asynchronous "
                   "disk-file deletion.");
        success = false;
      }
    }
  }

  // Wait for every deletion that was successfully started.
  for (auto& deletion : pendingDeletions) {
    try {
      deletion.remover->wait();

      log::ScopedParamContainer(lc)
        .add("jobUrl", deletion.jobUrl)
        .log(log::INFO,
             "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Successfully deleted disk file.");

    } catch (const cta::exception::Exception& ex) {
      const bool fileNotFound = ex.getMessageValue().find("No such file or directory") != std::string::npos;

      log::ScopedParamContainer params(lc);
      params.add("jobUrl", deletion.jobUrl).add(semconv::log::exceptionMessage, ex.getMessageValue());

      if (fileNotFound) {
        // Another process may have deleted it after asyncDelete() started.
        params.log(log::WARNING,
                   "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Disk file was already absent while "
                   "waiting for deletion.");
      } else {
        params.log(
          log::ERR,
          "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Asynchronous disk-file deletion failed.");
        success = false;
      }
    }
  }

  return success;
}

// Candidate for renaming in the future to e.g. processNextSuccessfulArchiveRepackReportBatch
std::unique_ptr<SchedulerDatabase::RepackReportBatch>
RelationalDB::getNextSuccessfulArchiveRepackReportBatch(log::LogContext& lc) {
  lc.log(log::INFO,
         "RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): deleting successfully processed job rows and "
         "collecting statistics.");
  cta::utils::Timer t;
  log::TimingList timings;
  std::unique_ptr<SchedulerDatabase::RepackReportBatch> ret;
  schedulerdb::Transaction txn(m_connPool, lc);
  std::vector<std::string> jobIDs;
  std::unordered_set<std::string> jobSrcUrls;
  std::vector<schedulerdb::postgres::RepackRequestProgress> statUpdates;
  std::vector<std::string> repackBufferUrlsToDelete;
  std::unordered_set<std::string> vidsToMarkDirty;
  // The row move (claim + delete from REPACK_ARCHIVE_ACTIVE_QUEUE), the counter update, and the
  // completeness/status recomputation they trigger now commit together, in this one transaction.
  // This used to be up to three separate commits with deleteDiskFiles() sandwiched in between, so
  // a crash between any of them left rows durably removed from the active queue with their counts
  // never applied - permanently short, since nothing ever revisits an already-deleted row to
  // re-apply a missed count, and a repack request whose counters can never reach
  // totalFilesToArchive never completes. deleteDiskFiles() and the buffer-directory rmdir() both
  // run after this commit instead: neither is a DB operation, so neither needs to share this
  // transaction, and running them before the counters were durable bought nothing - both already
  // just log a warning and move on if they fail, independently of the (by then committed) DB
  // state.
  try {
    // We pick up only jobs which are in ReadyForDeletion status (i.e. all copies were moved to tape).
    auto batch_rset = schedulerdb::postgres::ArchiveJobQueueRow::getNextSuccessfulArchiveRepackReportBatch(
      txn,
      c_repackArchiveReportBatchSize);
    while (batch_rset.next()) {
      jobIDs.emplace_back(batch_rset.columnString("JOB_ID"));
      jobSrcUrls.insert(batch_rset.columnString("SRC_URL"));
    }
    uint64_t nrows = batch_rset.getNbRowsRetrieved();

    if (!jobIDs.empty()) {
      auto count_rset = schedulerdb::postgres::ArchiveJobQueueRow::deleteSuccessfulRepackArchiveJobBatch(txn, jobIDs);
      auto count = 0;
      while (count_rset.next()) {
        schedulerdb::postgres::RepackRequestProgress update;
        update.reqId = count_rset.columnUint64("REPACK_REQUEST_ID");
        update.vid = count_rset.columnString("VID");
        update.archivedFiles = count_rset.columnUint64("ARCHIVED_COUNT");
        update.archivedBytes = count_rset.columnUint64("ARCHIVED_BYTES");
        count += update.archivedFiles;
        log::ScopedParamContainer params(lc);
        params.add("repackRequestId", update.reqId);
        params.add("archivedFiles", update.archivedFiles);
        params.add("archivedBytes", update.archivedBytes);
        lc.log(
          cta::log::INFO,
          "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Successfully deleted finished archive jobs.");
        statUpdates.emplace_back(update);
      }
      timings.insertAndReset("deletedArchiveRepackJobs", t);

      if (!statUpdates.empty()) {
        // report back to the REPACK_REQUEST_TRACKING table
        auto vidrset = schedulerdb::postgres::RepackRequestTrackingRow::updateRepackRequestsProgress(txn, statUpdates);
        while (vidrset.next()) {
          // Get the repack request VID for which files were deleted !
          // PS: the deletion from the catalogue was handled by the Scheduler before,
          // PPS: the deletion of the temporary file from EOS disk, and the catalogue's
          // setTapeDirty() call, are both handled further below, after this transaction commits -
          // setTapeDirty() is a separate system's call, not part of this transaction: it cannot be
          // rolled back together with it, it cannot be retried by just retrying this one, and
          // running it here, before commit, would extend this transaction's lock hold by however
          // long that call takes and let one VID's exception roll back every other VID's already-
          // computed progress in this same batch for no reason connected to them.
          std::string repack_vid = vidrset.columnString("VID");
          std::string repack_buffer_path = vidrset.columnString("BUFFER_URL") + "/" + repack_vid;
          vidsToMarkDirty.insert(repack_vid);
          bool isCompleteStatusChanged = vidrset.columnBool("IS_COMPLETE_CHANGED");
          if (isCompleteStatusChanged) {
            repackBufferUrlsToDelete.push_back(repack_buffer_path);
            log::ScopedParamContainer(lc)
              .add("isCompleteStatusChanged", isCompleteStatusChanged)
              .add("repackBufferUrlsToDelete", repack_buffer_path)
              .log(
                cta::log::DEBUG,
                "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): pushing back repackBufferUrlsToDelete.");
          }
        }
        log::ScopedParamContainer params(lc);
        params.add("updatedRepackRequests", vidrset.getNbRowsRetrieved());
        nrows += count + vidrset.getNbRowsRetrieved();
        lc.log(cta::log::INFO,
               "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Updated Repack progress statistics.");
      } else {
        lc.log(
          cta::log::INFO,
          "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): No Repack progress statistics collected.");
        nrows += count;
      }
    }
    txn.setRowCountForTelemetry(nrows);
    txn.commit();
    if (!jobIDs.empty() && cta::telemetry::metrics::ctaSchedulerRepackReportCount) {
      cta::telemetry::metrics::ctaSchedulerRepackReportCount->Add(
        jobIDs.size(),
        {
          {cta::semconv::attr::kCtaRepackReportType, cta::semconv::attr::CtaRepackReportTypeValues::kArchiveSuccess}
      });
    }
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR,
           "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Failed to move jobs and update repack "
           "request statistics.");
    txn.abort();
    return ret;
  }

  if (statUpdates.empty()) {
    // Nothing moved, or nothing changed enough to update progress - no disk work needed either.
    return ret;
  }

  // ------------------------------------------
  // marking the affected tapes dirty in the catalogue
  // ------------------------------------------
  // Best-effort, same as deleteDiskFiles()/the buffer rmdir() below: the scheduler progress this
  // batch computed is already durable at this point regardless of what happens here, and nothing
  // about marking a tape dirty can be meaningfully retried by replaying this whole function - a
  // failure here is logged and left for the operator, not retried inline.
  for (const auto& vid : vidsToMarkDirty) {
    try {
      this->m_catalogue.Tape()->setTapeDirty(vid);
    } catch (const cta::exception::Exception& ex) {
      log::ScopedParamContainer(lc)
        .add("vid", vid)
        .add(semconv::log::exceptionMessage, ex.getMessageValue())
        .log(cta::log::WARNING,
             "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): failed to mark tape dirty in the "
             "catalogue.");
    }
  }

  // ------------------------------------------
  // calling the deletion for the jobSrcUrls
  // ------------------------------------------
  if (!deleteDiskFiles(jobSrcUrls, lc)) {
    lc.log(cta::log::WARNING,
           "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): Failed to delete files from disk, the files "
           "will stay present until the operator removes them manually !");
  }
  // check if status is Failed or Complete and delete the disk directory for this repack in such a case
  for (auto& bufferURL : repackBufferUrlsToDelete) {
    //Repack Request is complete, delete the directory in the buffer
    cta::disk::DirectoryFactory directoryFactory;
    std::unique_ptr<cta::disk::Directory> directory;
    try {
      directory.reset(directoryFactory.createDirectory(bufferURL));
      directory->rmdir();
      log::ScopedParamContainer(lc)
        .add("bufferURL", bufferURL)
        .log(log::INFO,
             "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): deleted the repack buffer directory");
    } catch (const cta::exception::Exception&) {
      log::ScopedParamContainer(lc)
        .add("bufferURL", bufferURL)
        .log(
          log::WARNING,
          "In RelationalDB::getNextSuccessfulArchiveRepackReportBatch(): failed to remove the repack buffer directory");
    }
  }
  // return empty report batch since the rest of the OStoreDB machinery is not needed here
  return ret;
}

std::unique_ptr<SchedulerDatabase::RepackReportBatch>
RelationalDB::getNextFailedRetrieveRepackReportBatch(log::LogContext& lc) {
  std::unique_ptr<SchedulerDatabase::RepackReportBatch> ret;
  schedulerdb::Transaction txn(m_connPool, lc);
  std::vector<uint64_t> rrIDs;
  std::vector<uint64_t> flcnts;
  std::vector<uint64_t> flbytes;
  std::vector<uint64_t> prevcnts;
  // The queue move and the counter update commit together, in this one transaction - there is no
  // disk I/O for a retrieve failure to run in between (unlike the archive equivalent's
  // deleteDiskFiles()), so nothing stops them sharing one commit. Splitting them, as this used to,
  // left a crash window where the move was durable but the counts it should have carried into
  // REPACK_REQUEST_TRACKING never landed - permanently short, since nothing revisits an
  // already-moved row to re-apply a missed count.
  try {
    auto batch_rset = schedulerdb::postgres::RetrieveJobQueueRow::moveFailedRepackJobBatchToFailedQueueTable(
      txn,
      c_repackRetrieveReportBatchSize);
    auto nrows = 0;
    while (batch_rset.next()) {
      rrIDs.emplace_back(batch_rset.columnUint64NoOpt("REPACK_REQUEST_ID"));
      flcnts.emplace_back(batch_rset.columnUint64NoOpt("FILE_COUNT"));
      flbytes.emplace_back(batch_rset.columnUint64NoOpt("FILE_BYTES"));
      // Per destination copy, not per file: FAILED_TO_CREATE_ARCHIVE_REQ has to balance a
      // TOTAL_FILES_TO_ARCHIVE that expansion counted once per copyNb to rearchive.
      prevcnts.emplace_back(batch_rset.columnUint64NoOpt("PREVENTED_ARCHIVE_COPIES"));
      // nrows affected = cummulative sum of count column values
      nrows += flcnts.back();
    }
    const uint64_t failedRetrieveFiles = static_cast<uint64_t>(nrows);

    if (!rrIDs.empty()) {
      // Retrieve has no archived counts to credit: a retrieve failure means the file never
      // reaches the archive stage at all, so the empty vectors below are the whole story.
      uint64_t counterRows = schedulerdb::postgres::RepackRequestTrackingRow::updateRepackRequestFailuresBatch(txn,
                                                                                                               rrIDs,
                                                                                                               flcnts,
                                                                                                               flbytes,
                                                                                                               prevcnts,
                                                                                                               {},
                                                                                                               {},
                                                                                                               true);
      nrows += counterRows;
      log::ScopedParamContainer(lc)
        .add("nrows", counterRows)
        .log(log::INFO,
             "In RelationalDB::getNextFailedRetrieveRepackReportBatch(): updated repack request statistics.");
    }
    txn.setRowCountForTelemetry(nrows);
    txn.commit();
    if (failedRetrieveFiles > 0 && cta::telemetry::metrics::ctaSchedulerRepackReportCount) {
      cta::telemetry::metrics::ctaSchedulerRepackReportCount->Add(
        failedRetrieveFiles,
        {
          {cta::semconv::attr::kCtaRepackReportType, cta::semconv::attr::CtaRepackReportTypeValues::kRetrieveFailed}
      });
    }
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR,
           "In RelationalDB::getNextFailedRetrieveRepackReportBatch(): Failed to move failed jobs and update repack "
           "request statistics: ");
    txn.abort();
    return ret;
  }
  return ret;
}

std::unique_ptr<SchedulerDatabase::RepackReportBatch>
RelationalDB::getNextFailedArchiveRepackReportBatch(log::LogContext& lc) {
  std::unique_ptr<SchedulerDatabase::RepackReportBatch> ret;
  schedulerdb::Transaction txn(m_connPool, lc);
  std::unordered_map<uint64_t, uint64_t> summaryFlCountMap;
  std::unordered_map<uint64_t, uint64_t> summaryFlBytesMap;
  std::unordered_map<uint64_t, uint64_t> summaryArCountMap;
  std::unordered_map<uint64_t, uint64_t> summaryArBytesMap;
  std::vector<uint64_t> rrIDs;
  std::vector<uint64_t> flcnts;
  std::vector<uint64_t> flbytes;
  std::vector<uint64_t> arcnts;
  std::vector<uint64_t> arbytes;
  std::unordered_set<std::string> jobSrcUrls;
  try {
    auto batch_rset = schedulerdb::postgres::ArchiveJobQueueRow::moveFailedRepackJobBatchToFailedQueueTable(
      txn,
      c_repackArchiveReportBatchSize);
    auto nrows = 0;
    /* A swept group is not uniformly a failure. moveFailedRepackJobBatchToFailedQueueTable() only
     * acts once every copy of the file has settled, and it deliberately takes the whole group -
     * so a multi-copy file whose first copy failed while its second reached tape and the catalogue
     * yields two rows here, one per outcome. Crediting both as failures keeps the request's totals
     * balanced (the counters are per copy, and so is TOTAL_FILES_TO_ARCHIVE) and still ends it
     * RRS_Failed, but it reports a copy that is on tape as lost, so `cta-admin repack ls`
     * under-reports archived files. Bucket on the row's own STATUS instead and let
     * updateRepackRequestFailuresBatch() apply both counts in one UPDATE, so the completeness and
     * status recomputation sees the final numbers once.
     *
     * Both buckets still go to REPACK_ARCHIVE_FAILED_QUEUE: the group as a whole did not achieve
     * what the repack asked for, and keeping the surviving copy's row beside the failed one is what
     * makes the partial outcome inspectable. Only the accounting distinguishes them.
     */
    const std::string statusArchived = to_string(cta::schedulerdb::ArchiveJobStatus::AJS_ToReportToRepackForSuccess);
    // Per-(request, destination VID) archived counts for the swept successful siblings: the
    // request-wide ARCHIVED_FILES credit below must agree with the per-tape breakdown in
    // REPACK_REQUEST_DESTINATION_STATISTICS, which only the success path fed until now.
    std::map<std::pair<uint64_t, std::string>, std::pair<uint64_t, uint64_t>> destArchivedMap;
    while (batch_rset.next()) {
      uint64_t reqId = batch_rset.columnUint64NoOpt("REPACK_REQUEST_ID");
      const uint64_t sizeInBytes = batch_rset.columnUint64NoOpt("SIZE_IN_BYTES");
      if (batch_rset.columnStringNoOpt("STATUS") == statusArchived) {
        summaryArCountMap[reqId] += 1;
        summaryArBytesMap[reqId] += sizeInBytes;
        // Touch the failure maps so this request still gets a row in the parallel vectors below
        // even if every copy it contributed to this batch had succeeded.
        summaryFlCountMap.try_emplace(reqId, 0);
        summaryFlBytesMap.try_emplace(reqId, 0);
        const auto destVid = batch_rset.columnOptionalString("VID");
        if (destVid.has_value() && !destVid.value().empty()) {
          auto& [cnt, bytes] = destArchivedMap[{reqId, destVid.value()}];
          cnt += 1;
          bytes += sizeInBytes;
        }
      } else {
        summaryFlCountMap[reqId] += 1;
        summaryFlBytesMap[reqId] += sizeInBytes;
      }
      jobSrcUrls.insert(batch_rset.columnStringNoOpt("SRC_URL"));
    }
    for (const auto& [reqId, count] : summaryFlCountMap) {
      rrIDs.emplace_back(reqId);
      flcnts.emplace_back(count);
      flbytes.emplace_back(summaryFlBytesMap[reqId]);  // safe lookup
      const auto arCountIt = summaryArCountMap.find(reqId);
      const auto arBytesIt = summaryArBytesMap.find(reqId);
      arcnts.emplace_back(arCountIt == summaryArCountMap.end() ? 0 : arCountIt->second);
      arbytes.emplace_back(arBytesIt == summaryArBytesMap.end() ? 0 : arBytesIt->second);
      // nrows affected = every row this batch moved, whichever bucket it landed in
      nrows += flcnts.back() + arcnts.back();
    }
    // The queue move and the counter update commit together, in this one transaction: the two
    // used to be two separate commits with deleteDiskFiles() in between, so a crash in that
    // window left rows durably out of REPACK_ACTIVE_QUEUE with their counts never applied -
    // permanently short, since nothing ever revisits an already-moved row to re-apply a missed
    // count. deleteDiskFiles() runs after this commit instead: it is not a DB operation, so it
    // does not need to share this transaction, and running it before the counters were durable
    // bought nothing - a crash during deletion itself is already handled (logged, moves on; see
    // below) without risking the counters.
    uint64_t counterRows = schedulerdb::postgres::RepackRequestTrackingRow::updateRepackRequestFailuresBatch(txn,
                                                                                                             rrIDs,
                                                                                                             flcnts,
                                                                                                             flbytes,
                                                                                                             {},
                                                                                                             arcnts,
                                                                                                             arbytes,
                                                                                                             false);
    // Strictly after the tracking-row locks above: the lock-order rule is REPACK_REQUEST_TRACKING
    // before REPACK_REQUEST_DESTINATION_STATISTICS, shared with updateRepackRequestsProgress() -
    // see that function's pre-lock. Upserting the destination rows first deadlocks (40P01) against
    // a concurrent success batch holding the tracking row and waiting on the same destination row.
    if (!destArchivedMap.empty()) {
      std::vector<uint64_t> destReqIds;
      std::vector<std::string> destVids;
      std::vector<uint64_t> destArCnts;
      std::vector<uint64_t> destArBytes;
      for (const auto& [key, val] : destArchivedMap) {
        destReqIds.emplace_back(key.first);
        destVids.emplace_back(key.second);
        destArCnts.emplace_back(val.first);
        destArBytes.emplace_back(val.second);
      }
      schedulerdb::postgres::RepackRequestTrackingRow::upsertDestinationStatistics(txn,
                                                                                   destReqIds,
                                                                                   destVids,
                                                                                   destArCnts,
                                                                                   destArBytes);
    }
    txn.setRowCountForTelemetry(nrows + counterRows);
    txn.commit();
    log::ScopedParamContainer(lc)
      .add("nrows", counterRows)
      .log(log::INFO, "In RelationalDB::getNextFailedArchiveRepackReportBatch(): updated repack request statistics.");
    if (cta::telemetry::metrics::ctaSchedulerRepackReportCount) {
      uint64_t failedTotal = 0;
      uint64_t archivedTotal = 0;
      for (size_t i = 0; i < rrIDs.size(); ++i) {
        failedTotal += flcnts[i];
        archivedTotal += arcnts[i];
      }
      if (failedTotal > 0) {
        cta::telemetry::metrics::ctaSchedulerRepackReportCount->Add(
          failedTotal,
          {
            {cta::semconv::attr::kCtaRepackReportType, cta::semconv::attr::CtaRepackReportTypeValues::kArchiveFailed}
        });
      }
      if (archivedTotal > 0) {
        cta::telemetry::metrics::ctaSchedulerRepackReportCount->Add(
          archivedTotal,
          {
            {cta::semconv::attr::kCtaRepackReportType,
             cta::semconv::attr::CtaRepackReportTypeValues::kArchiveSuccess}
        });
      }
    }
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR,
           "In RelationalDB::getNextFailedArchiveRepackReportBatch(): Failed to move failed jobs and update repack "
           "request statistics: ");
    txn.abort();
    return ret;
  }
  // ------------------------------------------
  // calling the deletion for the jobSrcUrls
  // ------------------------------------------
  if (!deleteDiskFiles(jobSrcUrls, lc)) {
    lc.log(cta::log::WARNING,
           "In RelationalDB::getNextFailedArchiveRepackReportBatch(): Failed to delete files from disk.");
  }
  return ret;
}

std::list<std::unique_ptr<SchedulerDatabase::RepackReportBatch>>
RelationalDB::getRepackReportBatches(log::LogContext& lc) {
  lc.log(log::WARNING, "RelationalDB::getRepackReportBatches() dummy implementation !");
  std::list<std::unique_ptr<SchedulerDatabase::RepackReportBatch>> ret;
  return ret;
}

// The name of setRetrieveJobBatchReportedToUser method shall be aligned with
// the Archive method setArchiveJobBatchReported (OStoreDB refactoring task)
// and since they are very similar code duplication shall be avoided
void RelationalDB::setRetrieveJobBatchReportedToUser(std::list<SchedulerDatabase::RetrieveJob*>& jobsBatch,
                                                     log::TimingList& timingList,
                                                     utils::Timer& t,
                                                     log::LogContext& lc) {
  // If job is done we will delete it (if the full request was served) - to be implemented !
  std::vector<std::string> jobIDsList_success;
  std::vector<std::string> jobIDsList_failure;
  // reserving space to avoid multiple re-allocations during emplace_back
  jobIDsList_success.reserve(jobsBatch.size());
  jobIDsList_failure.reserve(jobsBatch.size());
  auto jobsBatchItor = jobsBatch.begin();
  while (jobsBatchItor != jobsBatch.end()) {
    switch ((*jobsBatchItor)->reportType) {
      case SchedulerDatabase::RetrieveJob::ReportType::CompletionReport:
        jobIDsList_success.emplace_back(std::to_string((*jobsBatchItor)->jobID));
        break;
      case SchedulerDatabase::RetrieveJob::ReportType::FailureReport:
        jobIDsList_failure.emplace_back(std::to_string((*jobsBatchItor)->jobID));
        break;
      default:
        log::ScopedParamContainer(lc)
          .add("jobID", (*jobsBatchItor)->jobID)
          .add("archiveFileID", (*jobsBatchItor)->archiveFile.archiveFileID)
          .add("diskInstance", (*jobsBatchItor)->archiveFile.diskInstance)
          .log(
            cta::log::WARNING,
            "In schedulerdb::RelationalDB::setRetrieveJobBatchReportedToUser(): Skipping handling of a reported job");
        jobsBatchItor++;
        continue;
    }
    log::ScopedParamContainer(lc)
      .add("jobID", (*jobsBatchItor)->jobID)
      .add("archiveFileID", (*jobsBatchItor)->archiveFile.archiveFileID)
      .add("diskInstance", (*jobsBatchItor)->archiveFile.diskInstance)
      .log(log::INFO,
           "In schedulerdb::RelationalDB::setRetrieveJobBatchReportedToUser(): received a reported job for a "
           "status change to Failed or Completed.");
    jobsBatchItor++;
  }
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    cta::utils::Timer t2;
    uint64_t deletedSuccessful = 0;
    uint64_t deletedFailed = 0;
    if (!jobIDsList_success.empty()) {
      uint64_t nrows = schedulerdb::postgres::RetrieveJobQueueRow::updateJobStatus(
        txn,
        cta::schedulerdb::RetrieveJobStatus::ReadyForDeletion,
        jobIDsList_success,
        false);
      deletedSuccessful = nrows;
      if (nrows != jobIDsList_success.size()) {
        log::ScopedParamContainer(lc)
          .add("successfulDeletedRows", nrows)
          .add("jobListSize", jobIDsList_success.size())
          .log(log::ERR,
               "In RelationalDB::setRetrieveJobBatchReportedToUser(): Failed to RetrieveJobQueueRow::updateJobStatus() "
               "for entire job list provided.");
      }
    }
    if (!jobIDsList_failure.empty()) {
      uint64_t nrows =
        schedulerdb::postgres::RetrieveJobQueueRow::updateJobStatus(txn,
                                                                    cta::schedulerdb::RetrieveJobStatus::RJS_Failed,
                                                                    jobIDsList_failure,
                                                                    false);
      deletedFailed = nrows;
      if (nrows != jobIDsList_failure.size()) {
        log::ScopedParamContainer(lc)
          .add("failedDeletedRows", nrows)
          .add("jobListSize", jobIDsList_failure.size())
          .log(log::ERR,
               "In RelationalDB::setRetrieveJobBatchReportedToUser(): Failed to RetrieveJobQueueRow::updateJobStatus() "
               "for entire job list provided.");
      }
    }
    txn.setRowCountForTelemetry(deletedSuccessful + deletedFailed);
    txn.commit();
    log::ScopedParamContainer(lc)
      .add("rowDeletionTime", t2.secs())
      .add("successfulJobsDeleted", deletedSuccessful)
      .add("failedJobsDeleted", deletedFailed)
      .log(log::INFO, "RelationalDB::setRetrieveJobBatchReportedToUser(): deleted job.");

  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(cta::log::ERR,
           "In schedulerdb::RelationalDB::setRetrieveJobBatchReportedToUser(): failed to update job status. "
           "Aborting the transaction.");
    txn.abort();
  }
  return;
}

#ifdef CTA_PGSCHED
// Never reaches a repack job: the only feed for this batch is
// Scheduler::reportRetrieveJobsBatch(), via RelationalDB::getNextRetrieveJobsToReportBatch(),
// which selects only RJS_ToReportToUser{Success,Failure} and constructs every RetrieveRdbJob
// with isRepack=false unconditionally. Repack retrieve failures are tracked separately, by
// RelationalDB::getNextFailedRetrieveRepackReportBatch() - aggregate FILE_COUNT/FILE_BYTES
// counters there, not per-job FAILURE_LOG text, so this function's duplication fix above does
// not apply to repack at all. No isRepack split here on purpose - see the two functions above.
void RelationalDB::failRetrieveJobBatchReport(std::vector<SchedulerDatabase::RetrieveJob*>& batch,
                                              log::LogContext& lc) {
  if (batch.empty()) {
    return;
  }

  std::vector<schedulerdb::postgres::RetrieveJobQueueRow*> exceed, requeue;
  for (auto* dbJob : batch) {
    auto* rdbJob = dynamic_cast<schedulerdb::RetrieveRdbJob*>(dbJob);
    if (!rdbJob) {
      throw exception::Exception(
        "In RelationalDB::failRetrieveJobBatchReport(): unexpected job type (not RetrieveRdbJob)");
    }
    auto* row = &rdbJob->m_jobRow;
    const bool isExceed = (dbJob->reportType == SchedulerDatabase::RetrieveJob::ReportType::NoReportRequired
                           || row->totalReportRetries >= row->maxReportRetries);
    (isExceed ? exceed : requeue).push_back(row);
  }

  {
    cta::log::ScopedParamContainer params(lc);
    params.add("batchSize", batch.size()).add("nExceededRetries", exceed.size()).add("nRequeued", requeue.size());
    lc.log(log::INFO, "In RelationalDB::failRetrieveJobBatchReport(): processing failed retrieve report batch.");
  }

  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    if (!requeue.empty()) {
      schedulerdb::postgres::RetrieveJobQueueRow::failReportBatchRequeue(txn, requeue);
    }
    if (!exceed.empty()) {
      schedulerdb::postgres::RetrieveJobQueueRow::failReportBatchExceedRetries(txn, exceed);
    }
    txn.commit();
  } catch (...) {
    txn.abort();
    throw;
  }
}
#endif

void RelationalDB::trimEmptyQueues(log::LogContext& lc) {
  throw cta::exception::NotImplementedException();
}

SchedulerDatabase::JobsFailedSummary RelationalDB::getRetrieveJobsFailedSummary(log::LogContext& lc) {
  SchedulerDatabase::JobsFailedSummary ret;
  // Get the jobs from DB
  cta::schedulerdb::Transaction txn(m_connPool, lc);
  try {
    lc.log(log::INFO, "In RelationalDB::getRetrieveJobsFailedSummary(): STARTING ");
    auto rset = cta::schedulerdb::postgres::RetrieveJobSummaryRow::selectFailedJobSummary(txn);
    while (rset.next()) {
      ret.totalFiles += rset.columnUint64("JOBS_COUNT");
      ret.totalBytes += rset.columnUint64("JOBS_TOTAL_SIZE");
    }

    txn.setRowCountForTelemetry(rset.getNbRowsRetrieved());
    txn.commit();
  } catch (cta::exception::Exception& e) {
    std::string bt = e.backtrace();
    lc.log(log::ERR, "In RelationalDB::getRetrieveJobsFailedSummary(): Exception thrown: " + bt);
    txn.abort();
  }
  return ret;
}

std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> RelationalDB::getMountInfo(log::LogContext& lc) {
  return RelationalDB::getMountInfo(lc, 0);
}

std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> RelationalDB::getMountInfo(log::LogContext& lc,
                                                                                     uint64_t timeout_us) {
  return RelationalDB::getMountInfo(std::nullopt, lc, timeout_us);
}

std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo>
RelationalDB::getMountInfo(std::optional<std::string_view> logicalLibraryName,
                           log::LogContext& lc,
                           uint64_t timeout_us) {
  utils::Timer t;
  // Allocate the getMountInfostructure to return.
  auto privateRet = std::make_unique<schedulerdb::TapeMountDecisionInfo>(*this, m_ownerId, m_tapeDrivesState.get(), lc);
  TapeMountDecisionInfo& tmdi = *privateRet;
  std::string lockValue = "all";
  if (logicalLibraryName.has_value()) {
    lockValue = logicalLibraryName.value();
  }
  privateRet->lock(lockValue);

  // Get all the tape pools and tapes with queues (potential mounts)
  auto lockSchedGlobalTime = t.secs(utils::Timer::resetCounter);
  fetchMountInfo(tmdi, SchedulerDatabase::PurposeGetMountInfo::GET_NEXT_MOUNT, lc);

  auto fetchMountInfoTime = t.secs(utils::Timer::resetCounter);
  std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> ret(std::move(privateRet));
  log::ScopedParamContainer params(lc);
  params.add("lockSchedGlobalTime", lockSchedGlobalTime).add("fetchMountInfoTime", fetchMountInfoTime);
  lc.log(log::INFO, "In RelationalDB::getMountInfo(): success.");

  return ret;
}

std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> RelationalDB::getMountInfoNoLock(PurposeGetMountInfo purpose,
                                                                                           log::LogContext& lc) {
  utils::Timer t;

  // Allocate the getMountInfostructure to return
  auto privateRet = std::make_unique<schedulerdb::TapeMountDecisionInfo>(*this, m_ownerId, m_tapeDrivesState.get(), lc);
  TapeMountDecisionInfo& tmdi = *privateRet;

  // Get all the tape pools and tapes with queues (potential mounts)
  auto fetchNoLockTime = t.secs(utils::Timer::resetCounter);
  fetchMountInfo(tmdi, purpose, lc);
  auto fetchMountInfoTime = t.secs(utils::Timer::resetCounter);
  std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> ret(std::move(privateRet));
  log::ScopedParamContainer params(lc);
  params.add("fetchNoLockTime", fetchNoLockTime).add("fetchMountInfoTime", fetchMountInfoTime);
  lc.log(log::INFO, "In RelationalDB::getMountInfoNoLock(): success.");
  return ret;
}

void RelationalDB::fetchMountInfo(SchedulerDatabase::TapeMountDecisionInfo& tmdi,
                                  [[maybe_unused]] SchedulerDatabase::PurposeGetMountInfo purpose,
                                  log::LogContext& lc) {
  utils::Timer t;
  utils::Timer ttotal;
  log::TimingList timings;
  uint64_t totalJobCount = 0;
  // Get a reference to the transaction, which may or may not be holding the scheduler global lock
  const auto& txn = static_cast<const schedulerdb::TapeMountDecisionInfo*>(&tmdi)->m_txn;

  timings.insertAndReset("fetchMountPolicyCatalogueTime", t);
  // Iterate over all archive queues
  auto rset = cta::schedulerdb::postgres::ArchiveJobSummaryRow::selectNewJobs(*txn);
  // here we do not do a separate call to the DB as we drive the difference betwee User table and Repack table by the status
  // this can be done for retrieve as well, or, if we want to separate the summaries, we can separate the calls here as well
  // This could be best decided once we design better the summaries (using triggers for example).
  while (rset.next()) {
    totalJobCount++;
    cta::schedulerdb::postgres::ArchiveJobSummaryRow ajsr(rset);
    // Set the queue type
    common::dataStructures::MountType mountType;
    switch (ajsr.status) {
      case schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser:
        mountType = common::dataStructures::MountType::ArchiveForUser;
        break;
      case schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack:
        mountType = common::dataStructures::MountType::ArchiveForRepack;
        break;
      default:
        continue;
    }
    // Get statistics for User and Repack archive queues
    tmdi.potentialMounts.emplace_back();
    auto& m = tmdi.potentialMounts.back();
    m.type = mountType;
    m.tapePool = ajsr.tapePool;
    m.bytesQueued += ajsr.jobsTotalSize;
    m.filesQueued += ajsr.jobsCount;
    m.mountPolicyCountMap[ajsr.mountPolicy] = ajsr.jobsCount;
    m.oldestJobStartTime = ajsr.oldestJobStartTime;
    m.youngestJobStartTime = ajsr.youngestJobStartTime;
    m.minRequestAge = ajsr.archiveMinRequestAge;
    m.priority = ajsr.archivePriority;
    m.logicalLibrary = "";
  }
  timings.insertAndReset("getScheduledArchiveJobSummariesTime", t);

  // Walk the retrieve queues for statistics
  auto rrset = cta::schedulerdb::postgres::RetrieveJobSummaryRow::selectNewJobs(*txn);
  int cnt = 0;
  uint64_t highestPriority = 0;
  uint64_t lowestRequestAge = 9999999999999;
  std::optional<std::string> highestPriorityMountPolicyName;
  std::optional<std::string> lowestRequestAgeMountPolicyName;
  std::vector<cta::schedulerdb::postgres::RetrieveJobSummaryRow> rjsr_vector;
  // first we find out from all the  mount policies in the queues
  // with the highest priority and lowest request age which we collect for later
  while (rrset.next()) {
    cnt++;
    totalJobCount++;
    rjsr_vector.emplace_back(rrset);
    if (cnt == 1) {
      highestPriority = rjsr_vector.back().priority;
      highestPriorityMountPolicyName = rjsr_vector.back().mountPolicy;
      lowestRequestAge = rjsr_vector.back().minRetrieveRequestAge;
      lowestRequestAgeMountPolicyName = rjsr_vector.back().mountPolicy;
    } else {
      if (rjsr_vector.back().priority > highestPriority) {
        highestPriority = rjsr_vector.back().priority;
        highestPriorityMountPolicyName = rjsr_vector.back().mountPolicy;
      }
      if (rjsr_vector.back().minRetrieveRequestAge < lowestRequestAge) {
        lowestRequestAge = rjsr_vector.back().minRetrieveRequestAge;
        lowestRequestAgeMountPolicyName = rjsr_vector.back().mountPolicy;
      }
    }
  }
  cnt = 0;
  auto repack_rrset = cta::schedulerdb::postgres::RetrieveJobSummaryRow::selectNewRepackJobs(*txn);
  while (repack_rrset.next()) {
    cnt++;
    totalJobCount++;
    rjsr_vector.emplace_back(repack_rrset);
    if (cnt == 1) {
      highestPriority = rjsr_vector.back().priority;
      highestPriorityMountPolicyName = rjsr_vector.back().mountPolicy;
      lowestRequestAge = rjsr_vector.back().minRetrieveRequestAge;
      lowestRequestAgeMountPolicyName = rjsr_vector.back().mountPolicy;
    } else {
      if (rjsr_vector.back().priority > highestPriority) {
        highestPriority = rjsr_vector.back().priority;
        highestPriorityMountPolicyName = rjsr_vector.back().mountPolicy;
      }
      if (rjsr_vector.back().minRetrieveRequestAge < lowestRequestAge) {
        lowestRequestAge = rjsr_vector.back().minRetrieveRequestAge;
        lowestRequestAgeMountPolicyName = rjsr_vector.back().mountPolicy;
      }
    }
  }
  txn->setRowCountForTelemetry(totalJobCount);
  //getting info about sleep disk systems
  std::unordered_map<std::string, RelationalDB::DiskSleepEntry> diskSystemSleepMap =
    getActiveSleepDiskSystemNames(*txn, lc);
  // for now we create a mount per summary row (assuming there would not be
  // the same activity twice with 2 mount policies or 2 different VIDs selected)
  for (const auto& rjsr : rjsr_vector) {
    tmdi.potentialMounts.emplace_back();
    auto& m = tmdi.potentialMounts.back();
    m.priority = rjsr.priority;
    m.minRequestAge = rjsr.minRetrieveRequestAge;
    m.vid = rjsr.vid;
    m.type = cta::common::dataStructures::MountType::Retrieve;
    m.bytesQueued = rjsr.jobsTotalSize;
    m.filesQueued = rjsr.jobsCount;
    m.oldestJobStartTime = rjsr.oldestJobStartTime;
    m.youngestJobStartTime = rjsr.youngestJobStartTime;
    m.highestPriorityMountPolicyName = highestPriorityMountPolicyName;
    m.lowestRequestAgeMountPolicyName = lowestRequestAgeMountPolicyName;
    m.logicalLibrary = "";         // The logical library is not known here, and will be determined by the caller.
    m.tapePool = "";               // The tape pool is not know and will be determined by the caller.
    m.vendor = "";                 // The vendor is not known here, and will be determined by the caller.
    m.mediaType = "";              // The logical library is not known here, and will be determined by the caller.
    m.vo = "";                     // The vo is not known here, and will be determined by the caller.
    m.capacityInBytes = 0;         // The capacity is not known here, and will be determined by the caller.
    m.labelFormat = std::nullopt;  // The labelFormat is not known here, and may be determined by the caller.
    m.mountPolicyCountMap[rjsr.mountPolicy] = rjsr.jobsCount;
    if (rjsr.diskSystemName) {
      auto it = diskSystemSleepMap.find(rjsr.diskSystemName.value());
      if (it != diskSystemSleepMap.end()) {
        // The map only holds the entries which are still sleeping, the expired ones are left out
        // by the query, so no comparison against the current time is needed here. A mount whose
        // disk system is absent from the map keeps sleepingMount at its default of false.
        const auto& entry = it->second;
        m.sleepingMount = true;
        m.sleepStartTime = entry.timestamp;
        m.diskSystemName = rjsr.diskSystemName.value();
        m.sleepTime = entry.sleepTime;
      }
    }
  }
  timings.insertAndReset("getScheduledRetrieveJobSummariesTime", t);
  log::ScopedParamContainer params(lc);
  params.add("totalTime", ttotal.secs());
  timings.addToLog(params);
  lc.log(log::INFO, "In RelationalDB::fetchMountInfo(): populated TapeMountDecisionInfo with potential mounts.");
}

std::list<SchedulerDatabase::RetrieveQueueCleanupInfo> RelationalDB::getRetrieveQueuesCleanupInfo(log::LogContext& lc) {
  throw cta::exception::NotImplementedException();
}

void RelationalDB::cleanRetrieveQueueForVid(const std::string& vid,
                                            const std::set<std::string>& activeVids,
                                            const std::set<std::string>& disabledVids,
                                            log::LogContext& lc) {
  schedulerdb::Transaction txn(m_connPool, lc);
  try {
    auto [requeuedToAlternateVid, movedJobsForReporting] =
      schedulerdb::postgres::RetrieveJobQueueRow::handlePendingRetrieveJobsAfterTapeStateChange(txn,
                                                                                                vid,
                                                                                                activeVids,
                                                                                                disabledVids);
    log::ScopedParamContainer(lc)
      .add("VID", vid)
      .add("requeuedToAlternateVid", requeuedToAlternateVid)
      .add("movedJobsForReporting", movedJobsForReporting)
      .log(log::INFO,
           "In RelationalDB::cleanRetrieveQueueForVid(): redirected pending retrieve jobs after tape state change. "
           "Jobs with alternates re-queued to next copy; jobs without alternates moved to failure reporting.");
    txn.setRowCountForTelemetry(requeuedToAlternateVid + movedJobsForReporting);
    txn.commit();
  } catch (exception::Exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, ex.getMessageValue());
    lc.log(cta::log::ERR,
           "In RelationalDB::cleanRetrieveQueueForVid(): failed to remove retrieve jobs from the pending queue of the "
           "specified tape VID. Aborting the transaction.");
    txn.abort();
    throw;
  }
  return;
}

uint64_t RelationalDB::insertOrUpdateDiskSleepEntry(schedulerdb::Transaction& txn,
                                                    const std::string& diskSystemName,
                                                    const RelationalDB::DiskSleepEntry& entry) {
  // The sleep window is restarted on every call, as it is in the objectstore implementation: a
  // disk system is reported here each time it is found to be out of space, so the entry keeps
  // being refreshed for as long as that lasts, and the disk system wakes up SLEEP_TIME after the
  // last report rather than SLEEP_TIME after the first one. Overwriting also covers the case of a
  // row which has already expired but has not been collected yet by the maintd cleanup routine:
  // without it, such a row would swallow the request and leave the disk system awake.
  std::string sql = R"SQL(
        INSERT INTO DISK_SYSTEM_SLEEP_TRACKING (DISK_SYSTEM_NAME, SLEEP_TIME, LAST_UPDATE_TIME)
        VALUES (:DISK_SYSTEM_NAME, :SLEEP_TIME, :LAST_UPDATE_TIME)
        ON CONFLICT (DISK_SYSTEM_NAME) DO UPDATE
          SET SLEEP_TIME = EXCLUDED.SLEEP_TIME,
              LAST_UPDATE_TIME = EXCLUDED.LAST_UPDATE_TIME
    )SQL";

  auto stmt = txn.getConn().createStmt(sql);

  stmt.bindString(":DISK_SYSTEM_NAME", diskSystemName);
  stmt.bindUint64(":SLEEP_TIME", entry.sleepTime);
  stmt.bindUint64(":LAST_UPDATE_TIME", static_cast<uint64_t>(entry.timestamp));

  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDiskSleepTracking);
  stmt.executeNonQuery();
  uint64_t nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);
  return nrows;
}

std::unordered_map<std::string, RelationalDB::DiskSleepEntry>
RelationalDB::getDiskSystemSleepActiveEntries(rdbms::Conn& conn) {
  // Only the entries which are still sleeping are of interest, so the expired ones are left out
  // here rather than filtered afterwards. The clock of the database is used, so that every reader
  // and the cleanup routine agree on which entries have expired. COALESCE keeps a row with a null
  // sleep time or timestamp from being reported as active for ever.
  std::string sql = R"SQL(
      SELECT DISK_SYSTEM_NAME, SLEEP_TIME, LAST_UPDATE_TIME
      FROM DISK_SYSTEM_SLEEP_TRACKING
      WHERE COALESCE(LAST_UPDATE_TIME, 0) + COALESCE(SLEEP_TIME, 0)
            >= EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
  )SQL";

  auto stmt = conn.createStmt(sql);
  auto rset = stmt.executeQuery();

  std::unordered_map<std::string, RelationalDB::DiskSleepEntry> sleepEntries;
  while (rset.next()) {
    std::string name = rset.columnString("DISK_SYSTEM_NAME");
    uint64_t sleepTime = rset.columnUint64("SLEEP_TIME");
    uint64_t ts = rset.columnUint64("LAST_UPDATE_TIME");
    sleepEntries[name] = RelationalDB::DiskSleepEntry(sleepTime, ts);
  }
  conn.setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDiskSleepTracking);
  conn.setRowCountForTelemetry(rset.getNbRowsRetrieved());
  return sleepEntries;
}

uint64_t RelationalDB::removeExpiredDiskSystemSleepEntries(schedulerdb::Transaction& txn) {
  // The entries to remove are selected by the database itself, using the same comparison as
  // getDiskSystemSleepActiveEntries() so that no entry can be reported as active and deleted at
  // the same time. A row with a null sleep time or timestamp is treated as expired and collected.
  std::string sql = R"SQL(
      DELETE FROM DISK_SYSTEM_SLEEP_TRACKING
      WHERE COALESCE(LAST_UPDATE_TIME, 0) + COALESCE(SLEEP_TIME, 0)
            < EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
  )SQL";

  auto stmt = txn.getConn().createStmt(sql);
  txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDiskSleepTracking);
  stmt.executeNonQuery();
  auto nrows = stmt.getNbAffectedRows();
  txn.setRowCountForTelemetry(nrows);

  return nrows;
}

std::unordered_map<std::string, RelationalDB::DiskSleepEntry>
RelationalDB::getActiveSleepDiskSystemNames(schedulerdb::Transaction& txn, log::LogContext& lc) {
  // The transaction of the caller is reused on purpose. Taking another connection from the pool
  // here, while the caller holds one, can exhaust the pool and deadlock it, as
  // ConnPool::getConn() waits for a free connection without a timeout.
  // The expired entries are filtered out by the query itself. Their rows are removed by
  // DeleteExpiredDiskSystemSleepEntriesRoutine in maintd, not here: this method is called from the
  // mount decision paths, whose transaction must not be committed here, so a delete placed here
  // would only become durable if the caller happened to commit.
  auto activeEntries = getDiskSystemSleepActiveEntries(txn.getConn());
  if (!activeEntries.empty()) {
    cta::log::ScopedParamContainer(lc)
      .add("sleepingDiskSystems", activeEntries.size())
      .log(cta::log::DEBUG,
           "In RelationalDB::getActiveSleepDiskSystemNames(): found disk systems still sleeping for lack of space.");
  }
  return activeEntries;
}

uint64_t RelationalDB::deleteExpiredDiskSystemSleepEntries(log::LogContext& lc) {
  // An entry has expired once its own sleep time has elapsed since its last update, so there is
  // nothing to configure here: the database selects the rows to delete from the values they hold.
  // No process local lock is taken: the DELETE evaluates its predicate row by row at execution
  // time, so it cannot remove an entry which another process has just refreshed.
  schedulerdb::Transaction txn(m_connPool, lc);
  uint64_t nrows = 0;
  try {
    nrows = removeExpiredDiskSystemSleepEntries(txn);
    txn.commit();
    cta::log::ScopedParamContainer(lc)
      .add("nrows", nrows)
      .log(cta::log::INFO,
           "In RelationalDB::deleteExpiredDiskSystemSleepEntries(): Removed expired disk system sleep entries from "
           "the DB.");
  } catch (const std::exception& ex) {
    cta::log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.what())
      .log(cta::log::ERR,
           "In RelationalDB::deleteExpiredDiskSystemSleepEntries(): Failed to remove expired disk system sleep "
           "entries from the DB.");
    txn.abort();
  }
  return nrows;
}

// MountQueueCleanup routine methods
cta::common::dataStructures::DeadMountCandidateIDs RelationalDB::fetchDeadMountCandidates(uint64_t mount_gc_delay,
                                                                                          log::LogContext& lc) {
  cta::common::dataStructures::DeadMountCandidateIDs scheduledMountIDs;
  schedulerdb::Transaction txn(m_connPool, lc);
  uint64_t mount_gc_timestamp = static_cast<uint64_t>(cta::utils::getCurrentEpochTime()) - mount_gc_delay;
  try {
    // get candidates for dead mount sessions - no more jobs to fetch since at least gc_delay
    std::string sql = R"SQL(
      SELECT MOUNT_ID, QUEUE_TYPE FROM MOUNT_QUEUE_LAST_FETCH WHERE LAST_UPDATE_TIME < :OLDER_THAN_TIMESTAMP
    )SQL";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindUint64(":OLDER_THAN_TIMESTAMP", mount_gc_timestamp);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectDeadMountCandidates);
    auto rset = stmt.executeQuery();
    while (rset.next()) {
      std::string queueType = rset.columnString("QUEUE_TYPE");
      uint64_t mountId = rset.columnUint64("MOUNT_ID");
      if (queueType == "ARCHIVE_PENDING") {
        scheduledMountIDs.archivePending.emplace_back(mountId);
      } else if (queueType == "ARCHIVE_ACTIVE") {
        scheduledMountIDs.archiveActive.emplace_back(mountId);
      } else if (queueType == "RETRIEVE_PENDING") {
        scheduledMountIDs.retrievePending.emplace_back(mountId);
      } else if (queueType == "RETRIEVE_ACTIVE") {
        scheduledMountIDs.retrieveActive.emplace_back(mountId);
      } else if (queueType == "REPACK_ARCHIVE_PENDING") {
        scheduledMountIDs.archiveRepackPending.emplace_back(mountId);
      } else if (queueType == "REPACK_ARCHIVE_ACTIVE") {
        scheduledMountIDs.archiveRepackActive.emplace_back(mountId);
      } else if (queueType == "REPACK_RETRIEVE_PENDING") {
        scheduledMountIDs.retrieveRepackPending.emplace_back(mountId);
      } else if (queueType == "REPACK_RETRIEVE_ACTIVE") {
        scheduledMountIDs.retrieveRepackActive.emplace_back(mountId);
      } else {
        lc.log(log::WARNING, "In RelationalDB::fetchDeadMountCandidates(): Unknown QUEUE_TYPE: " + queueType);
      }
    }
    txn.setRowCountForTelemetry(rset.getNbRowsRetrieved());
    txn.commit();
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(log::ERR, "In RelationalDB::fetchDeadMountCandidates(): failed to get distinct MOUNT_IDs from the queues.");
    txn.abort();
  }
  return scheduledMountIDs;
}

cta::common::dataStructures::DeadMountCandidateIDs RelationalDB::getDeadMounts(uint64_t inactiveTimeLimit,
                                                                               log::LogContext& lc) {
  // Get all active mount IDs for drives which do have an active mount registered in the catalogue
  std::unordered_map<std::string, std::optional<uint64_t>> driveNameMountIdOpt =
    m_catalogue.DriveState()->getTapeDriveMountIDs();
  log::ScopedParamContainer params(lc);
  std::unordered_set<uint64_t> activeMountIds;
  activeMountIds.reserve(driveNameMountIdOpt.size());

  for (const auto& kv : driveNameMountIdOpt) {
    if (kv.second) {
      activeMountIds.insert(*kv.second);
    }
  }
  params.add("activeCatalogueMountIdCount", activeMountIds.size());
  lc.log(cta::log::INFO, "Fetched mounts registered in catalogue for active drives.");
  // Get all active mount IDs from the Scheduler DB
  cta::common::dataStructures::DeadMountCandidateIDs scheduledMountIDs =
    fetchDeadMountCandidates(inactiveTimeLimit, lc);
  params.add("archivePendingDeadMountIdsCount", scheduledMountIDs.archivePending.size());
  params.add("archiveActiveDeadMountIdsCount", scheduledMountIDs.archiveActive.size());
  params.add("retrievePendingDeadMountIdsCount", scheduledMountIDs.retrievePending.size());
  params.add("retrieveActiveDeadMountIdsCount", scheduledMountIDs.retrieveActive.size());
  params.add("archiveRepackPendingDeadMountIdsCount", scheduledMountIDs.archiveRepackPending.size());
  params.add("archiveRepackActiveDeadMountIdsCount", scheduledMountIDs.archiveRepackActive.size());
  params.add("retrieveRepackPendingDeadMountIdsCount", scheduledMountIDs.retrieveRepackPending.size());
  params.add("retrieveRepackActiveDeadMountIdsCount", scheduledMountIDs.retrieveRepackActive.size());
  lc.log(cta::log::INFO, "Fetched dead mounts from scheduler DB.");

  /* We will now filter out all Mount IDs which are still reported as alive in the catalogue
   * in order to be sure no active processes from the mount will be changing the DB rows
   * (in case of wrong timeout input e.g.)
   */
  // Helper lambda to remove IDs present in activeSet
  auto removeActiveIds = [&activeMountIds](std::vector<uint64_t>& vec) {
    std::erase_if(vec, [&activeMountIds](uint64_t id) { return activeMountIds.count(id) > 0; });
  };
  removeActiveIds(scheduledMountIDs.archivePending);
  removeActiveIds(scheduledMountIDs.archiveActive);
  removeActiveIds(scheduledMountIDs.retrievePending);
  removeActiveIds(scheduledMountIDs.retrieveActive);
  removeActiveIds(scheduledMountIDs.archiveRepackPending);
  removeActiveIds(scheduledMountIDs.archiveRepackActive);
  removeActiveIds(scheduledMountIDs.retrieveRepackPending);
  removeActiveIds(scheduledMountIDs.retrieveRepackActive);
  params.add("archivePendingDeadMountIdsCount", scheduledMountIDs.archivePending.size());
  params.add("archiveActiveDeadMountIdsCount", scheduledMountIDs.archiveActive.size());
  params.add("retrievePendingDeadMountIdsCount", scheduledMountIDs.retrievePending.size());
  params.add("retrieveActiveDeadMountIdsCount", scheduledMountIDs.retrieveActive.size());
  params.add("archiveRepackPendingDeadMountIdsCount", scheduledMountIDs.archiveRepackPending.size());
  params.add("archiveRepackActiveDeadMountIdsCount", scheduledMountIDs.archiveRepackActive.size());
  params.add("retrieveRepackPendingDeadMountIdsCount", scheduledMountIDs.retrieveRepackPending.size());
  params.add("retrieveRepackActiveDeadMountIdsCount", scheduledMountIDs.retrieveRepackActive.size());
  lc.log(cta::log::INFO, "In RelationalDB::getDeadMounts(): Found dead mounts which need job rescheduling.");
  return scheduledMountIDs;
}

std::string RelationalDB::getQueueTypePrefix(bool isArchive, bool isRepack) {
  std::string prefix;

  if (isRepack) {
    prefix += "REPACK_";
  }

  prefix += isArchive ? "ARCHIVE_" : "RETRIEVE_";

  return prefix;
}

BatchOutcome RelationalDB::handleInactiveMountPendingQueues(const std::vector<uint64_t>& deadMountIds,
                                                            size_t batchSize,
                                                            bool isArchive,
                                                            bool isRepack,
                                                            log::LogContext& lc) {
  BatchOutcome outcome;
  if (deadMountIds.empty()) {
    return outcome;
  }
  std::string queueTypePrefix = getQueueTypePrefix(isArchive, isRepack);
  // Cleaning up the PENDING tables
  // TO-DO look at the ARCHIVE_PENDING_QUEUE for
  // any jobs with assigned MOUNT_ID for which there are no active MOUNTS and sets their
  // MOUNT_ID to NULL freeing them to be requeued to new drive queues
  // Getting the JOB IDs of dead mounts to requeue from ACTIVE to PENDING TABLE
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock(queueTypePrefix + "handleInactiveMountPendingQueues");
  std::string mount_ids_array = "";
  for (size_t i = 0; i < deadMountIds.size(); ++i) {
    const auto& deadMountId = deadMountIds[i];
    mount_ids_array += std::to_string(deadMountId);
    if (i < deadMountIds.size() - 1) {
      mount_ids_array += ", ";
    }
  }
  try {
    std::string sql = R"SQL(
      WITH TMP_INACTIVE_MOUNT_IDS(MOUNT_ID) AS (
        SELECT unnest(ARRAY[
    )SQL";
    sql += mount_ids_array + R"SQL( ]::BIGINT[]) AS MOUNT_ID
      ),
      JOB_IDS_FOR_UPDATE AS ( SELECT a.job_id AS JOB_ID
          FROM
    )SQL";
    sql += queueTypePrefix + R"SQL(PENDING_QUEUE a
          JOIN TMP_INACTIVE_MOUNT_IDS t
            ON a.mount_id = t.mount_id
          ORDER BY a.job_id
          LIMIT :LIMIT
          FOR UPDATE SKIP LOCKED
      ) UPDATE
    )SQL";
    sql += queueTypePrefix + R"SQL(PENDING_QUEUE pq SET MOUNT_ID = NULL
      FROM JOB_IDS_FOR_UPDATE jid WHERE pq.JOB_ID = jid.JOB_ID
    )SQL";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindUint64(":LIMIT", batchSize);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateInactiveMountInPendingQueue);
    stmt.executeNonQuery();
    uint64_t njobs = stmt.getNbAffectedRows();
    txn.setRowCountForTelemetry(njobs);
    txn.commit();
    // The SELECT ... FOR UPDATE SKIP LOCKED feeds the UPDATE directly, so every selected row is
    // also updated: committed == selected == njobs, and njobs == batchSize signals a full batch.
    outcome.selected = njobs;
    outcome.committed = njobs;
    outcome.fullBatch = njobs == batchSize;

    cta::log::ScopedParamContainer(lc)
      .add("nrows", njobs)
      .add("queueTypePrefix", queueTypePrefix)
      .log(cta::log::INFO, "In RelationalDB::handleInactiveMountQueues(): Cleaned up PENDING table.");
    return outcome;
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(log::ERR, "In RelationalDB::handleInactiveMountQueues(): Failed cleaned up PENDING table.");
    txn.abort();
    // A rollback is not an empty queue: mark it deferred so the caller keeps the heartbeat.
    outcome.deferred = true;
  }
  return outcome;
}

namespace {
std::string joinMountIds(const std::vector<uint64_t>& deadMountIds) {
  std::string mountIdsArray;
  for (size_t i = 0; i < deadMountIds.size(); ++i) {
    mountIdsArray += std::to_string(deadMountIds[i]);
    if (i < deadMountIds.size() - 1) {
      mountIdsArray += ", ";
    }
  }
  return mountIdsArray;
}
}  // namespace

BatchOutcome RelationalDB::handleInactiveMountActiveQueues(const std::vector<uint64_t>& deadMountIds,
                                                           size_t batchSize,
                                                           bool isArchive,
                                                           bool isRepack,
                                                           log::LogContext& lc) {
  BatchOutcome outcome;
  if (deadMountIds.empty()) {
    return outcome;
  }
  if (isArchive) {
    // An archive job can be orphaned AFTER its tape write and catalogue update succeeded: only the
    // scheduler bookkeeping write failed (even through retryWithBackoff()), the session ended, and
    // the row is still at AJS_ToTransferFor*. Requeueing such a job writes the copy to tape again,
    // the catalogue rejects the duplicate, and an archived file ends in ARCHIVE_FAILED_QUEUE. So
    // reconcile against the catalogue first - a batched lookup, outside any scheduler row locks -
    // and replay the completion transition for confirmed copies instead of requeueing them.
    std::vector<OrphanedArchiveJobIdentity> candidates;
    try {
      candidates = fetchOrphanedArchiveJobIdentities(deadMountIds, batchSize, isRepack, lc);
    } catch (exception::Exception& ex) {
      // A failed read says nothing about whether jobs remain. Returning 0 here would let the
      // caller retire the mount's heartbeat - the only thing future sweeps find dead mounts by -
      // and strand the jobs permanently. Defer instead.
      log::ScopedParamContainer(lc)
        .add(semconv::log::exceptionMessage, ex.getMessageValue())
        .log(log::ERR,
             "In RelationalDB::handleInactiveMountActiveQueues(): failed to read orphaned archive jobs; deferring "
             "the batch to a later pass.");
      outcome.deferred = true;
      return outcome;
    }
    if (candidates.empty()) {
      // A clean check that genuinely found nothing: the caller may retire the heartbeat.
      return outcome;
    }
    std::set<uint64_t> confirmedJobIds;
    std::map<uint64_t, std::string> vidCorrections;  // confirmed job -> actual catalogue VID, when it differs
    try {
      confirmedJobIds = lookupCataloguedOrphanCopies(candidates, vidCorrections, lc);
    } catch (exception::NotImplementedException&) {
      // A catalogue backend without tape-file lookup (unit tests' dummy) cannot hold a catalogued
      // copy either - fall through with nothing confirmed, i.e. the plain requeue of old.
    } catch (exception::Exception& ex) {
      // No evidence either way: requeueing now could duplicate a tape write, so defer the whole
      // batch to a later pass (a catalogue outage stalls every mount anyway).
      log::ScopedParamContainer(lc)
        .add(semconv::log::exceptionMessage, ex.getMessageValue())
        .log(log::ERR,
             "In RelationalDB::handleInactiveMountActiveQueues(): catalogue reconciliation failed; deferring the "
             "orphaned archive job batch to a later pass.");
      outcome.selected = candidates.size();
      outcome.deferred = true;
      return outcome;
    }
    outcome = rescueOrphanedArchiveJobs(deadMountIds, candidates, confirmedJobIds, vidCorrections, isRepack, lc);
    // The rescue acts on exactly the page fetched above, so a page that came back full is the
    // backlog signal. Only this function knows the batch size, so the flag is set here.
    outcome.fullBatch = outcome.selected == batchSize;
    return outcome;
  }
  // Retrieve: no catalogue write exists, so a re-read is always safe - plain requeue.
  uint64_t njobs = 0;
  std::string queueTypePrefix = getQueueTypePrefix(isArchive, isRepack);
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock(queueTypePrefix + "handleInactiveMountActiveQueues");
  try {
    std::string sql = R"SQL(
      WITH TMP_INACTIVE_MOUNT_IDS(MOUNT_ID) AS (
        SELECT unnest(ARRAY[
    )SQL";
    sql += joinMountIds(deadMountIds) + R"SQL( ]::BIGINT[]) AS MOUNT_ID
      ) SELECT a.job_id AS JOB_ID
          FROM
    )SQL";
    sql += queueTypePrefix + R"SQL(ACTIVE_QUEUE a
        JOIN TMP_INACTIVE_MOUNT_IDS t
          ON a.mount_id = t.mount_id
        WHERE a.IS_REPORTING IS FALSE
          AND a.STATUS = :STATUS
        ORDER BY a.job_id
        LIMIT :LIMIT
        FOR UPDATE SKIP LOCKED
    )SQL";
    auto stmt = txn.getConn().createStmt(sql);
    auto status = schedulerdb::RetrieveJobStatus::RJS_ToTransfer;
    stmt.bindString(":STATUS", to_string(status));
    stmt.bindUint64(":LIMIT", batchSize);
    auto rset = stmt.executeQuery();
    std::list<std::string> jobIDsList;
    while (rset.next()) {
      jobIDsList.emplace_back(std::to_string(rset.columnUint64("JOB_ID")));
      ++njobs;
    }
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectInactiveMountInActiveQueue);
    txn.setRowCountForTelemetry(rset.getNbRowsRetrieved());
    cta::log::ScopedParamContainer(lc)
      .add("njobs_found", rset.getNbRowsRetrieved())
      .add("queueTypePrefix", queueTypePrefix)
      .log(cta::log::INFO, "In RelationalDB::handleInactiveMountQueues(): Selected rows for cleaning up ACTIVE table.");
    uint64_t nrows = schedulerdb::postgres::RetrieveJobQueueRow::requeueJobBatch(txn, status, jobIDsList, isRepack);
    txn.commit();
    cta::log::ScopedParamContainer(lc)
      .add("nrows_requeued", nrows)
      .add("queueTypePrefix", queueTypePrefix)
      .log(cta::log::INFO,
           "In RelationalDB::handleInactiveMountActiveQueues(): Requeued rows from ACTIVE to PENDING queue.");
    if (nrows != njobs) {
      lc.log(cta::log::ERR,
             "In RelationalDB::handleInactiveMountActiveQueues(): Number of jobs selected for requeueing does not "
             "correspond to number of jobs requeued !");
    }
    outcome.selected = njobs;
    outcome.committed = nrows;
    outcome.fullBatch = njobs == batchSize;
    return outcome;
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(log::ERR,
           "In RelationalDB::handleInactiveMountActiveQueues(): failed to requeue rows from ACTIVE to PENDING queue.");
    txn.abort();
    // The select counted njobs before the requeue failed; report it, but deferred so the caller
    // keeps the heartbeat and retries next cycle rather than looping on a failing batch.
    outcome.selected = njobs;
    outcome.deferred = true;
  }
  return outcome;
}

std::vector<RelationalDB::OrphanedArchiveJobIdentity>
RelationalDB::fetchOrphanedArchiveJobIdentities(const std::vector<uint64_t>& deadMountIds,
                                                size_t batchSize,
                                                bool isRepack,
                                                log::LogContext& lc) {
  std::vector<OrphanedArchiveJobIdentity> ret;
  if (deadMountIds.empty()) {
    return ret;
  }
  const std::string queueTypePrefix = getQueueTypePrefix(true, isRepack);
  // A read failure propagates to the caller: it must NOT be mistaken for "no jobs left".
  auto conn = m_connPool.getConn();
  std::string sql = R"SQL(
    WITH TMP_INACTIVE_MOUNT_IDS(MOUNT_ID) AS (
      SELECT unnest(ARRAY[
  )SQL";
  // Repack jobs also carry the repack SOURCE VID (REPACK_REQUEST_TRACKING.VID) so reconciliation can
  // tell a copy still on the source tape (replacement never written -> requeue) from one on this
  // mount's destination tape (write committed -> replay completion). The user queue has no
  // REPACK_REQUEST_ID.
  const std::string sourceVidSelect = isRepack ? "rr.VID AS SOURCE_VID" : "CAST(NULL AS VARCHAR(20)) AS SOURCE_VID";
  const std::string sourceVidJoin =
    isRepack ? "LEFT JOIN REPACK_REQUEST_TRACKING rr ON a.REPACK_REQUEST_ID = rr.REPACK_REQUEST_ID" : "";
  sql += joinMountIds(deadMountIds) + R"SQL( ]::BIGINT[]) AS MOUNT_ID
    ) SELECT a.JOB_ID, a.ARCHIVE_FILE_ID, a.COPY_NB, a.VID, a.TAPE_POOL, a.REQUEST_JOB_COUNT, )SQL";
  sql += sourceVidSelect + R"SQL(
        FROM
  )SQL";
  sql += queueTypePrefix + R"SQL(ACTIVE_QUEUE a
      JOIN TMP_INACTIVE_MOUNT_IDS t
        ON a.mount_id = t.mount_id
      )SQL";
  sql += sourceVidJoin + R"SQL(
      WHERE a.IS_REPORTING IS FALSE
        AND a.STATUS = :STATUS
      ORDER BY COALESCE(a.LAST_UPDATE_TIME, 0), a.JOB_ID
      LIMIT :LIMIT
  )SQL";
  auto stmt = conn.createStmt(sql);
  const auto status = isRepack ? schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack :
                                 schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser;
  stmt.bindString(":STATUS", to_string(status));
  stmt.bindUint64(":LIMIT", batchSize);
  conn.setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectInactiveMountInActiveQueue);
  auto rset = stmt.executeQuery();
  while (rset.next()) {
    OrphanedArchiveJobIdentity identity;
    identity.jobId = rset.columnUint64NoOpt("JOB_ID");
    identity.archiveFileId = rset.columnUint64NoOpt("ARCHIVE_FILE_ID");
    identity.copyNb = static_cast<uint32_t>(rset.columnUint64NoOpt("COPY_NB"));
    identity.vid = rset.columnOptionalString("VID").value_or("");
    identity.sourceVid = rset.columnOptionalString("SOURCE_VID").value_or("");
    identity.tapePool = rset.columnOptionalString("TAPE_POOL").value_or("");
    identity.requestJobCount = static_cast<uint32_t>(rset.columnUint64NoOpt("REQUEST_JOB_COUNT"));
    ret.emplace_back(std::move(identity));
  }
  return ret;
}

std::set<uint64_t> RelationalDB::lookupCataloguedOrphanCopies(const std::vector<OrphanedArchiveJobIdentity>& candidates,
                                                              std::map<uint64_t, std::string>& vidCorrections,
                                                              log::LogContext& lc) {
  std::set<uint64_t> confirmedJobIds;
  if (candidates.empty()) {
    return confirmedJobIds;
  }

  // ONE batched catalogue query, keyed on the IMMUTABLE ARCHIVE_FILE_ID. NOT on DISK_FILE_ID: CTA
  // can change a file's disk file id independently of its tape copies, so a copy that was actually
  // written (archive file id and copy number unchanged) would vanish from a disk-file-id query and
  // get requeued for a duplicate tape write the catalogue rejects. Archive files with no tape copies
  // are simply absent from the result (never written -> requeue). Runs outside any scheduler lock.
  std::set<uint64_t> archiveFileIds;
  for (const auto& c : candidates) {
    archiveFileIds.insert(c.archiveFileId);
  }
  const auto catalogueFiles = m_catalogue.ArchiveFile()->getArchiveFilesByArchiveFileIds(archiveFileIds);
  std::map<uint64_t, const common::dataStructures::ArchiveFile*> byArchiveFileId;
  for (const auto& archiveFile : catalogueFiles) {
    byArchiveFileId[archiveFile.archiveFileID] = &archiveFile;  // list elements are stable
  }
  // Confirmed job -> the tape the catalogue holds its copy on, for the placement check below.
  std::map<uint64_t, std::string> confirmedCatalogueVids;

  for (const auto& candidate : candidates) {
    const auto found = byArchiveFileId.find(candidate.archiveFileId);
    if (found == byArchiveFileId.end()) {
      continue;  // archive file not catalogued (never written) -> requeue
    }
    for (const auto& tapeFile : found->second->tapeFiles) {
      if (static_cast<uint32_t>(tapeFile.copyNb) != candidate.copyNb) {
        continue;
      }
      // COPY_NB is catalogued. A repack copy still on the SOURCE tape means the replacement write
      // never committed -> requeue (do NOT confirm). Any other (non-source) tape means copy N is
      // durably on tape -> confirm; if it is a tape other than the one this mount targeted, record
      // the actual VID so the completion credits the real tape, not the never-written target. A user
      // archive has no source tape and, by catalogue UNIQUE(ARCHIVE_FILE_ID, COPY_NB) plus
      // reconcile-before-requeue, can only be catalogued on its own VID, so it always confirms.
      if (!candidate.sourceVid.empty() && tapeFile.vid == candidate.sourceVid) {
        log::ScopedParamContainer(lc)
          .add("jobId", candidate.jobId)
          .add("archiveFileId", candidate.archiveFileId)
          .add("copyNb", candidate.copyNb)
          .add("destinationVid", candidate.vid)
          .add("sourceVid", candidate.sourceVid)
          .log(log::INFO,
               "In RelationalDB::lookupCataloguedOrphanCopies(): orphaned repack copy still on its source "
               "tape; requeueing to re-drive the replacement write.");
      } else {
        confirmedJobIds.insert(candidate.jobId);
        confirmedCatalogueVids[candidate.jobId] = tapeFile.vid;
        if (tapeFile.vid != candidate.vid) {
          vidCorrections[candidate.jobId] = tapeFile.vid;
          log::ScopedParamContainer(lc)
            .add("jobId", candidate.jobId)
            .add("archiveFileId", candidate.archiveFileId)
            .add("copyNb", candidate.copyNb)
            .add("targetVid", candidate.vid)
            .add("catalogueVid", tapeFile.vid)
            .log(log::WARNING,
                 "In RelationalDB::lookupCataloguedOrphanCopies(): orphaned copy catalogued on a different tape "
                 "than targeted; completing against the actual tape - the copy is durably archived.");
        }
      }
      break;
    }
    // archive file exists but COPY_NB absent -> the write never happened -> requeue.
  }

  // Placement check, batched and diagnostic-only: a confirmed copy may sit on a tape whose pool
  // differs from the job's stored destination pool (route edited between attempts, or the tape
  // moved pools). Completing in place is recovery POLICY, not necessity - the catalogue can replace
  // a copy (recycle log + delete in the replacement transaction), but relocating an already-durable
  // copy would cost a second tape write and recycle a good one - so the mismatch is surfaced for
  // the operator, never auto-rewritten. Guarded: a failure here must not defer the batch.
  if (!confirmedCatalogueVids.empty()) {
    try {
      std::set<std::string, std::less<>> vids;
      for (const auto& [jobId, vid] : confirmedCatalogueVids) {
        vids.insert(vid);
      }
      const auto tapesByVid = m_catalogue.Tape()->getTapesByVid(vids);
      for (const auto& candidate : candidates) {
        const auto confirmedVid = confirmedCatalogueVids.find(candidate.jobId);
        if (confirmedVid == confirmedCatalogueVids.end() || candidate.tapePool.empty()) {
          continue;
        }
        const auto tape = tapesByVid.find(confirmedVid->second);
        if (tape != tapesByVid.end() && tape->second.tapePoolName != candidate.tapePool) {
          log::ScopedParamContainer(lc)
            .add("jobId", candidate.jobId)
            .add("archiveFileId", candidate.archiveFileId)
            .add("copyNb", candidate.copyNb)
            .add("storedDestinationPool", candidate.tapePool)
            .add("catalogueVid", confirmedVid->second)
            .add("cataloguePool", tape->second.tapePoolName)
            .log(log::WARNING,
                 "In RelationalDB::lookupCataloguedOrphanCopies(): confirmed copy is catalogued in a different "
                 "tape pool than the job's stored destination; completing anyway - a catalogued copy cannot be "
                 "re-written - and surfacing the placement mismatch.");
        }
      }
    } catch (exception::Exception& ex) {
      log::ScopedParamContainer(lc)
        .add(semconv::log::exceptionMessage, ex.getMessageValue())
        .log(log::WARNING,
             "In RelationalDB::lookupCataloguedOrphanCopies(): placement check skipped (tape lookup failed); "
             "confirmed copies are completed regardless.");
    }
  }

  if (!confirmedJobIds.empty()) {
    log::ScopedParamContainer(lc)
      .add("candidates", candidates.size())
      .add("confirmedCataloguedCopies", confirmedJobIds.size())
      .log(log::INFO,
           "In RelationalDB::lookupCataloguedOrphanCopies(): found orphaned jobs whose tape write is already "
           "catalogued; replaying their completion instead of requeueing.");
  }
  return confirmedJobIds;
}

BatchOutcome RelationalDB::rescueOrphanedArchiveJobs(const std::vector<uint64_t>& deadMountIds,
                                                     const std::vector<OrphanedArchiveJobIdentity>& candidates,
                                                     const std::set<uint64_t>& confirmedJobIds,
                                                     const std::map<uint64_t, std::string>& vidCorrections,
                                                     bool isRepack,
                                                     log::LogContext& lc) {
  BatchOutcome outcome;
  if (deadMountIds.empty() || candidates.empty()) {
    return outcome;
  }
  // A non-empty page was attempted: selected is never 0 here, so the caller cannot retire the
  // mount's heartbeat while jobs may remain. committed stays 0 unless the transaction commits.
  outcome.selected = candidates.size();
  const std::string queueTypePrefix = getQueueTypePrefix(true, isRepack);
  const auto transferStatus = isRepack ? schedulerdb::ArchiveJobStatus::AJS_ToTransferForRepack :
                                         schedulerdb::ArchiveJobStatus::AJS_ToTransferForUser;
  // Partition in memory FIRST, over exactly the candidates the catalogue was asked about - a
  // fresh LIMIT scan here could pull in jobs outside that page and requeue an unchecked,
  // possibly already-catalogued copy. Every candidate is either confirmed (replay completion) or,
  // by default, requeued: reconciliation never leaves a job for an operator, so there is no
  // deferred bucket and nothing can stay in ACTIVE indefinitely.
  std::string requeueCandidateIdList;
  // Confirmed candidates with the ORIGINAL VID they were reconciled at. The catalogue is read before
  // this transaction's lock (so it never holds scheduler row locks), so the "confirmed" verdict can
  // be stale by the time we lock: if an operator removed the catalogued copy and a later pass
  // requeued the job, a live mount could re-dispatch it onto a new attempt. The single-copy replay
  // already guards MOUNT_ID, but the group replays settle by request/repack id and the VID fix guards
  // only status - so the buckets below are built only from candidates that REVALIDATE under the lock
  // (same dead mount, VID, transfer status, not reporting), never acting on a live new attempt.
  std::vector<std::pair<uint64_t, std::string>> confirmedJobVids;
  auto appendId = [](std::string& list, uint64_t jobId) {
    if (!list.empty()) {
      list += ",";
    }
    list += std::to_string(jobId);
  };
  for (const auto& candidate : candidates) {
    if (confirmedJobIds.count(candidate.jobId) != 0) {
      confirmedJobVids.emplace_back(candidate.jobId, candidate.vid);
    } else {
      appendId(requeueCandidateIdList, candidate.jobId);
    }
  }
  // Multi-copy candidates whose group this transaction will touch in EITHER bucket (a requeued
  // sibling AND a replayed sibling of one group is the problematic mix). Single-copy user and
  // single-copy repack jobs have no group lock anywhere, so they need no pre-lock.
  std::vector<std::string> groupLockJobIds;
  for (const auto& candidate : candidates) {
    if (candidate.requestJobCount > 1) {
      groupLockJobIds.emplace_back(std::to_string(candidate.jobId));
    }
  }
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock(queueTypePrefix + "handleInactiveMountActiveQueues");
  try {
    // Pre-lock every affected group's rows in the canonical order BEFORE touching either bucket.
    // Otherwise the requeue bucket could lock a higher-id sibling first, then the replay's group
    // lock would ask for a lower-id sibling - the reverse of the order a concurrent live settlement
    // uses, deadlocking (AB-BA). Taken in the established order, the later per-row requeue and the
    // replay's own group locks are re-entrant, and no settler can interleave in reverse.
    if (!groupLockJobIds.empty()) {
      if (isRepack) {
        schedulerdb::postgres::ArchiveJobQueueRow::lockOrphanRepackGroupsForRescue(txn, groupLockJobIds);
      } else {
        schedulerdb::postgres::ArchiveJobQueueRow::lockOrphanArchiveGroupsForRescue(txn, groupLockJobIds);
      }
    }
    // Revalidate the confirmed jobs UNDER the lock before any correction or replay (see the note
    // above the confirmedJobVids build): only rows still owned by a dead mount, still at the transfer
    // status, still not reporting, and still on their original VID are the SAME attempt we
    // reconciled; anything else is a live new attempt and is left for a later pass. SKIP LOCKED drops
    // a row held elsewhere.
    std::set<uint64_t> revalidatedConfirmed;
    if (!confirmedJobVids.empty()) {
      std::string sql = "SELECT a.JOB_ID FROM " + queueTypePrefix + "ACTIVE_QUEUE a JOIN (VALUES ";
      for (size_t i = 0; i < confirmedJobVids.size(); ++i) {
        if (i > 0) {
          sql += ",";
        }
        const std::string s = std::to_string(i);
        sql += "(:J" + s + "::BIGINT, :V" + s + "::VARCHAR)";
      }
      sql += ") v(job_id, vid) ON a.JOB_ID = v.job_id AND a.VID = v.vid WHERE a.MOUNT_ID = ANY(ARRAY[";
      sql += joinMountIds(deadMountIds)
             + "]::BIGINT[]) AND a.STATUS = :STATUS AND a.IS_REPORTING IS FALSE "
               "ORDER BY a.JOB_ID FOR UPDATE OF a SKIP LOCKED";
      auto stmt = txn.getConn().createStmt(sql);
      for (size_t i = 0; i < confirmedJobVids.size(); ++i) {
        const std::string s = std::to_string(i);
        stmt.bindUint64(":J" + s, confirmedJobVids[i].first);
        stmt.bindString(":V" + s, confirmedJobVids[i].second);
      }
      stmt.bindString(":STATUS", to_string(transferStatus));
      auto rset = stmt.executeQuery();
      while (rset.next()) {
        revalidatedConfirmed.insert(rset.columnUint64NoOpt("JOB_ID"));
      }
    }
    // Confirmed buckets built from the REVALIDATED jobs only.
    std::string confirmedSingleCopyIdList;
    std::vector<std::string> confirmedMultiCopy;
    std::vector<std::string> confirmedRepack;
    for (const auto& candidate : candidates) {
      if (revalidatedConfirmed.count(candidate.jobId) == 0) {
        continue;
      }
      if (isRepack) {
        confirmedRepack.emplace_back(std::to_string(candidate.jobId));
      } else if (candidate.requestJobCount > 1) {
        confirmedMultiCopy.emplace_back(std::to_string(candidate.jobId));
      } else {
        appendId(confirmedSingleCopyIdList, candidate.jobId);
      }
    }
    // Correct the VID of any revalidated copy found catalogued on a tape OTHER than the one it
    // targeted, BEFORE the completion replay settles it: the success sweep groups archived counts and
    // bytes by the row's VID, so without this it would credit a tape that never received the copy.
    std::vector<std::pair<uint64_t, std::string>> vidFixes;
    for (const auto& [jobId, vid] : vidCorrections) {
      if (revalidatedConfirmed.count(jobId) != 0) {
        vidFixes.emplace_back(jobId, vid);
      }
    }
    if (!vidFixes.empty()) {
      std::string sql = R"SQL(UPDATE )SQL";
      sql += queueTypePrefix + R"SQL(ACTIVE_QUEUE a SET VID = v.vid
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
      stmt.bindString(":STATUS", to_string(transferStatus));
      stmt.executeNonQuery();
    }
    // Requeue bucket: re-select BY ID, revalidating mount, status and IS_REPORTING under
    // FOR UPDATE SKIP LOCKED - a row that moved on or is held elsewhere simply drops out and is
    // examined again on a later pass, never requeued unchecked.
    uint64_t nrequeued = 0;
    if (!requeueCandidateIdList.empty()) {
      std::string sql = R"SQL(
        WITH TMP_INACTIVE_MOUNT_IDS(MOUNT_ID) AS (
          SELECT unnest(ARRAY[
      )SQL";
      sql += joinMountIds(deadMountIds) + R"SQL( ]::BIGINT[]) AS MOUNT_ID
        ) SELECT a.JOB_ID
            FROM
      )SQL";
      sql += queueTypePrefix + R"SQL(ACTIVE_QUEUE a
          JOIN TMP_INACTIVE_MOUNT_IDS t
            ON a.mount_id = t.mount_id
          WHERE a.JOB_ID IN ()SQL";
      sql += requeueCandidateIdList + R"SQL()
            AND a.IS_REPORTING IS FALSE
            AND a.STATUS = :STATUS
          ORDER BY a.JOB_ID
          FOR UPDATE SKIP LOCKED
      )SQL";
      auto stmt = txn.getConn().createStmt(sql);
      stmt.bindString(":STATUS", to_string(transferStatus));
      auto rset = stmt.executeQuery();
      std::list<std::string> revalidatedRequeueIds;
      while (rset.next()) {
        revalidatedRequeueIds.emplace_back(std::to_string(rset.columnUint64NoOpt("JOB_ID")));
      }
      txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbSelectInactiveMountInActiveQueue);
      if (!revalidatedRequeueIds.empty()) {
        nrequeued = schedulerdb::postgres::ArchiveJobQueueRow::requeueJobBatch(txn,
                                                                               transferStatus,
                                                                               revalidatedRequeueIds,
                                                                               isRepack);
      }
    }
    // Completion replays. Single-copy is a guarded in-place flip (mount + status revalidated in
    // the statement itself); multi-copy and repack go through the settlement functions, whose group
    // locks were already taken above in the canonical order (re-entrant here) - their monotonic
    // guards make a replay of an already-settled group a no-op, and a row that moved on no longer
    // matches.
    uint64_t ncompleted = 0;
    if (!confirmedSingleCopyIdList.empty()) {
      std::string sql = R"SQL(
        WITH TMP_INACTIVE_MOUNT_IDS(MOUNT_ID) AS (
          SELECT unnest(ARRAY[
      )SQL";
      sql += joinMountIds(deadMountIds) + R"SQL( ]::BIGINT[]) AS MOUNT_ID
        )
        UPDATE ARCHIVE_ACTIVE_QUEUE a
        SET STATUS = :NEW_STATUS,
            LAST_UPDATE_TIME = EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::BIGINT
        FROM TMP_INACTIVE_MOUNT_IDS t
        WHERE a.MOUNT_ID = t.MOUNT_ID
          AND a.JOB_ID IN ()SQL";
      sql += confirmedSingleCopyIdList + R"SQL()
          AND a.STATUS = :OLD_STATUS
      )SQL";
      auto updStmt = txn.getConn().createStmt(sql);
      updStmt.bindString(":NEW_STATUS", to_string(schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForSuccess));
      updStmt.bindString(":OLD_STATUS", to_string(transferStatus));
      updStmt.executeNonQuery();
      ncompleted += updStmt.getNbAffectedRows();
    }
    if (!confirmedMultiCopy.empty()) {
      ncompleted += schedulerdb::postgres::ArchiveJobQueueRow::updateMultiCopyJobSuccess(txn, confirmedMultiCopy);
    }
    if (!confirmedRepack.empty()) {
      ncompleted += schedulerdb::postgres::ArchiveJobQueueRow::updateRepackJobSuccess(txn, confirmedRepack);
    }
    txn.setRowCountForTelemetry(candidates.size());
    txn.commit();
    outcome.committed = nrequeued + ncompleted;
    cta::log::ScopedParamContainer(lc)
      .add("ncandidates", candidates.size())
      .add("nrows_requeued", nrequeued)
      .add("nrows_completed", ncompleted)
      .add("queueTypePrefix", queueTypePrefix)
      .log(cta::log::INFO,
           "In RelationalDB::rescueOrphanedArchiveJobs(): requeued and/or completed orphaned archive jobs.");
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(log::ERR, "In RelationalDB::rescueOrphanedArchiveJobs(): failed to rescue orphaned archive jobs.");
    txn.abort();
    // Nothing committed on rollback: deferred keeps the heartbeat and leaves the page for next cycle.
    outcome.deferred = true;
  }
  return outcome;
}

std::vector<RelationalDB::FailedQueueTable> RelationalDB::allFailedQueueTables() {
  return {FailedQueueTable::Archive,
          FailedQueueTable::RepackArchive,
          FailedQueueTable::RepackRetrieve,
          FailedQueueTable::Retrieve};
}

std::vector<RelationalDB::ReportingQueueTable> RelationalDB::allReportingQueueTables() {
  return {ReportingQueueTable::Archive, ReportingQueueTable::Retrieve};
}

const char* RelationalDB::tableName(FailedQueueTable table) {
  switch (table) {
    case FailedQueueTable::Archive:
      return "ARCHIVE_FAILED_QUEUE";
    case FailedQueueTable::RepackArchive:
      return "REPACK_ARCHIVE_FAILED_QUEUE";
    case FailedQueueTable::RepackRetrieve:
      return "REPACK_RETRIEVE_FAILED_QUEUE";
    case FailedQueueTable::Retrieve:
      return "RETRIEVE_FAILED_QUEUE";
  }
  throw exception::Exception("In RelationalDB::tableName(): unknown FailedQueueTable value.");
}

const char* RelationalDB::tableName(ReportingQueueTable table) {
  switch (table) {
    case ReportingQueueTable::Archive:
      return "ARCHIVE_ACTIVE_QUEUE";
    case ReportingQueueTable::Retrieve:
      return "RETRIEVE_ACTIVE_QUEUE";
  }
  throw exception::Exception("In RelationalDB::tableName(): unknown ReportingQueueTable value.");
}

BatchOutcome RelationalDB::deleteOldFailedQueues(uint64_t deletionAge,
                                                 uint64_t batchSize,
                                                 FailedQueueTable table,
                                                 log::LogContext& lc) {
  BatchOutcome outcome;
  const std::string tbl = tableName(table);
  const uint64_t olderThanTimestamp = (uint64_t) cta::utils::getCurrentEpochTime() - deletionAge;
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock(tbl + "deleteOldFailedQueues");
  try {
    std::string sql = "DELETE FROM " + tbl + R"SQL(
        WHERE JOB_ID IN ( SELECT JOB_ID FROM )SQL"
                      + tbl + R"SQL( WHERE LAST_UPDATE_TIME < :OLDER_THAN_TIMESTAMP
                     ORDER BY PRIORITY DESC, JOB_ID
                     LIMIT :LIMIT
                     FOR UPDATE SKIP LOCKED )
       )SQL";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindUint64(":OLDER_THAN_TIMESTAMP", olderThanTimestamp);
    stmt.bindUint64(":LIMIT", batchSize);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteFailedQueues);
    stmt.executeNonQuery();
    auto nrows = stmt.getNbAffectedRows();
    txn.setRowCountForTelemetry(nrows);
    txn.commit();
    // The DELETE removes exactly the rows its LIMIT'd selection returned, so selected and
    // committed coincide and a full batch means more may be left to delete.
    outcome.selected = nrows;
    outcome.committed = nrows;
    outcome.fullBatch = static_cast<uint64_t>(nrows) == batchSize;
    cta::log::ScopedParamContainer(lc)
      .add("deletedRowsFromTable", tbl)
      .add("deletedRows", nrows)
      .add("olderThanTimestamp", olderThanTimestamp)
      .log(cta::log::INFO, "In RelationalDB::deleteOldFailedQueues(): Deleted old rows from the failed queue table.");
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .add("table", tbl)
      .log(log::ERR,
           "In RelationalDB::deleteOldFailedQueues(): Failed to delete old rows from the failed queue table.");
    txn.abort();
    // Only this table's drain is deferred to the next cycle. The other failed tables are driven by
    // their own routines, so they keep draining.
    outcome.deferred = true;
  }
  return outcome;
}

BatchOutcome RelationalDB::resubmitInactiveReporting(uint64_t deletionAge,
                                                     uint64_t batchSize,
                                                     ReportingQueueTable table,
                                                     log::LogContext& lc) {
  BatchOutcome outcome;
  const std::string tbl = tableName(table);
  const std::string tbl_prefix = table == ReportingQueueTable::Archive ? "ARCHIVE" : "RETRIEVE";
  std::vector<std::string> statusVec;
  if (table == ReportingQueueTable::Archive) {
    statusVec.emplace_back(to_string(schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForSuccess));
    statusVec.emplace_back(to_string(schedulerdb::ArchiveJobStatus::AJS_ToReportToUserForFailure));
  } else {
    statusVec.emplace_back(to_string(schedulerdb::RetrieveJobStatus::RJS_ToReportToUserForSuccess));
    statusVec.emplace_back(to_string(schedulerdb::RetrieveJobStatus::RJS_ToReportToUserForFailure));
  }
  const uint64_t olderThanTimestamp = (uint64_t) cta::utils::getCurrentEpochTime() - deletionAge;
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock(tbl + "_resubmitInactiveReporting");
  try {
    std::string sql = R"SQL(
      WITH SET_SELECTION AS (
        SELECT JOB_ID FROM )SQL";
    sql += tbl;
    sql += R"SQL(
        WHERE STATUS = ANY(ARRAY[
      )SQL";
    // we can move this to new bindArray method for stmt
    std::vector<std::string> placeholderVec;
    for (size_t i = 0; i < statusVec.size(); ++i) {
      std::string plch = std::string(":STATUS") + std::to_string(i + 1);
      placeholderVec.emplace_back(plch);
      sql += plch;
      if (i + 1 < statusVec.size()) {
        sql += std::string(",");
      }
    }
    sql += "]::" + tbl_prefix + "_JOB_STATUS[])";
    sql += R"SQL(
         AND IS_REPORTING IS TRUE AND LAST_UPDATE_TIME < :NOW_MINUS_DELAY
        LIMIT :LIMIT FOR UPDATE SKIP LOCKED)
      UPDATE
      )SQL";
    sql += tbl;
    sql += R"SQL( SET IS_REPORTING = FALSE
        FROM SET_SELECTION
        WHERE
     )SQL";
    sql += tbl + ".JOB_ID = SET_SELECTION.JOB_ID";
    auto stmt = txn.getConn().createStmt(sql);
    // we can move the array binding to new bindArray method for STMT
    for (size_t i = 0; i < statusVec.size(); ++i) {
      stmt.bindString(placeholderVec[i], statusVec[i]);
    }
    stmt.bindUint64(":LIMIT", batchSize);
    stmt.bindUint64(":NOW_MINUS_DELAY", olderThanTimestamp);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbUpdateInactiveReport);
    stmt.executeNonQuery();
    auto nrows = stmt.getNbAffectedRows();
    txn.commit();
    // The UPDATE touches exactly the rows its LIMIT'd selection returned, so selected and committed
    // coincide and a full batch means more may be left to reset.
    outcome.selected = nrows;
    outcome.committed = nrows;
    outcome.fullBatch = nrows == batchSize;
    cta::log::ScopedParamContainer(lc)
      .add("reactivatedReportsInTable", tbl)
      .add("reactivatedReports", nrows)
      .add("olderThanTimestamp", olderThanTimestamp)
      .log(cta::log::INFO, "In RelationalDB::resubmitInactiveReporting(): Reactivated reports for reporting to disk.");
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .add("table", tbl)
      .log(log::ERR, "In RelationalDB::resubmitInactiveReporting(): Failed to reactivate reports for reporting.");
    txn.abort();
    // Only this table's drain is deferred - see deleteOldFailedQueues() for the reasoning.
    outcome.deferred = true;
  }
  return outcome;
}

BatchOutcome RelationalDB::cleanOldMountLastFetchTimes(uint64_t deletionAge, uint64_t batchSize, log::LogContext& lc) {
  BatchOutcome outcome;
  std::string sql;
  uint64_t olderThanTimestamp = (uint64_t) cta::utils::getCurrentEpochTime() - deletionAge;
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock("MOUNT_QUEUE_LAST_FETCH_cleanOldMountLastFetchTimes");
  try {
    // Even an ancient heartbeat must not be deleted while its mount still owns jobs: if catalogue
    // reconciliation keeps deferring (e.g. a long outage) until the heartbeat ages out, deleting it
    // would strand those jobs with no discovery record once the catalogue recovers. The NOT EXISTS
    // guard dispatches on QUEUE_TYPE to the matching queue table and sees ALL rows (locked included),
    // keeping the documented guarantee that heartbeats outlive the jobs they protect. It lives INSIDE
    // the LIMIT'd selection so a page full of still-protected heartbeats cannot starve later eligible
    // ones out of retirement. Each branch is index-only (ACTIVE: IS_REPORTING IS FALSE ->
    // IDX_*_ACTIVE_QUEUE_MOUNT_ID_CLEAN_UP; PENDING: MOUNT_ID -> IDX_*_PENDING_QUEUE_MOUNT_ID_NN) and
    // only one branch runs per row, so no scan.
    sql = R"SQL(
        WITH ROWS_TO_DELETE AS (
          SELECT mh.MOUNT_ID, mh.QUEUE_TYPE
          FROM MOUNT_QUEUE_LAST_FETCH mh
          WHERE mh.LAST_UPDATE_TIME < :OLDER_THAN_TIMESTAMP
          AND NOT (
            (mh.QUEUE_TYPE = 'ARCHIVE_ACTIVE'          AND EXISTS (SELECT 1 FROM ARCHIVE_ACTIVE_QUEUE          q WHERE q.MOUNT_ID = mh.MOUNT_ID AND q.IS_REPORTING IS FALSE))
         OR (mh.QUEUE_TYPE = 'ARCHIVE_PENDING'         AND EXISTS (SELECT 1 FROM ARCHIVE_PENDING_QUEUE         q WHERE q.MOUNT_ID = mh.MOUNT_ID))
         OR (mh.QUEUE_TYPE = 'RETRIEVE_ACTIVE'         AND EXISTS (SELECT 1 FROM RETRIEVE_ACTIVE_QUEUE         q WHERE q.MOUNT_ID = mh.MOUNT_ID AND q.IS_REPORTING IS FALSE))
         OR (mh.QUEUE_TYPE = 'RETRIEVE_PENDING'        AND EXISTS (SELECT 1 FROM RETRIEVE_PENDING_QUEUE        q WHERE q.MOUNT_ID = mh.MOUNT_ID))
         OR (mh.QUEUE_TYPE = 'REPACK_ARCHIVE_ACTIVE'   AND EXISTS (SELECT 1 FROM REPACK_ARCHIVE_ACTIVE_QUEUE   q WHERE q.MOUNT_ID = mh.MOUNT_ID AND q.IS_REPORTING IS FALSE))
         OR (mh.QUEUE_TYPE = 'REPACK_ARCHIVE_PENDING'  AND EXISTS (SELECT 1 FROM REPACK_ARCHIVE_PENDING_QUEUE  q WHERE q.MOUNT_ID = mh.MOUNT_ID))
         OR (mh.QUEUE_TYPE = 'REPACK_RETRIEVE_ACTIVE'  AND EXISTS (SELECT 1 FROM REPACK_RETRIEVE_ACTIVE_QUEUE  q WHERE q.MOUNT_ID = mh.MOUNT_ID AND q.IS_REPORTING IS FALSE))
         OR (mh.QUEUE_TYPE = 'REPACK_RETRIEVE_PENDING' AND EXISTS (SELECT 1 FROM REPACK_RETRIEVE_PENDING_QUEUE q WHERE q.MOUNT_ID = mh.MOUNT_ID))
            )
          ORDER BY mh.LAST_UPDATE_TIME
          LIMIT :LIMIT
          FOR UPDATE SKIP LOCKED
        )
        DELETE FROM MOUNT_QUEUE_LAST_FETCH mf
        USING ROWS_TO_DELETE r
        WHERE (mf.MOUNT_ID, mf.QUEUE_TYPE) = (r.MOUNT_ID, r.QUEUE_TYPE)
       )SQL";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindUint64(":OLDER_THAN_TIMESTAMP", olderThanTimestamp);
    stmt.bindUint64(":LIMIT", batchSize);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteMountLastFetchTimes);
    stmt.executeNonQuery();
    auto nrows = stmt.getNbAffectedRows();
    txn.setRowCountForTelemetry(nrows);
    txn.commit();
    // The DELETE removes exactly the heartbeats its LIMIT'd selection returned, so selected and
    // committed coincide and a full batch means more may be eligible.
    outcome.selected = nrows;
    outcome.committed = nrows;
    outcome.fullBatch = static_cast<uint64_t>(nrows) == batchSize;
    cta::log::ScopedParamContainer(lc)
      .add("deletedRows", nrows)
      .add("olderThanTimestamp", olderThanTimestamp)
      .log(cta::log::INFO,
           "In RelationalDB::cleanOldMountLastFetchTimes(): Deleted old rows from mount last fetch time table.");
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(
        log::ERR,
        "In RelationalDB::cleanOldMountLastFetchTimes(): Failed to delete old rows from mount last fetch time table.");
    txn.abort();
    outcome.deferred = true;
  }
  return outcome;
}

void RelationalDB::cleanMountLastFetchTimes(std::vector<uint64_t> deadMountIds,
                                            bool isArchive,
                                            bool isRepack,
                                            bool isPending,
                                            log::LogContext& lc) {
  const std::string queueTypePrefix = getQueueTypePrefix(isArchive, isRepack);  // trailing '_', e.g. "ARCHIVE_"
  const std::string queueTable = queueTypePrefix + (isPending ? "PENDING_QUEUE" : "ACTIVE_QUEUE");
  // The stored QUEUE_TYPE is e.g. "ARCHIVE_ACTIVE" (single underscore); the prefix already ends in
  // one, so append "ACTIVE"/"PENDING" without a leading underscore.
  std::string queue_type = queueTypePrefix + (isPending ? "PENDING" : "ACTIVE");
  std::string mount_ids_array = "";
  for (size_t i = 0; i < deadMountIds.size(); ++i) {
    const auto& deadMountId = deadMountIds[i];
    mount_ids_array += std::to_string(deadMountId);
    if (i < deadMountIds.size() - 1) {
      mount_ids_array += ", ";
    }
  }
  std::string sql;
  schedulerdb::Transaction txn(m_connPool, lc);
  txn.takeNamedLock("MOUNT_QUEUE_LAST_FETCH_cleanMountLastFetchTimes");
  try {
    // Retire a mount's heartbeat only when it genuinely owns no more rows the matching cleanup would
    // handle. The NOT EXISTS sees ALL rows, locked ones included, so a cleanup pass that returned
    // zero merely because every row was SKIP-LOCKED (or because it rolled back on a DB error) does
    // not let the heartbeat - the only dead-mount discovery record - be deleted out from under those
    // jobs. The predicate is index-only, never a full scan: ACTIVE adds IS_REPORTING IS FALSE to hit
    // IDX_*_ACTIVE_QUEUE_MOUNT_ID_CLEAN_UP (exactly the rows the active cleanup owns; reporting rows
    // belong to the age-based reporting routine, not the heartbeat); PENDING keys on MOUNT_ID
    // (non-null for a dispatched mount) to hit IDX_*_PENDING_QUEUE_MOUNT_ID_NN.
    const std::string existsFilter =
      isPending ? "q.MOUNT_ID = mf.MOUNT_ID" : "q.MOUNT_ID = mf.MOUNT_ID AND q.IS_REPORTING IS FALSE";
    sql = R"SQL(
      WITH TMP_MOUNT_IDS(MOUNT_ID) AS (
        SELECT unnest(ARRAY[
    )SQL";
    sql += mount_ids_array + R"SQL( ]::BIGINT[]) AS MOUNT_ID
      ) DELETE FROM MOUNT_QUEUE_LAST_FETCH mf
          USING TMP_MOUNT_IDS tm
          WHERE mf.MOUNT_ID = tm.MOUNT_ID
            AND mf.QUEUE_TYPE = :QUEUE_TYPE
            AND NOT EXISTS (SELECT 1 FROM )SQL";
    sql += queueTable + " q WHERE " + existsFilter + R"SQL()
       )SQL";
    auto stmt = txn.getConn().createStmt(sql);
    stmt.bindString(":QUEUE_TYPE", queue_type);
    txn.getConn().setDbQuerySummary(cta::semconv::attr::DbQuerySummary::kDbDeleteMountLastFetchTimes);
    stmt.executeNonQuery();
    auto nrows = stmt.getNbAffectedRows();
    txn.setRowCountForTelemetry(nrows);
    txn.commit();
    cta::log::ScopedParamContainer(lc)
      .add("deletedRows", nrows)
      .add("mountIDs", mount_ids_array)
      .log(cta::log::INFO,
           "In RelationalDB::cleanMountLastFetchTimes(): Deleted rows from mount last fetch time table.");
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer(lc)
      .add(semconv::log::exceptionMessage, ex.getMessageValue())
      .log(log::ERR,
           "In RelationalDB::cleanMountLastFetchTimes(): Failed to delete old rows from mount last fetch time table.");
    txn.abort();
  }
}

}  // namespace cta
