/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "catalogue/TapeDrivesCatalogueState.hpp"
#include "common/dataStructures/ArchiveFileQueueCriteriaAndFileId.hpp"
#include "common/dataStructures/ArchiveJob.hpp"
#include "common/dataStructures/ArchiveRequest.hpp"
#include "common/dataStructures/CancelRetrieveRequest.hpp"
#include "common/dataStructures/DeadMountCandidates.hpp"
#include "common/dataStructures/DeleteArchiveRequest.hpp"
#include "common/dataStructures/JobQueueType.hpp"
#include "common/dataStructures/LabelFormat.hpp"
#include "common/dataStructures/RepackInfo.hpp"
#include "common/dataStructures/RetrieveFileQueueCriteria.hpp"
#include "common/dataStructures/RetrieveJob.hpp"
#include "common/dataStructures/RetrieveRequest.hpp"
#include "common/dataStructures/SecurityIdentity.hpp"
#include "common/log/Logger.hpp"
#include "common/utils/utils.hpp"
#include "rdbms/ConnPool.hpp"
#include "rdbms/Login.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "scheduler/SchedulerDatabase.hpp"
#include "scheduler/rdbms/RunOutcome.hpp"
#include "scheduler/rdbms/postgres/QueueNames.hpp"
#include "scheduler/rdbms/postgres/Transaction.hpp"

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace cta {

namespace catalogue {
class Catalogue;
}

namespace schedulerdb {
class ArchiveMount;
class ArchiveRdbJob;
class RetrieveMount;
class RetrieveRdbJob;
class TapeMountDecisionInfo;
}  // namespace schedulerdb

class RelationalDB : public SchedulerDatabase {
public:
  RelationalDB(const std::string& ownerId,
               log::Logger& logger,
               catalogue::Catalogue& catalogue,
               const rdbms::Login& login,
               const uint64_t nbConns);

  ~RelationalDB() override;
  friend class cta::schedulerdb::ArchiveMount;
  friend class cta::schedulerdb::ArchiveRdbJob;
  friend class cta::schedulerdb::RetrieveMount;
  friend class cta::schedulerdb::RetrieveRdbJob;
  friend class cta::schedulerdb::TapeMountDecisionInfo;
  void waitSubthreadsComplete() override;

  /*============ Basic IO check: validate Postgres DB store access ===============*/
  void ping() override;

  /*
   * Insert jobs from ArchiveRequest object to the Scheduler DB backend
   *
   * @param instanceName            A string identifying the disk buffer instance name
   * @param request                 The ArchiveRequest object
   * @param criteria                ArchiveFileQueueCriteriaAndFileId object containing mount policy and archive file ID
   * @param logContext              The logging context
   *
   * @return The 'bogus' archive request ID string currently required
   *         for compatibility with the OStoreDB behaviour
   */
  std::string queueArchive(const std::string& instanceName,
                           const cta::common::dataStructures::ArchiveRequest& request,
                           const cta::common::dataStructures::ArchiveFileQueueCriteriaAndFileId& criteria,
                           log::LogContext& logContext) override;

  // The following queueing is used for opportunistic batching of incomung user archive requests
  std::vector<std::string> queueArchive(std::vector<cta::common::dataStructures::ArchiveInsertQueueItem>& batch,
                                        log::LogContext& lc) override;

  /*
   * Unless otherwise specified, all of the methods that follow are currently just throwing an exception
   * as they are not required for the basic PGSCHED DB Archival functionality
   */
  std::map<std::string, std::list<common::dataStructures::ArchiveJob>, std::less<>> getArchiveJobs() const override;

  std::list<cta::common::dataStructures::ArchiveJob>
  getArchiveJobs(const std::optional<std::string>& tapePoolName) const override;

  rdbms::Rset getArchiveJobRows(cta::rdbms::Conn& conn,
                                common::dataStructures::QueueType queueType,
                                const std::optional<std::string>& tapePoolName = std::nullopt,
                                bool repack = false) const override;

  std::unique_ptr<IArchiveJobQueueItor>
  getArchiveJobQueueItor(const std::string& tapePoolName,
                         common::dataStructures::JobQueueType queueType) const override;

  /**
   * Get all archive queues with status:
   * AJS_ToReportToUserForSuccess or AJS_ToReportToUserForFailure
   *
   * @param filesRequested  number of rows to be reported from the scheduler DB
   * @param logContext      logging context
   *
   * @return                list of pointers to ArchiveJob objects to be reported
   */
  std::list<std::unique_ptr<SchedulerDatabase::ArchiveJob>>
  getNextArchiveJobsToReportBatch(uint64_t filesRequested, log::LogContext& logContext) override;

  JobsFailedSummary getArchiveJobsFailedSummary(log::LogContext& logContext) override;

  std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
  getNextRetrieveJobsToTransferBatch(const std::string& vid, uint64_t filesRequested, log::LogContext& lc) override;

  void requeueRetrieveRequestJobs(std::list<cta::SchedulerDatabase::RetrieveJob*>& jobs,
                                  const std::string& toReportQueueAddress,
                                  log::LogContext& lc) override;

  std::string blockRetrieveQueueForCleanup(const std::string& vid) override;

  void unblockRetrieveQueueForCleanup(const std::string& vid) override;

  void setArchiveJobBatchReported(std::list<SchedulerDatabase::ArchiveJob*>& jobsBatch,
                                  log::TimingList& timingList,
                                  utils::Timer& t,
                                  log::LogContext& lc) override;

  void failArchiveJobBatchReport(std::vector<SchedulerDatabase::ArchiveJob*>& batch, log::LogContext& lc) override;

  std::list<SchedulerDatabase::RetrieveQueueCleanupInfo>
  getRetrieveQueuesCleanupInfo(log::LogContext& logContext) override;

  void setRetrieveQueueCleanupFlag(const std::string& vid, bool val, log::LogContext& logContext) override {
    throw cta::exception::Exception("Not supported for RelationalDB implementation.");
  };

  /**
   * Re-route or discard all pending retrieve jobs for the given tape VID.
   * Delegates to handlePendingRetrieveJobsAfterTapeStateChange inside a scheduler DB transaction.
   * Jobs with no usable alternate AND no RETRIEVE_ERROR_REPORT_URL are silently deleted.
   * @param vid          VID of the tape whose pending jobs should be processed.
   * @param activeVids   VIDs of ACTIVE tapes — preferred re-routing targets.
   * @param disabledVids VIDs of DISABLED tapes — used only when no ACTIVE alternate exists.
   * @param logContext   Logging context.
   */
  void cleanRetrieveQueueForVid(const std::string& vid,
                                const std::set<std::string>& activeVids,
                                const std::set<std::string>& disabledVids,
                                log::LogContext& logContext) override;

  std::list<RetrieveQueueStatistics>
  getRetrieveQueueStatistics(const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria,
                             const std::set<std::string>& vidsToConsider) override;

  SchedulerDatabase::RetrieveRequestInfo
  queueRetrieve(cta::common::dataStructures::RetrieveRequest& rqst,
                const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria,
                const std::optional<std::string>& diskSystemName,
                log::LogContext& logContext) override;

  std::vector<std::string> queueRetrieve(std::vector<cta::common::dataStructures::RetrieveInsertQueueItem>& batch,
                                         log::LogContext& lc) override;

  void clearStatisticsCache(const std::string& vid) override;

  void setStatisticsCacheConfig(const StatisticsCacheConfig& conf) override;

  void cancelRetrieve(const std::string& instanceName,
                      const cta::common::dataStructures::CancelRetrieveRequest& rqst,
                      log::LogContext& lc) override;

  std::map<std::string, std::list<RetrieveRequestDump>> getRetrieveRequests() const override;

  std::list<RetrieveRequestDump> getRetrieveRequestsByVid(const std::string& vid) const override;

  std::list<RetrieveRequestDump> getRetrieveRequestsByRequester(const std::string& vid) const override;

  void deleteRetrieveRequest(const common::dataStructures::SecurityIdentity& requester,
                             const std::string& remoteFile) override;

  void cancelArchive(const common::dataStructures::DeleteArchiveRequest& request, log::LogContext& lc) override;

  void deleteFailed(const std::string& objectId, log::LogContext& lc) override;

  std::map<std::string, std::list<common::dataStructures::RetrieveJob>, std::less<>>
  getPendingRetrieveJobs() const override;

  std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
  getRetrieveJobs(uint64_t filesRequested, bool fetchFailed, log::LogContext& lc) const;

  std::list<cta::common::dataStructures::RetrieveJob>
  getPendingRetrieveJobs(const std::optional<std::string>& vid) const override;

  rdbms::Rset getRetrieveJobRows(cta::rdbms::Conn& conn,
                                 common::dataStructures::QueueType queueType,
                                 const std::optional<std::string>& vid = std::nullopt,
                                 bool repack = false) const override;

  std::unique_ptr<IRetrieveJobQueueItor>
  getRetrieveJobQueueItor(const std::string& vid, common::dataStructures::JobQueueType queueType) const override;

  std::string queueRepack(const SchedulerDatabase::QueueRepackRequest& repackRequest,
                          log::LogContext& logContext) override;

  bool repackExists() override;
  std::list<common::dataStructures::RepackInfo> getRepackInfo() override;
  common::dataStructures::RepackInfo getRepackInfo(const std::string& vid) override;

  void cancelRepack(const std::string& vid, log::LogContext& lc) override;

  std::unique_ptr<RepackRequestStatistics> getRepackStatistics() override;

  std::unique_ptr<RepackRequestStatistics> getRepackStatisticsNoLock() override;

  std::unique_ptr<SchedulerDatabase::RepackRequest> getNextRepackJobToExpand() override;

  std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
  getNextRetrieveJobsToReportBatch(uint64_t filesRequested, log::LogContext& logContext) override;

  std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>
  getNextRetrieveJobsFailedBatch(uint64_t filesRequested, log::LogContext& logContext) override;

  std::unique_ptr<SchedulerDatabase::RepackReportBatch> getNextRepackReportBatch(log::LogContext& lc) override;

  std::unique_ptr<SchedulerDatabase::RepackReportBatch>
  getNextSuccessfulRetrieveRepackReportBatch(log::LogContext& lc) override;

  std::unique_ptr<SchedulerDatabase::RepackReportBatch>
  getNextSuccessfulArchiveRepackReportBatch(log::LogContext& lc) override;

  std::unique_ptr<SchedulerDatabase::RepackReportBatch>
  getNextFailedRetrieveRepackReportBatch(log::LogContext& lc) override;

  std::unique_ptr<SchedulerDatabase::RepackReportBatch>
  getNextFailedArchiveRepackReportBatch(log::LogContext& lc) override;

  std::list<std::unique_ptr<SchedulerDatabase::RepackReportBatch>> getRepackReportBatches(log::LogContext& lc) override;

  void setRetrieveJobBatchReportedToUser(std::list<SchedulerDatabase::RetrieveJob*>& jobsBatch,
                                         log::TimingList& timingList,
                                         utils::Timer& t,
                                         log::LogContext& lc) override;

#ifdef CTA_PGSCHED
  void failRetrieveJobBatchReport(std::vector<SchedulerDatabase::RetrieveJob*>& batch, log::LogContext& lc) override;
#endif

  JobsFailedSummary getRetrieveJobsFailedSummary(log::LogContext& logContext) override;

  std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> getMountInfo(log::LogContext& logContext) override;

  std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> getMountInfo(log::LogContext& logContext,
                                                                         uint64_t timeout_us) override;

  std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo>
  getMountInfo(std::optional<std::string_view> logicalLibraryName,
               log::LogContext& logContext,
               uint64_t timeout_us) override;
  std::optional<common::dataStructures::VirtualOrganization> getDefaultRepackVo();

  void trimEmptyQueues(log::LogContext& lc) override;
  bool trimEmptyToReportQueue(const std::string& queueName, log::LogContext& lc) override;

  std::unique_ptr<SchedulerDatabase::TapeMountDecisionInfo> getMountInfoNoLock(PurposeGetMountInfo purpose,
                                                                               log::LogContext& logContext) override;

  /**
   * Provides access to a connection from the connection pool
   */
  cta::rdbms::Conn getConn() override;

  /*
   * for retrieve queue sleep mechanism (filter out disk systems which do not have space)
   * we put in place DiskSleepEntry
   */
  struct DiskSleepEntry {
    uint64_t sleepTime;
    uint64_t timestamp;

    DiskSleepEntry() : sleepTime(0), timestamp(0) {}

    DiskSleepEntry(uint64_t st, uint64_t ts) : sleepTime(st), timestamp(ts) {}
  };

  /*
   * Get list of diskSystemNames for which the system should
   * not be picking up jobs for retrieve
   * due to insufficient disk space for a specified sleep time interval
   *
   * The transaction of the caller is used for the query. This method must not take a connection of
   * its own: it is called while the caller already holds one, and a nested acquisition can exhaust
   * the connection pool and deadlock, as ConnPool::getConn() waits without a timeout.
   *
   * This is a single SELECT, so no process local lock is taken. Such a lock could not serialise
   * anything anyway, the table being shared by every frontend, taped and maintd process.
   *
   * The entries which have expired are left out by the query, but their rows are not removed
   * here; see deleteExpiredDiskSystemSleepEntries().
   *
   * @param txn         transaction of the caller, used for the query
   * @param logContext  logging context
   *
   * @return list of diskSystemName strings
   */
  std::unordered_map<std::string, RelationalDB::DiskSleepEntry>
  getActiveSleepDiskSystemNames(schedulerdb::Transaction& txn, log::LogContext& logContext);

  /**
   * Remove the disk system sleep entries whose sleep time has elapsed.
   *
   * An entry expires once its own SLEEP_TIME has passed since its LAST_UPDATE_TIME, so this needs
   * no configured age. Runs in a transaction of its own and commits it, hence it must not be
   * called while a transaction of the caller is open on the same connection pool. It is meant for
   * the maintd cleanup routine, the job scheduling paths never delete these rows, they only read
   * the active ones through getActiveSleepDiskSystemNames().
   *
   * This is housekeeping only: an expired entry is already ignored by the readers, and a disk
   * system which has to be put back to sleep takes its expired row over, see
   * insertOrUpdateDiskSleepEntry(). Nothing depends on how often this routine runs.
   *
   * @param logContext  logging context
   *
   * @return the number of rows removed
   */
  uint64_t deleteExpiredDiskSystemSleepEntries(log::LogContext& logContext);
  /**
   * Put a disk system to sleep, or restart the sleep of one which is already sleeping.
   *
   * An existing entry is overwritten, which matches the objectstore implementation
   * (OStoreDB::RetrieveMount::putQueueToSleep()). The caller reports a disk system every time it
   * is found to be out of space, so the sleep window is restarted on every such report and the
   * disk system wakes up @p entry.sleepTime after the last one, not after the first one. Once the
   * disk buffer has space again the reports stop, and the last one written here is what the disk
   * system sleeps for.
   *
   * Overwriting is also what allows a disk system to be put back to sleep while its previous,
   * already expired entry is still in the table: such an entry is ignored by the readers, but it
   * is only deleted by the maintd cleanup routine, so a request arriving in between has to take
   * the row over rather than be dropped. See deleteExpiredDiskSystemSleepEntries().
   *
   * @param txn             transaction of the caller
   * @param diskSystemName  the disk system to put to sleep
   * @param entry           the sleep time and the time the sleep starts from
   *
   * @return the number of rows written
   */
  uint64_t insertOrUpdateDiskSleepEntry(schedulerdb::Transaction& txn,
                                        const std::string& diskSystemName,
                                        const DiskSleepEntry& entry);

  /**
   * Delete the rows whose sleep time has elapsed. The rows are selected by the query itself, using
   * the same comparison as getDiskSystemSleepActiveEntries().
   *
   * @return the number of rows deleted
   */
  uint64_t removeExpiredDiskSystemSleepEntries(schedulerdb::Transaction& txn);

  /**
   * Get the disk system sleep entries which are still sleeping. The expired ones are left out by
   * the query, so no filtering of the result is needed.
   */
  std::unordered_map<std::string, DiskSleepEntry> getDiskSystemSleepActiveEntries(rdbms::Conn& conn);

  // MountQueueCleanup routine methods

  /**
   * @brief Fetches mount IDs that have been inactive for longer than the given GC delay.
   *
   * Queries the Scheduler DB for mount/queue combinations whose last fetch time
   * is older than the provided threshold. The resulting mount IDs are grouped
   * by queue type (archive/retrieve/repack, pending/active).
   *
   * @param mount_gc_delay  Inactivity threshold in seconds.
   * @param lc              Logging context.
   *
   * @return DeadMountCandidateIDs containing mount IDs grouped by queue type.
   */
  cta::common::dataStructures::DeadMountCandidateIDs fetchDeadMountCandidates(uint64_t mount_gc_delay,
                                                                              log::LogContext& lc);

  /**
   * @brief Determines dead mounts that require cleanup and job rescheduling.
   *
   * Retrieves inactive mount IDs from the Scheduler DB and filters out mounts
   * that are still reported as active in the catalogue. This ensures that
   * only mounts with no active drive association are considered dead.
   *
   * @param inactiveTimeLimit  Inactivity threshold in seconds.
   * @param lc                 Logging context.
   *
   * @return DeadMountCandidateIDs containing confirmed dead mount IDs
   *         grouped by queue type.
   */
  cta::common::dataStructures::DeadMountCandidateIDs getDeadMounts(uint64_t inactiveTimeLimit, log::LogContext& lc);
  /**
   * The cleanup methods below each run ONE bounded batch on ONE queue and report it as a
   * cta::RunOutcome, which the calling maintenance routine uses to decide whether to run another
   * batch and whether a mount's heartbeat may be retired. One queue per call so that a queue whose
   * transaction fails holds up only itself. See RunOutcome.hpp for what the fields mean, and
   * QueueNames.hpp for how a queue is named.
   */

  /**
   * Clears the MOUNT_ID of pending jobs still assigned to a dead mount, so they stop waiting on a
   * mount that is never coming back.
   */
  RunOutcome handleInactiveMountPendingQueues(const std::vector<uint64_t>& deadMountIds,
                                              size_t batchSize,
                                              schedulerdb::QueueUseCase useCase,
                                              log::LogContext& lc);

  /**
   * Requeues a dead mount's unfinished transfers back to the pending queue, so another mount can
   * take them. Jobs already being reported are left alone; the reporting cleanup owns those.
   *
   * An archive queue goes to the catalogue first. An archive job can lose its mount after its
   * tape write and its catalogue update succeed. A requeue of such a job writes the copy a
   * second time. A retrieve job has no catalogue write, so it returns to the queue directly
   * (docs: pgsched garbage-collection.md,
   * "Archive jobs are reconciled against the catalogue before requeueing").
   */
  RunOutcome handleInactiveMountActiveQueues(const std::vector<uint64_t>& deadMountIds,
                                             size_t batchSize,
                                             schedulerdb::QueueUseCase useCase,
                                             log::LogContext& lc);

  /// Identity of an orphaned archive job (dead mount, still at its transfer status): everything
  /// needed to check the catalogue for a tape write whose scheduler bookkeeping was lost.
  struct OrphanedArchiveJobIdentity {
    uint64_t jobId = 0;
    uint64_t archiveFileId = 0;
    uint32_t copyNb = 0;
    std::string vid;        ///< The tape this mount was writing to, the attempted destination.
    std::string sourceVid;  ///< Repack source tape (REPACK_REQUEST_TRACKING.VID), empty for user archive.
    std::string tapePool;   ///< The job's stored destination pool, to surface placement mismatches.
    uint32_t requestJobCount = 1;
  };

  /// One page of orphaned archive jobs, with the answer of the catalogue for it. The page is what
  /// recoverOrphanedArchiveJobs() works on, and it works on no other row.
  struct OrphanedArchiveJobPage {
    std::vector<uint64_t> deadMountIds;
    std::vector<OrphanedArchiveJobIdentity> candidates;
    /// The jobs whose copy the catalogue holds, from lookupCataloguedOrphanCopies().
    std::set<uint64_t> confirmedJobIds;
    /// Confirmed JOB_ID to actual catalogue VID, set only where it differs from the target VID.
    std::map<uint64_t, std::string> vidCorrections;
    bool isRepack = false;
  };

  /// Reads the archive jobs of the dead mounts that are at their transfer status, with
  /// IS_REPORTING FALSE. The read takes no lock, and returns the columns that the catalogue
  /// check needs. It runs outside a transaction, so the later catalogue query holds no
  /// scheduler row lock. The pages use (LAST_UPDATE_TIME, JOB_ID). A recovery pass writes
  /// LAST_UPDATE_TIME on a row that it defers, so that row moves to the end and leaves space
  /// for other jobs.
  ///
  /// A read failure goes to the caller. The caller must not read it as "no job left". The
  /// heartbeat of the mount would go away, and the jobs would stay in the queue for ever.
  std::vector<OrphanedArchiveJobIdentity> fetchOrphanedArchiveJobIdentities(const std::vector<uint64_t>& deadMountIds,
                                                                            size_t batchSize,
                                                                            bool isRepack,
                                                                            log::LogContext& lc);

  /// Asks the catalogue about the orphaned archive jobs of one page, with one
  /// getArchiveFileByIds() query. The query uses ARCHIVE_FILE_ID, which never changes. It does
  /// not use DISK_FILE_ID, which CTA can change while the tape copies stay. The function returns
  /// the JOB_IDs to complete. The copy number in the catalogue decides:
  ///  - On the repack source VID, for repack only: the replacement write never committed, so
  ///    the job returns to the queue.
  ///  - On another tape: the copy is on tape, so the caller replays the completion. If that
  ///    tape is not the target of the row, vidCorrections takes the catalogue VID.
  ///  - Not in the catalogue: no drive wrote the copy, so the job returns to the queue.
  ///
  /// A copy on a tape of another pool than the destination of the job gets a warning only
  /// (docs: pgsched garbage-collection.md, "The copy stays on its tape").
  ///
  /// @param vidCorrections  OUT: confirmed JOB_ID to actual catalogue VID, populated only when it
  ///                        differs from the VID the row targeted.
  std::set<uint64_t> lookupCataloguedOrphanCopies(const std::vector<OrphanedArchiveJobIdentity>& candidates,
                                                  std::map<uint64_t, std::string>& vidCorrections,
                                                  log::LogContext& lc);

  /// The transactional part of the archive dead-mount recovery. It uses the candidates that the
  /// caller fetched and reconciled, and no other row. A new LIMIT scan here could read jobs
  /// that the catalogue never saw. It could then requeue a copy that is already on tape.
  ///
  /// The code sorts the page into two buckets in memory, and each bucket has its own guards.
  /// The function selects the jobs of the requeue bucket by id again. It checks them under FOR
  /// UPDATE SKIP LOCKED, and moves them to the pending queue. For the confirmed bucket it
  /// replays the completion. It locks every multi-copy group in the canonical order first. A
  /// requeued sibling and a replayed sibling of one group then cannot deadlock a live
  /// settlement. Every candidate returns to the queue or completes. A crash rolls the whole
  /// transaction back. The rows keep their first state in the active queue, and the next pass
  /// finds them again.
  ///
  /// @return RunOutcome: selected == page.candidates.size(), never 0 for a non-empty page, so the
  ///         caller cannot retire the heartbeat while jobs may remain. Committed == rows requeued
  ///         plus completions replayed. Deferred when the transaction rolled back.
  ///
  /// Implemented by schedulerdb::DeadMountArchiveRecovery, one method per phase.
  RunOutcome recoverOrphanedArchiveJobs(const OrphanedArchiveJobPage& page, log::LogContext& lc);

  /**
   * Deletes failed jobs past their retention. They are kept only so operators can inspect them, so
   * the age threshold is how long that inspection window lasts.
   */
  RunOutcome deleteOldFailedQueues(uint64_t deletionAge,
                                   uint64_t batchSize,
                                   schedulerdb::QueueUseCase useCase,
                                   log::LogContext& lc);

  /**
   * Clears IS_REPORTING on rows a dead reporting process claimed but never reported, so reporting
   * picks them up again instead of the client waiting forever.
   */
  RunOutcome resubmitInactiveReporting(uint64_t deletionAge,
                                       uint64_t batchSize,
                                       schedulerdb::QueueUseCase useCase,
                                       log::LogContext& lc);

  /**
   * Deletes long-dead mount heartbeats, but never one whose mount still owns rows: that heartbeat
   * is the only record those rows would ever be found by again.
   */
  RunOutcome cleanOldMountLastFetchTimes(uint64_t deletionAge, uint64_t batchSize, log::LogContext& lc);

  /**
   * Retires the heartbeats of mounts whose queue is now empty. Only safe once a batch both succeeded
   * and came back empty: deleting the row is what stops the mount from ever being looked at again.
   */
  void cleanMountLastFetchTimes(std::vector<uint64_t> deadMountIds,
                                schedulerdb::QueueUseCase useCase,
                                schedulerdb::QueueStage stage,
                                log::LogContext& lc);

private:
  /*
   * Get all the tape pools and tapes with queues (potential mounts)
   *
   * @param tmdi     The TapeMountDecisionInfo object which will be
   *                 populated with the potential mounts
   * @param purpose  The purpose of the mount (not in use - we might want to remove it)
   * @param lc       The logging context
   */
  void fetchMountInfo(SchedulerDatabase::TapeMountDecisionInfo& tmdi,
                      [[maybe_unused]] SchedulerDatabase::PurposeGetMountInfo purpose,
                      log::LogContext& lc);
  bool deleteDiskFiles(const std::unordered_set<std::string>& jobSrcUrls, log::LogContext& lc);

  /// The archive side of handleInactiveMountActiveQueues(): one page, the answer of the catalogue
  /// for it, then the recovery of that page.
  RunOutcome handleInactiveMountArchiveQueue(const std::vector<uint64_t>& deadMountIds,
                                             size_t batchSize,
                                             bool isRepack,
                                             log::LogContext& lc);

  /// The retrieve side of handleInactiveMountActiveQueues(). A retrieve writes nothing to the
  /// catalogue, so the rows go to the pending queue with no reconciliation.
  RunOutcome handleInactiveMountRetrieveQueue(const std::vector<uint64_t>& deadMountIds,
                                              size_t batchSize,
                                              schedulerdb::QueueUseCase useCase,
                                              log::LogContext& lc);
  std::list<common::dataStructures::RepackInfo> fetchRepackInfo(const std::string& vid);
  std::string m_ownerId;
  mutable rdbms::ConnPool m_connPool;
  catalogue::Catalogue& m_catalogue;
  log::Logger& m_logger;
  std::unique_ptr<TapeDrivesCatalogueState> m_tapeDrivesState;

  const size_t c_repackArchiveReportBatchSize = 10000;
  const size_t c_repackRetrieveReportBatchSize = 10000;

  void populateRepackRequestsStatistics(SchedulerDatabase::RepackRequestStatistics& stats);

  /**
  * Candidate for redesign/removal once we start improving Scheduler algorithm
  * A class holding a lock on the pending repack request queue. This is the first
  * container we will have to lock if we decide to pop a/some request(s)
  */
  class RepackRequestPromotionStatistics : public SchedulerDatabase::RepackRequestStatistics {
    friend class RelationalDB;

  public:
    PromotionToToExpandResult promotePendingRequestsForExpansion(size_t requestCount, log::LogContext& lc) override;
    explicit RepackRequestPromotionStatistics(RelationalDB& parent);

  private:
    RelationalDB& m_parentdb;
  };

  /**
  * Candidate for redesign/removal once we start improving Scheduler algorithm
  */
  class RepackRequestPromotionStatisticsNoLock : public SchedulerDatabase::RepackRequestStatistics {
    friend class RelationalDB;

  public:
    PromotionToToExpandResult promotePendingRequestsForExpansion(size_t requestCount, log::LogContext& lc) override {
      throw SchedulingLockNotHeld("In RepackRequestPromotionStatisticsNoLock::promotePendingRequestsForExpansion");
    }

    ~RepackRequestPromotionStatisticsNoLock() override = default;
  };
};

}  // namespace cta
