/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "catalogue/TapeDrivesCatalogueState.hpp"
#include "common/RunOutcome.hpp"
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
   * @brief Builds the queue type prefix for archive/retrieve and repack modes.
   *
   * Constructs the common queue name prefix used in scheduler tables,
   * e.g. "ARCHIVE_", "RETRIEVE_", "REPACK_ARCHIVE_", etc.
   *
   * @param isArchive  True for archive queues, false for retrieve queues.
   * @param isRepack   True for repack queues.
   *
   * @return Queue type prefix string.
   */
  std::string getQueueTypePrefix(bool isArchive, bool isRepack);

  /*
   * The cleanup and recovery methods below each run ONE bounded batch and report it as a
   * cta::RunOutcome (see common/RunOutcome.hpp for the field contract), which is what the
   * maintenance daemon's drain loop consumes directly. Two scheduler-specific notes:
   *
   * A page whose rows are all LOCKED elsewhere is NOT deferred. The pending and retrieve paths
   * select with SKIP LOCKED, so such a page looks empty (selected == 0) and the caller then
   * requests heartbeat retirement; the retirement DELETE's own NOT EXISTS guard, which sees locked
   * rows too, is what keeps the heartbeat, and the next pass recovers the rows. The archive path's
   * candidate read takes no locks, so locked rows do count into selected and the under-lock
   * revalidation simply skips them (committed 0 then ends the drain and the heartbeat stays).
   *
   * moreToDo is set by the method itself, since the method is the one that knows the batch size.
   *
   * Independent work is never aggregated into one outcome. The retention and reporting-resubmission
   * methods each act on ONE table per call, named by the enums below, and the maintenance daemon
   * registers one routine per table: a table whose transaction fails then defers only its own
   * drain, instead of throttling the healthy tables to one batch per cycle. Passing the table as
   * an enum also keeps every table name inside this class, out of any caller and out of the SQL
   * that is built from it.
   */

  /// The failed job queue tables deleteOldFailedQueues() applies the retention to.
  enum class FailedQueueTable { Archive, RepackArchive, RepackRetrieve, Retrieve };

  /// The active queue tables resubmitInactiveReporting() resets abandoned reports in.
  enum class ReportingQueueTable { Archive, Retrieve };

  /// Every value of the enums above, so the daemon can register one routine per table without
  /// duplicating the list.
  static std::vector<FailedQueueTable> allFailedQueueTables();
  static std::vector<ReportingQueueTable> allReportingQueueTables();

  /// The SQL table name behind an enum value, used for the statements and for naming the routine
  /// that owns it in logs and telemetry.
  static const char* tableName(FailedQueueTable table);
  static const char* tableName(ReportingQueueTable table);
  /**
   * @brief Cleans up pending queues for inactive mounts.
   *
   * For jobs in PENDING queues that are still assigned to inactive mounts,
   * clears the MOUNT_ID field so that jobs can be rescheduled to new mounts.
   * Processing is done in batches and protected by a named DB lock.
   *
   * @param deadMountIds  List of inactive mount IDs.
   * @param batchSize    Maximum number of jobs to process in one batch.
   * @param isArchive    True for archive queues, false for retrieve queues.
   * @param isRepack     True for repack queues.
   * @param lc           Logging context.
   *
   * @return RunOutcome: committed == selected == rows whose MOUNT_ID was cleared and
   *         committed; deferred on rollback.
   */
  RunOutcome handleInactiveMountPendingQueues(const std::vector<uint64_t>& deadMountIds,
                                              size_t batchSize,
                                              bool isArchive,
                                              bool isRepack,
                                              log::LogContext& lc);

  /**
   * @brief Requeues jobs from active queues associated with inactive mounts.
   *
   * Selects jobs from ACTIVE queues that belong to inactive mounts and are
   * in a transferable state, then requeues them back to the corresponding
   * PENDING queues. Operations are performed in batches and guarded by
   * named DB locks.
   *
   * @param deadMountIds  List of inactive mount IDs.
   * @param batchSize    Maximum number of jobs to process in one batch.
   * @param isArchive    True for archive queues, false for retrieve queues.
   * @param isRepack     True for repack queues.
   * @param lc           Logging context.
   *
   * @return RunOutcome: selected == rows the batch picked up, committed == rows durably
   *         requeued/completed, deferred when a read, catalogue lookup or transaction failed (so
   *         the caller keeps the heartbeat and retries next cycle instead of looping on it).
   */
  RunOutcome handleInactiveMountActiveQueues(const std::vector<uint64_t>& deadMountIds,
                                             size_t batchSize,
                                             bool isArchive,
                                             bool isRepack,
                                             log::LogContext& lc);

  /**
   * Identity of an orphaned archive job (dead mount, still at its transfer status) - everything
   * needed to check the catalogue for a tape write whose scheduler bookkeeping was lost.
   */
  struct OrphanedArchiveJobIdentity {
    uint64_t jobId = 0;
    uint64_t archiveFileId = 0;
    uint32_t copyNb = 0;
    std::string vid;        // the tape this mount was writing to (attempted destination)
    std::string sourceVid;  // repack source tape (REPACK_REQUEST_TRACKING.VID); empty for user archive
    std::string tapePool;   // the job's stored destination pool, to surface placement mismatches
    uint32_t requestJobCount = 1;
  };

  /**
   * Plain, lock-free read of the dead mounts' archive jobs still at their transfer status
   * (IS_REPORTING FALSE), with the columns needed to reconcile them against the catalogue.
   * Runs outside any transaction so the later catalogue lookup never holds scheduler row locks.
   * Pages by (LAST_UPDATE_TIME, JOB_ID): rows a rescue pass deferred (it touches their
   * LAST_UPDATE_TIME) rotate to the back of the page and cannot starve later jobs.
   * A read failure propagates - the caller must NOT treat it as "no jobs left", or the mount's
   * heartbeat gets retired and the jobs are stranded permanently.
   */
  std::vector<OrphanedArchiveJobIdentity> fetchOrphanedArchiveJobIdentities(const std::vector<uint64_t>& deadMountIds,
                                                                            size_t batchSize,
                                                                            bool isRepack,
                                                                            log::LogContext& lc);

  /**
   * Batched catalogue check for orphaned archive jobs: ONE getArchiveFilesByArchiveFileIds() query
   * for the whole batch, keyed on the IMMUTABLE ARCHIVE_FILE_ID (not the mutable DISK_FILE_ID, which
   * CTA can change independently of the tape copies - keying on it would let a written copy look like
   * a loss and be requeued for a duplicate tape write). Returns the JOB_IDs to COMPLETE; every other
   * candidate requeues (the caller's default bucket). The rule, keyed on whether COPY_NB is catalogued:
   *  - catalogued on the repack SOURCE VID (repack only): the replacement write never committed -
   *    NOT returned, so it requeues and the replacement is re-driven.
   *  - catalogued on any other (non-source) tape: copy N is durably on tape - returned to replay
   *    the completion. Completing in place is an explicit recovery POLICY, not a necessity: the
   *    catalogue CAN replace a catalogued copy (a repack write of the same COPY_NB records the old
   *    tape file in the recycle log and deletes it in the replacement transaction), so a requeue
   *    could relocate the copy - but it would spend a second tape write on an already-durable copy
   *    and recycle a good one (and the plain user-archive write path rejects the duplicate
   *    outright). Recovery therefore ACCEPTS the existing placement: the job's stored destination
   *    pool is NOT re-imposed; when the catalogued tape's pool differs (route edited between
   *    attempts, tape moved pools) the mismatch is surfaced with a WARN, never auto-rewritten.
   *    When that tape is not the one the row targeted, the actual catalogue VID is recorded in
   *    vidCorrections so the completion credits the real tape. A user archive, by catalogue
   *    UNIQUE(ARCHIVE_FILE_ID, COPY_NB) plus reconcile-before-requeue, can only be catalogued on
   *    its own VID, so it always completes against that VID.
   *  - COPY_NB not catalogued at all: the write never happened - NOT returned, so it requeues.
   * There is deliberately no "leave for operator" outcome: nothing stays in ACTIVE indefinitely.
   *
   * @param vidCorrections  OUT: confirmed JOB_ID -> actual catalogue VID, populated only when it
   *                        differs from the row's targeted VID (so the caller can fix the row).
   */
  std::set<uint64_t> lookupCataloguedOrphanCopies(const std::vector<OrphanedArchiveJobIdentity>& candidates,
                                                  std::map<uint64_t, std::string>& vidCorrections,
                                                  log::LogContext& lc);

  /**
   * The transactional half of the archive dead-mount rescue, acting ONLY on the candidates the
   * caller fetched and looked up - never on rows outside that page: a fresh LIMIT scan here could
   * pull in jobs the catalogue was never asked about and requeue an already-catalogued copy. The
   * partition happens in memory first, then each bucket is handled with its own guards:
   *  - unconfirmed candidates are re-selected BY ID, their mount/status/IS_REPORTING revalidated
   *    under FOR UPDATE SKIP LOCKED, and requeued to PENDING like any other orphan;
   *  - confirmedJobIds replay the completion transition (single-copy: a guarded in-place status
   *    flip; multi-copy: updateMultiCopyJobSuccess(); repack: updateRepackJobSuccess()) - every
   *    affected multi-copy group is pre-locked in the canonical order up front (so a requeued and a
   *    replayed sibling of one group can never deadlock a concurrent live settlement).
   * Every candidate ends up requeued or completed - there is no deferred bucket, so a crash at any
   * point rolls the whole transaction back to the rows' original ACTIVE/ToTransfer state (re-found
   * next pass) and no job is ever left idle in ACTIVE. A confirmed copy found on a tape other than
   * the one it targeted (vidCorrections) has its row VID corrected to the actual tape first, so the
   * success sweep credits the right destination.
   *
   * @param vidCorrections  confirmed JOB_ID -> actual catalogue VID (from lookupCataloguedOrphanCopies),
   *                        applied to the row before its completion is replayed.
   * Implemented by schedulerdb::DeadMountArchiveRescue, one method per phase; this declaration
   * carries the contract.
   *
   * @return RunOutcome: selected == candidates.size() (never 0 for a non-empty page, so the
   *         caller never retires the heartbeat while jobs may remain); committed == rows requeued
   *         plus completions replayed; deferred when the transaction rolled back (committed then 0).
   */
  RunOutcome rescueOrphanedArchiveJobs(const std::vector<uint64_t>& deadMountIds,
                                       const std::vector<OrphanedArchiveJobIdentity>& candidates,
                                       const std::set<uint64_t>& confirmedJobIds,
                                       const std::map<uint64_t, std::string>& vidCorrections,
                                       bool isRepack,
                                       log::LogContext& lc);

  /**
   * @brief Deletes old entries from failed job queue tables.
   *
   * Removes jobs from ARCHIVE/RETRIEVE/REPACK failed queue tables whose last update
   * time is older than the specified age. Deletion is performed in batches
   * and uses row-level locking to avoid contention.
   *
   * @param deletionAge  Age threshold in seconds.
   * @param batchSize    Maximum number of rows to delete per batch.
   * @param lc           Logging context.
   *
   * @param table        Which failed queue table this batch works on. One table per call, and one
   *                      routine per table, so a table whose delete fails defers only its own
   *                      drain and never throttles the others.
   *
   * @return RunOutcome: committed == selected == rows deleted (the DELETE removes exactly the
   *         rows its LIMIT'd selection returned); deferred on rollback. Retention has to keep up
   *         with the failure rate, so the caller drains on this.
   */
  RunOutcome
  deleteOldFailedQueues(uint64_t deletionAge, uint64_t batchSize, FailedQueueTable table, log::LogContext& lc);

  /**
   * @brief Reactivates rows for reporting
   *
   * Updated IS_REPORTING state back to false to make rows eligible
   * to be picked up by reporting again in case of dead reporting process.
   * @param deletionAge  Age threshold in seconds.
   * @param batchSize    Maximum number of rows to delete per batch.
   * @param lc           Logging context.
   *
   * @param table        Which active queue table this batch works on, archive or retrieve. One
   *                      per call and one routine per table, for the same reason as
   *                      deleteOldFailedQueues().
   *
   * @return RunOutcome: committed == selected == rows reset; deferred on rollback.
   */
  RunOutcome
  resubmitInactiveReporting(uint64_t deletionAge, uint64_t batchSize, ReportingQueueTable table, log::LogContext& lc);

  /**
   * @brief Removes stale mount last-fetch records.
   *
   * Deletes entries from the MOUNT_QUEUE_LAST_FETCH table that are older
   * than the specified age. Used as a general garbage-collection mechanism
   * for obsolete mount activity records.
   *
   * @param deletionAge  Age threshold in seconds.
   * @param batchSize    Maximum number of rows to delete per batch.
   * @param lc           Logging context.
   *
   * @return RunOutcome: committed == selected == heartbeats deleted (the DELETE removes exactly
   *         what its LIMIT'd selection returned); deferred on rollback.
   */
  RunOutcome cleanOldMountLastFetchTimes(uint64_t deletionAge, uint64_t batchSize, log::LogContext& lc);

  /**
   * @brief Deletes mount last-fetch records for specific dead mounts and queue types.
   *
   * Removes entries from the MOUNT_QUEUE_LAST_FETCH table corresponding to
   * the provided mount IDs and the specified queue type (archive/retrieve/repack,
   * pending/active). The DELETE is guarded by a NOT EXISTS over the matching queue (all rows,
   * locked ones included), so a mount that still owns work keeps its discovery record.
   *
   * @param deadMountIds  List of inactive mount IDs.
   * @param isArchive    True for archive queues, false for retrieve queues.
   * @param isRepack     True for repack queues.
   * @param isPending    True for pending queues, false for active queues.
   * @param lc           Logging context.
   */
  void cleanMountLastFetchTimes(std::vector<uint64_t> deadMountIds,
                                bool isArchive,
                                bool isRepack,
                                bool isPending,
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
  std::list<common::dataStructures::RepackInfo> fetchRepackInfo(const std::string& vid);
  std::string m_ownerId;
  mutable rdbms::ConnPool m_connPool;
  catalogue::Catalogue& m_catalogue;
  log::Logger& m_logger;
  std::unique_ptr<TapeDrivesCatalogueState> m_tapeDrivesState;

  const size_t c_repackArchiveReportBatchSize = 2000;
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
