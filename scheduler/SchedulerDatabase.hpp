/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "catalogue/Catalogue.hpp"
#include "catalogue/TapeForWriting.hpp"
#include "common/dataStructures/ArchiveFile.hpp"
#include "common/dataStructures/ArchiveFileQueueCriteriaAndFileId.hpp"
#include "common/dataStructures/ArchiveJob.hpp"
#include "common/dataStructures/ArchiveRequest.hpp"
#include "common/dataStructures/ArchiveRoute.hpp"
#include "common/dataStructures/CancelRetrieveRequest.hpp"
#include "common/dataStructures/DeleteArchiveRequest.hpp"
#include "common/dataStructures/DiskSpaceReservationRequest.hpp"
#include "common/dataStructures/DriveInfo.hpp"
#include "common/dataStructures/DriveReport.hpp"
#include "common/dataStructures/DriveState.hpp"
#include "common/dataStructures/JobQueueType.hpp"
#include "common/dataStructures/MountControl.hpp"
#include "common/dataStructures/MountPolicy.hpp"
#include "common/dataStructures/MountType.hpp"
#include "common/dataStructures/RepackInfo.hpp"
#include "common/dataStructures/RetrieveFileQueueCriteria.hpp"
#include "common/dataStructures/RetrieveJob.hpp"
#include "common/dataStructures/RetrieveRequest.hpp"
#include "common/dataStructures/SecurityIdentity.hpp"
#include "common/dataStructures/TapeDrive.hpp"
#include "common/dataStructures/TapeSessionState.hpp"
#include "common/exception/Exception.hpp"
#include "common/log/LogContext.hpp"
#include "common/remoteFS/RemotePathAndStatus.hpp"
#include "disk/DiskSystem.hpp"
#include "rdbms/Conn.hpp"
#include "rdbms/Rset.hpp"
#include "scheduler/TapeMount.hpp"

#include <limits>
#include <list>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <stdint.h>
#include <string>
#include <vector>

namespace cta {

// Forward declarations for opaque references.
namespace common::admin {
class AdminUser;
}

namespace common::archiveRoute {
class ArchiveRoute;
}

namespace log {
class TimingList;
}

namespace utils {
class Timer;
}

class ArchiveRequest;
class LogicalLibrary;
class RetrieveRequestDump;
class SchedulerDatabase;
class StorageClass;
class Tape;
class TapeMount;
class TapeSession;
class RepackRequest;

namespace objectstore {
class RetrieveRequest;
class ArchiveRequest;
}  // namespace objectstore

/**
 * Abstract class defining the interface to the database of a tape resource
 * scheduler.
 */
class SchedulerDatabase {
public:
  CTA_GENERATE_EXCEPTION_CLASS(DriveAlreadyExistsException);
  CTA_GENERATE_EXCEPTION_CLASS(NoRepackReportBatchFound);
  /**
   * Destructor
   */
  virtual ~SchedulerDatabase() noexcept = 0;
  virtual cta::rdbms::Conn getConn() = 0;
  /*============ Sub thread handling, mostly for unit tests =================*/
  virtual void waitSubthreadsComplete() = 0;

  /*============ Initialising the scheduler DB threads [[OStoreDB specific]] =================*/
  /**
   * @param osThreadPoolSize number of threads to start
   * @param osThreadStackSize the thread stack size in MB
   */
  virtual void initConfig(const std::optional<int>& osThreadPoolSize, const std::optional<int>& osThreadStackSize) {
    // intentionally empty, it is overriden in OStoreDB and shall have no implementation for RelationalDB
  }

  /*============ Basic IO check: validate object store access ===============*/
  /**
   * Validates that the scheduler database is accessible. A trivial operation
   * will be executed to check. The exception is let through in case of problem.
   */
  virtual void ping() = 0;

  /*============ Archive management: user side ==============================*/
  /**
   * Queues the specified request.
   *
   * @param rqst The request.
   * @param criteria The criteria retrieved from the CTA catalogue to be used to
   * decide how to queue the request.
   * @param logContext context allowing logging db operation
   * @returns the objectstore ArchiveRequest address
   */
  virtual std::string queueArchive(const std::string& instanceName,
                                   const cta::common::dataStructures::ArchiveRequest& request,
                                   const cta::common::dataStructures::ArchiveFileQueueCriteriaAndFileId& criteria,
                                   log::LogContext& logContext) = 0;
  // for opportunistic request batch inserts
  virtual std::vector<std::string> queueArchive(std::vector<cta::common::dataStructures::ArchiveInsertQueueItem>& batch,
                                                log::LogContext& lc) = 0;

  /**
   * Returns all of the queued archive jobs.  The returned jobs are
   * grouped by tape pool and then sorted by creation time, oldest first.
   *
   * @return The queued jobs.
   */
  virtual std::map<std::string, std::list<common::dataStructures::ArchiveJob>, std::less<>> getArchiveJobs() const = 0;

  /**
   * Returns the list of queued jobs queued on the specified tape pool.
   * The returned requests are sorted by creation time, oldest first.
   *
   * @param tapePoolName The name of the tape pool.
   * @return The queued requests.
   */
  virtual std::list<cta::common::dataStructures::ArchiveJob>
  getArchiveJobs(const std::optional<std::string>& tapePoolName) const = 0;

  /**
   * Class holding necessary repack request elements for queueing
   * @param vid
   * @param repackBufferURL
   * @param repackType
   * @param mountPolicy
   * @param noRecall
   */
  class QueueRepackRequest {
  public:
    QueueRepackRequest(const std::string& vid,
                       const std::string& repackBufferURL,
                       const common::dataStructures::RepackInfo::Type& repackType,
                       const common::dataStructures::MountPolicy& mountPolicy,
                       const bool noRecall,
                       const uint64_t maxFilesToSelect,
                       const std::string& storageClass = "")
        : m_vid(vid),
          m_repackBufferURL(repackBufferURL),
          m_repackType(repackType),
          m_mountPolicy(mountPolicy),
          m_noRecall(noRecall),
          m_maxFilesToSelect(maxFilesToSelect),
          m_storageClass(storageClass) {}

    std::string m_vid;
    std::string m_repackBufferURL;
    common::dataStructures::RepackInfo::Type m_repackType;
    common::dataStructures::MountPolicy m_mountPolicy;
    bool m_noRecall;
    uint64_t m_maxFilesToSelect;
    std::string m_storageClass;
    common::dataStructures::EntryLog m_creationLog;
  };

  /*============ Archive management: tape server side =======================*/
  /**
   * The class used by the scheduler database to track the archive mounts
   */
  class ArchiveJob;

  class ArchiveMount {
  public:
    struct MountInfo {
      std::string vid;
      std::string logicalLibrary;
      std::string tapePool;
      std::string vo;
      std::string mediaType;
      std::string vendor;
      std::string drive;
      std::string host;
      std::optional<std::string> encryptionKeyName;
      uint64_t mountId;
      uint64_t capacityInBytes;
      cta::common::dataStructures::Label::Format labelFormat;
      cta::common::dataStructures::MountType mountType;
      uint64_t priority = 0;

      /// Combine this assignment's metadata with its current tape-session phase.
      common::dataStructures::TapeSessionReport
      makeTapeSessionReport(common::dataStructures::TapeSessionState state) const;
    } mountInfo;

    virtual const MountInfo& getMountInfo() = 0;
    virtual std::list<std::unique_ptr<ArchiveJob>>
    getNextJobBatch(uint64_t filesRequested, uint64_t bytesRequested, log::LogContext& logContext) = 0;

    virtual void reportTapeSessionState(common::dataStructures::TapeSessionState state, time_t reportTime) = 0;

    virtual void setTapeSessionStats(const cta::tape::daemon::TapeTransferStats& stats) = 0;
    virtual void setJobBatchTransferred(std::list<std::unique_ptr<cta::SchedulerDatabase::ArchiveJob>>& jobsBatch,
                                        log::LogContext& lc) = 0;

    /**
     * Re-queue batch of jobs
     * Serves PGSCHED purpose only
     *
     * @param jobIDsList
     * @return number of jobs re-queued in the DB
     */
    virtual uint64_t requeueJobBatch(const std::list<std::string>& jobIDsList, log::LogContext& logContext) const = 0;

#ifdef CTA_PGSCHED
    /** Batch-fail transfers; prepareFailTransfer() must have run on each job first. */
    virtual void failTransferBatch(std::vector<ArchiveJob*>& batch, log::LogContext& lc) = 0;

    /**
     * Batch-fail reporting for jobs whose catalogue write succeeded but whose scheduler-DB
     * state update failed (FailedReportMoveToQueue path); prepareFailReport() must have run
     * on each job first.
     */
    virtual void failReportBatch(std::vector<ArchiveJob*>& batch, log::LogContext& lc) = 0;

    /**
     * Makes jobs failTransferBatch() requeued pinned to this mount (for a within-mount retry it
     * never picked up) claimable by any mount. Called when the session's reporting ends; until
     * then the pin is what routes the retry back to this still-running mount.
     */
    virtual void releaseSameMountRequeues(log::LogContext& lc) = 0;
#endif

    virtual ~ArchiveMount() = default;
    uint64_t nbFilesCurrentlyOnTape;
  };

  /**
   * The class to handle the DB-side of a tape job.
   */
  class ArchiveJob {
    friend class ArchiveMount;

  public:
    uint64_t jobID = 0;             // for schedulerdb model
    uint64_t archiveRequestId = 0;  // for schedulerdb model
    uint64_t requestJobCount = 0;   // for schedulerdb model
    std::string srcURL;
    std::string archiveReportURL;
    std::string errorReportURL;
    std::string latestError;
    enum class ReportType : uint8_t {
      NoReportRequired,
      CompletionReport,
      FailureReport,
      Report  ///< A generic grouped type
    };
    ReportType reportType;
    bool isRepack = false;
    cta::common::dataStructures::ArchiveFile archiveFile;
    cta::common::dataStructures::TapeFile tapeFile;
    virtual void failTransfer(const std::string& failureReason, log::LogContext& lc) = 0;
    virtual void failReport(const std::string& failureReason, log::LogContext& lc) = 0;
#ifdef CTA_PGSCHED
    /** In-memory accumulate (failure log + retry counters) for a later failTransferBatch(). */
    virtual void prepareFailTransfer(const std::string& failureReason) = 0;
    /** In-memory accumulate (report-failure log + report-retry counter) for a later batch call. */
    virtual void prepareFailReport(const std::string& failureReason) = 0;
#endif
    virtual void bumpUpTapeFileCount(uint64_t newFileCount) = 0;
    virtual void initialize(const rdbms::Rset& resultSet, bool jobIsRepack) = 0;
    virtual bool releaseToPool() = 0;
    virtual ~ArchiveJob() = default;
  };

  class IArchiveJobQueueItor {
  public:
    virtual ~IArchiveJobQueueItor() = default;
    virtual const std::string& qid() const = 0;
    virtual bool end() const = 0;
    virtual void operator++() = 0;
    virtual const common::dataStructures::ArchiveJob& operator*() const = 0;
  };

  virtual std::unique_ptr<IArchiveJobQueueItor>
  getArchiveJobQueueItor(const std::string& tapePoolName, common::dataStructures::JobQueueType queueType) const = 0;

  virtual rdbms::Rset getArchiveJobRows(cta::rdbms::Conn& conn,
                                        common::dataStructures::QueueType queueType,
                                        const std::optional<std::string>& tapePoolName = std::nullopt,
                                        bool repack = false) const = 0;

  virtual rdbms::Rset getRetrieveJobRows(cta::rdbms::Conn& conn,
                                         common::dataStructures::QueueType queueType,
                                         const std::optional<std::string>& vid = std::nullopt,
                                         bool repack = false) const = 0;

  /**
   * Get a a set of jobs to report to the clients. This function is like
   * ArchiveMount::getNextJobBatch. It it not in the context of a mount as any
   * process can grab a batch of jobs to report and proceed with the reporting.
   * After reporting, setJobReported will be the last step of the job's lifecycle.
   * @return A list of process-owned jobs to report.
   */
  virtual std::list<std::unique_ptr<ArchiveJob>> getNextArchiveJobsToReportBatch(uint64_t filesRequested,
                                                                                 log::LogContext& logContext) = 0;

  /*======================= Failed archive jobs support ======================*/
  struct JobsFailedSummary {
    explicit JobsFailedSummary(uint64_t f = 0, uint64_t b = 0) : totalFiles(f), totalBytes(b) {}

    uint64_t totalFiles;
    uint64_t totalBytes;
  };

  /**
   * Get the summary (file count and total size) of all the failed archive jobs,
   * both the user and the repack ones.
   *
   * @param logContext  logging context
   */
  virtual JobsFailedSummary getArchiveJobsFailedSummary(log::LogContext& logContext) = 0;

  /**
   * Set a batch of jobs as reported (modeled on ArchiveMount::setJobBatchSuccessful().
   * @param jobsBatch
   * @param lc
   */
  virtual void setArchiveJobBatchReported(std::list<cta::SchedulerDatabase::ArchiveJob*>& jobsBatch,
                                          log::TimingList& timingList,
                                          utils::Timer& t,
                                          log::LogContext& lc) = 0;

#ifdef CTA_PGSCHED
  /**
   * Batch-fail EOS/disk-report attempts; prepareFailReport() must have run on each job first.
   * Report retries exhausted -> ARCHIVE_FAILED_QUEUE; otherwise requeued with IS_REPORTING=FALSE.
   */
  virtual void failArchiveJobBatchReport(std::vector<ArchiveJob*>& batch, log::LogContext& lc) = 0;
#endif

  /*============ Retrieve  management: user side ============================*/

  /**
   * A representation of the cleanup request status of a retrieve queue.
   */
  struct RetrieveQueueCleanupInfo {
    std::string queueAddress;
    std::string vid;
    bool doCleanup;
    std::optional<std::string> assignedAgent;
  };

  // ---------------------------------------------------------------------------
  // Retrieve VID selection and tape-state-change cleanup — design notes
  //
  // The target VID for a retrieve job is chosen at *enqueue* time, not at mount
  // time.  Both backends call Helpers::selectBestRetrieveQueue() /
  // selectBestVid4Retrieve() inside queueRetrieve(), which picks the best
  // available tape from the catalogue at that moment and stores the chosen VID
  // with the job.
  //
  // This means that if a tape transitions to BROKEN/EXPORTED/REPACKING after
  // jobs have already been queued to it, the jobs must be actively re-routed.
  // The two backends diverge significantly in how they handle this:
  //
  //  pgsched (RelationalDB / cleanRetrieveQueueForVid):
  //    Proactive bulk re-routing.  Scheduler::modifyTapeState() calls
  //    cleanRetrieveQueueForVid() synchronously, which runs a single atomic
  //    SQL transaction that re-queues every pending job for the affected VID to
  //    the best available alternate copy (ACTIVE preferred, DISABLED fallback),
  //    or moves jobs with no usable alternate to failure reporting.
  //
  //  objectstore (OStoreDB / QueueCleanup):
  //    Lazy per-job re-routing.  A cleanup flag is set on the objectstore queue;
  //    a background process (QueueCleanup) later calls
  //    decideRetrieveRequestDestination() *per job* when a mount fails or a job
  //    is popped for an unavailable tape.  There is no bulk proactive step.
  //
  // The mount scheduler (Scheduler::sortAndGetTapesForMountInfo) filters out
  // tapes that are not ACTIVE or REPACKING before presenting mount candidates,
  // so jobs on broken tapes are invisible to the drive scheduler regardless of
  // whether they have been re-routed yet.  The cleanup step is still necessary
  // to actually move the jobs so they become visible again under a new VID.
  //
  // Known limitation: if the alternate tape to which a job is re-queued
  // subsequently also breaks, no second cleanup trigger fires automatically.
  // Jobs in that situation accumulate silently until one of the tapes becomes
  // available again or an operator intervenes.
  //
  // Future direction: moving VID selection to mount time (lazy selection) would
  // eliminate the need for reactive cleanup entirely, but requires non-trivial
  // changes to the scheduler's mount-decision logic.
  // ---------------------------------------------------------------------------

  /**
   * Get the retrieve queue cleanup status.
   * @param vidsToConsider list of vids to considers. If empty, all vids will be considered.
   * @return the list of cleanup request status.
   */
  virtual std::list<RetrieveQueueCleanupInfo> getRetrieveQueuesCleanupInfo(log::LogContext& logContext) = 0;
  virtual void setRetrieveQueueCleanupFlag(const std::string& vid, bool val, log::LogContext& logContext) = 0;
  /**
   * Re-route or discard all pending retrieve jobs queued for the given tape VID.
   * Jobs with an alternate copy on an ACTIVE tape are re-queued there; jobs with
   * only a DISABLED alternate are re-queued there as a fallback.  Jobs with no
   * usable alternate are moved to the active queue for failure reporting via their
   * RETRIEVE_ERROR_REPORT_URL.  Jobs with no usable alternate AND no
   * RETRIEVE_ERROR_REPORT_URL are silently deleted (no alternate copy is reachable
   * and no failure destination was configured).
   * @param vid          VID of the tape whose pending jobs should be processed.
   * @param activeVids   VIDs of ACTIVE tapes — preferred re-routing targets.
   * @param disabledVids VIDs of DISABLED tapes — used only when no ACTIVE alternate exists.
   * @param logContext   Logging context.
   */
  virtual void cleanRetrieveQueueForVid(const std::string& vid,
                                        const std::set<std::string>& activeVids,
                                        const std::set<std::string>& disabledVids,
                                        log::LogContext& logContext) = 0;

  /**
   * A representation of an existing retrieve queue. This is a (simpler) relative
   * to the PotentialMount used for mount scheduling. This summary will be used to
   * decide which retrieve job to use for multiple copy files.
   * In order to have a stable comparison, we compare on byte number and not file counts.
   */
  struct RetrieveQueueStatistics {
    std::string vid;
    uint64_t bytesQueued;
    uint64_t filesQueued;
    uint64_t currentPriority;

    bool operator<(const RetrieveQueueStatistics& right) const {
      return right > *this;  // Reuse greater than operator
    }

    bool operator>(const RetrieveQueueStatistics& right) const {
      return bytesQueued > right.bytesQueued || currentPriority > right.currentPriority;
    }

    static bool leftGreaterThanRight(const RetrieveQueueStatistics& left, const RetrieveQueueStatistics& right) {
      return left > right;
    }
  };

  /**
   * Get the retrieve queue statistics for the vids of the tape files from the criteria, that are also
   * listed in the set.
   * @param criteria the retrieve criteria, containing the list of tape files.
   * @param vidsToConsider list of vids to considers. Other vids should not be considered.
   * @return the list of statistics.
   */
  virtual std::list<RetrieveQueueStatistics>
  getRetrieveQueueStatistics(const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria,
                             const std::set<std::string>& vidsToConsider) = 0;

  /**
   * Clear the queue/tape statistics cache.
   * @param vid the queue/tape vid
   */
  virtual void clearStatisticsCache(const std::string& vid) = 0;

  struct StatisticsCacheConfig {
    std::optional<time_t> tapeCacheMaxAgeSecs;
    std::optional<time_t> retrieveQueueCacheMaxAgeSecs;
  };

  /**
   * Configure the statistics cache
   */
  virtual void setStatisticsCacheConfig(const StatisticsCacheConfig& conf) = 0;

  /**
   * Queues the specified request. As the object store has access to the catalogue,
   * the best queue (most likely to go, and not disabled can be chosen directly there).
   *
   * @param rqst The request.
   * @param criteria The criteria retrieved from the CTA catalogue to be used to
   * decide how to quue the request.
   * @param diskSystemName optional disk system name if the destination matches a declared one.
   * @param logContext context allowing logging db operation
   * @return the selected vid (mostly for logging)
   */
  struct RetrieveRequestInfo {
    std::string selectedVid;
    std::string requestId;
  };

  virtual RetrieveRequestInfo queueRetrieve(cta::common::dataStructures::RetrieveRequest& rqst,
                                            const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria,
                                            const std::optional<std::string>& diskSystemName,
                                            log::LogContext& logContext) = 0;

  /**
   * Bulk-queues a whole batch of retrieve requests at once, for opportunistic request batching (see
   * the archive queueArchive() overload just above). Each item's queueCriteria/diskSystemName are
   * expected to already be resolved (the caller's stage 1); this call resolves the VID to read each
   * one from (item.selectedVid) and does the actual insert. Returns one request ID string per item,
   * in the same order as batch, mirroring queueArchive()'s bulk overload.
   */
  virtual std::vector<std::string>
  queueRetrieve(std::vector<cta::common::dataStructures::RetrieveInsertQueueItem>& batch, log::LogContext& lc) = 0;

  virtual void cancelRetrieve(const std::string& instanceName,
                              const cta::common::dataStructures::CancelRetrieveRequest& rqst,
                              log::LogContext& lc) = 0;

  /**
   * Returns all of the existing retrieve jobs grouped by tape and then
   * sorted by creation time in ascending order (oldest first).
   *
   * @return All of the existing retrieve jobs grouped by tape and then
   * sorted by creation time in ascending order (oldest first).
   */
  virtual std::map<std::string, std::list<RetrieveRequestDump>> getRetrieveRequests() const = 0;

  /**
   * Returns the list of retrieve jobs associated with the specified tape
   * sorted by creation time in ascending order (oldest first).
   *
   * @param vid The volume identifier of the tape.
   * @return The list of retrieve jobs associated with the specified tape
   * sorted by creation time in ascending order (oldest first).
   */
  virtual std::list<RetrieveRequestDump> getRetrieveRequestsByVid(const std::string& vid) const = 0;

  /**
   * Returns the list of retrieve jobs associated with the specified requester
   * sorted by creation time in ascending order (oldest first).
   *
   * @param requester The requester who created the retrieve request.
   * @return The list of retrieve jobs associated with the specified tape
   * sorted by creation time in ascending order (oldest first).
   */
  virtual std::list<RetrieveRequestDump> getRetrieveRequestsByRequester(const std::string& requester) const = 0;

  /**
   * Deletes the specified retrieve job.
   *
   * @param requester The identity of the requester.
   * @param remoteFile The URL of the destination file.
   */
  virtual void deleteRetrieveRequest(const common::dataStructures::SecurityIdentity& cliIdentity,
                                     const std::string& remoteFile) = 0;

  /**
   * Idempotently deletes the specified ArchiveRequest from the objectstore
   * @param request, the ArchiveRequest to delete
   * @param lc the LogContext
   */
  virtual void cancelArchive(const common::dataStructures::DeleteArchiveRequest& request, log::LogContext& lc) = 0;

  /**
   * Idempotently deletes the specified ArchiveRequest from the objectstore
   * @param request, the ArchiveRequest to delete
   * @param lc the LogContext
   */
  virtual void deleteFailed(const std::string& objectId, log::LogContext& lc) = 0;

  /**
   * Returns all of the queued archive jobs.  The returned jobs are
   * grouped by tape pool and then sorted by creation time, oldest first.
   *
   * @return The queued jobs.
   */
  virtual std::map<std::string, std::list<common::dataStructures::RetrieveJob>, std::less<>>
  getPendingRetrieveJobs() const = 0;

  /**
   * Returns the list of queued jobs queued on the specified tape pool.
   * The returned requests are sorted by creation time, oldest first.
   *
   * @param tapePoolName The name of the tape pool.
   * @return The queued requests.
   */
  virtual std::list<cta::common::dataStructures::RetrieveJob>
  getPendingRetrieveJobs(const std::optional<std::string>& vid) const = 0;

  /*============ Retrieve management: tape server side ======================*/

  class RetrieveJob;

  struct DiskSpaceReservationRequest : public std::map<std::string, uint64_t> {
    void addRequest(const std::string& diskSystemName, uint64_t size);
  };

public:
  class RetrieveMount {
  public:
    struct MountInfo {
      std::string vid;
      std::string logicalLibrary;
      std::string tapePool;
      std::string vo;
      std::string mediaType;
      std::string vendor;
      std::string drive;
      std::string host;
      std::optional<std::string> encryptionKeyName;
      uint64_t capacityInBytes;
      uint64_t mountId;
      std::optional<std::string> activity;
      cta::common::dataStructures::Label::Format labelFormat;
      uint64_t priority = 0;

      /// Combine this assignment's metadata with its current tape-session phase.
      common::dataStructures::TapeSessionReport
      makeTapeSessionReport(common::dataStructures::TapeSessionState state) const;
    } mountInfo;

    virtual const MountInfo& getMountInfo() = 0;
    virtual std::list<std::unique_ptr<cta::SchedulerDatabase::RetrieveJob>>
    getNextJobBatch(uint64_t filesRequested, uint64_t bytesRequested, log::LogContext& logContext) = 0;

    virtual void requeueJobBatch(std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>& jobBatch,
                                 log::LogContext& logContext) = 0;
    /**
     * Re-queue batch of jobs
     * Serves PGSCHED purpose only
     *
     * @param jobIDsList
     * @return number of jobs re-queued in the DB
     */
    virtual uint64_t requeueJobBatch(const std::list<std::string>& jobIDsList, log::LogContext& logContext) const = 0;

    virtual void reportTapeSessionState(common::dataStructures::TapeSessionState state, time_t reportTime) = 0;

    virtual void setTapeSessionStats(const cta::tape::daemon::TapeTransferStats& stats) = 0;

    virtual void flushAsyncSuccessReports(std::list<cta::SchedulerDatabase::RetrieveJob*>& jobsBatch,
                                          log::LogContext& lc) = 0;
    virtual void setJobBatchTransferred(std::list<std::unique_ptr<SchedulerDatabase::RetrieveJob>>& jobsBatch,
                                        log::LogContext& lc) = 0;

    struct DiskSystemToSkip {
      std::string name;
      uint64_t sleepTime;

      bool operator<(const DiskSystemToSkip& o) const { return name < o.name; }
    };

    virtual void addDiskSystemToSkip(const DiskSystemToSkip& diskSystemToSkip) = 0;
    virtual void
    putQueueToSleep(const std::string& diskSystemName, const uint64_t sleepTime, log::LogContext& logContext) = 0;
#ifdef CTA_PGSCHED
    /** Batch-fail transfers; prepareFailTransfer() must have run on each job first. */
    virtual void failTransferBatch(std::vector<RetrieveJob*>& batch, log::LogContext& lc) = 0;

    /**
     * Makes jobs failTransferBatch() requeued pinned to this mount (for a within-mount retry it
     * never picked up) claimable by any mount. Called when the session's reporting ends; until
     * then the pin is what routes the retry back to this still-running mount.
     */
    virtual void releaseSameMountRequeues(log::LogContext& lc) = 0;
#endif
    virtual ~RetrieveMount() = default;
    uint64_t nbFilesCurrentlyOnTape;
  };

  class RetrieveJob {
    friend class RetrieveMount;

  public:
    /// Error report URL, sent to the disk system with a failure report.
    std::string errorReportURL;
    /// Latest transfer failure, sent to the disk system with a failure report.
    std::string errorMessageLog;

    uint64_t jobID = 0;  // for schedulerdb model
    enum class ReportType : uint8_t {
      NoReportRequired,
      CompletionReport,
      FailureReport,
      Report  //!< A generic grouped type
    };
    ReportType reportType = ReportType::NoReportRequired;
    cta::common::dataStructures::ArchiveFile archiveFile;
    cta::common::dataStructures::RetrieveRequest retrieveRequest;
    std::optional<std::string> diskSystemName;
    uint32_t selectedCopyNb = 0;
    // Set once in ArchiveRdbJob::initialize()/RetrieveRdbJob::initialize() from the owning mount's
    // own m_isRepack - never recomputed, so it stays correct for the object's whole lifecycle.
    bool isRepack = false;
    /** Set the job successful (async). Wait() and end of report happen in RetrieveMount::flushAsyncSuccessReports() */
    virtual void asyncSetSuccessful() = 0;
    virtual void failTransfer(const std::string& failureReason, log::LogContext& lc) = 0;
    virtual void failReport(const std::string& failureReason, log::LogContext& lc) = 0;
#ifdef CTA_PGSCHED
    /** In-memory accumulate (failure log + retry counters, VID rotation) for failTransferBatch(). */
    virtual void prepareFailTransfer(const std::string& failureReason) = 0;
    /** In-memory accumulate (report-failure log + report-retry counter) for a later batch call. */
    virtual void prepareFailReport(const std::string& failureReason) = 0;
#endif
    virtual void abort(const std::string& abortReason, log::LogContext& lc) = 0;
    virtual void initialize(const rdbms::Rset& resultSet, bool jobIsRepack) = 0;
    virtual bool releaseToPool() = 0;
    virtual void fail() = 0;
    virtual ~RetrieveJob() = default;

  private:
  };

  class IRetrieveJobQueueItor {
  public:
    virtual ~IRetrieveJobQueueItor() = default;
    virtual const std::string& qid() const = 0;
    virtual bool end() const = 0;
    virtual void operator++() = 0;
    virtual const common::dataStructures::RetrieveJob& operator*() const = 0;
  };

  virtual std::unique_ptr<IRetrieveJobQueueItor>
  getRetrieveJobQueueItor(const std::string& vid, common::dataStructures::JobQueueType queueType) const = 0;

  /*============ Repack management: user side ================================*/
  virtual std::string queueRepack(const cta::SchedulerDatabase::QueueRepackRequest& repackRequest,
                                  log::LogContext& lc) = 0;
  virtual bool repackExists() = 0;
  virtual std::list<common::dataStructures::RepackInfo> getRepackInfo() = 0;
  virtual common::dataStructures::RepackInfo getRepackInfo(const std::string& vid) = 0;
  virtual void cancelRepack(const std::string& vid, log::LogContext& lc) = 0;

  /**
   * A class containing all the information needed for pending repack requests promotion.
   * We need to promote repack requests from "Pending" to "ToExpand" in a controlled
   * manner. This will ensure the presence of a sufficient amount of repack subrequests
   * in the system in order to keep things going without clogging the system with too many
   * requests in the case of a massive repack.
   * The mechanism is the same as for TapeMountDecision info. Polling functions (implemented
   * in the Scheduler) get a lock free version of the requests summary, and if a promotion seems
   * required does so after re-taking a locked version of the statistics and re-ensuring that the
   * conditions are still valid, avoiding a race condition system wide.
   */
  class RepackRequestStatistics : public std::map<common::dataStructures::RepackInfo::Status, size_t> {
  public:
    RepackRequestStatistics();

    struct PromotionToToExpandResult {
      size_t pendingBefore;
      size_t toExpandBefore;
      size_t pendingAfter;
      size_t toExpandAfter;
      size_t promotedRequests;
    };

    virtual PromotionToToExpandResult promotePendingRequestsForExpansion(size_t requestCount, log::LogContext& lc) = 0;
    virtual ~RepackRequestStatistics() = default;
    // The pending request queue could be absent. This is not a big problem as
    // there will be nothing to schedule anyway. This exception is thrown by the
    // locking version only.
    CTA_GENERATE_EXCEPTION_CLASS(NoPendingRequestQueue);
  };

  CTA_GENERATE_EXCEPTION_CLASS(SchedulingLockNotHeld);
  virtual std::unique_ptr<RepackRequestStatistics> getRepackStatistics() = 0;
  virtual std::unique_ptr<RepackRequestStatistics> getRepackStatisticsNoLock() = 0;

  /**
   * A class providing the per repack request interface. It is also used to create the per file
   * subrequests in the object store.
   */
  class RepackRequest {
  public:
    cta::common::dataStructures::RepackInfo repackInfo;
    virtual uint64_t getLastExpandedFSeq() = 0;
    virtual void setLastExpandedFSeq(uint64_t fseq) = 0;

    struct Subrequest {
      uint64_t fSeq;
      cta::common::dataStructures::ArchiveFile archiveFile;
      std::set<uint32_t> copyNbsToRearchive;
      std::string fileBufferURL;
      bool hasUserProvidedFile = false;
    };

    // Struct to hold the RepackRequest's total stats
    struct TotalStatsFiles {
      uint64_t totalFilesOnTapeAtStart = 0;
      uint64_t totalBytesOnTapeAtStart = 0;
      bool allFilesSelectedAtStart = true;
      uint64_t totalFilesToArchive = 0;
      uint64_t totalBytesToArchive = 0;
      uint64_t totalFilesToRetrieve = 0;
      uint64_t totalBytesToRetrieve = 0;
      uint64_t userProvidedFiles = 0;
    };

    /**
     * Add Retrieve subrequests to the repack request and update its statistics
     * @return the number of retrieve subrequests queued
     */
    virtual uint64_t
    addSubrequestsAndUpdateStats(const std::list<Subrequest>& repackSubrequests,
                                 const cta::common::dataStructures::ArchiveRoute::FullMap& archiveRoutesMap,
                                 uint64_t maxFSeqLowBound,
                                 const uint64_t maxAddedFSeq,
                                 const TotalStatsFiles& totalStatsFiles,
                                 const disk::DiskSystemList& diskSystemList,
                                 log::LogContext& lc) = 0;
    virtual void expandDone() = 0;
    virtual void fail() = 0;
    virtual void requeueInToExpandQueue(log::LogContext& lc) = 0;
    virtual void setExpandStartedAndChangeStatus() = 0;
    virtual void fillLastExpandedFSeqAndTotalStatsFile(uint64_t& fSeq, TotalStatsFiles& totalStatsFiles) = 0;
    virtual ~RepackRequest() = default;
  };

  /***/
  virtual std::unique_ptr<RepackRequest> getNextRepackJobToExpand() = 0;

  virtual std::list<std::unique_ptr<RetrieveJob>>
  getNextRetrieveJobsToTransferBatch(const std::string& vid, uint64_t filesRequested, log::LogContext& logContext) = 0;
  virtual void requeueRetrieveRequestJobs(std::list<cta::SchedulerDatabase::RetrieveJob*>& jobs,
                                          const std::string& toReportQueueAddress,
                                          log::LogContext& logContext) = 0;
  virtual std::string blockRetrieveQueueForCleanup(const std::string& vid) = 0;

  virtual void unblockRetrieveQueueForCleanup(const std::string& vid) = 0;

  /*============ Repack management: maintenance process side =========================*/

  /*!
   * Get a a set of failed jobs to report to the client.
   *
   * This method is like RetrieveMount::getNextJobBatch. It it not in the context of a mount as any
   * process can grab a batch of jobs to report and proceed with the reporting.
   *
   * @returns    A list of process-owned jobs to report
   */
  virtual std::list<std::unique_ptr<RetrieveJob>> getNextRetrieveJobsToReportBatch(uint64_t filesRequested,
                                                                                   log::LogContext& logContext) = 0;
  virtual std::list<std::unique_ptr<RetrieveJob>> getNextRetrieveJobsFailedBatch(uint64_t filesRequested,
                                                                                 log::LogContext& logContext) = 0;

  /**
   * A base class handling the various types of reports to repack. Implementation if left to Db implementer.
   */
  class RepackReportBatch {
  public:
    virtual ~RepackReportBatch() = default;
    virtual void report(log::LogContext& lc) = 0;
  };

  /**
   * Extracts a batch of subrequests from the database to be reported to repack.
   * @param lc log context
   * @return Next batch to report.
   */
  virtual std::unique_ptr<RepackReportBatch> getNextRepackReportBatch(log::LogContext& lc) = 0;

  virtual std::unique_ptr<RepackReportBatch> getNextSuccessfulRetrieveRepackReportBatch(log::LogContext& lc) = 0;

  virtual std::unique_ptr<RepackReportBatch> getNextSuccessfulArchiveRepackReportBatch(log::LogContext& lc) = 0;

  virtual std::unique_ptr<RepackReportBatch> getNextFailedRetrieveRepackReportBatch(log::LogContext& lc) = 0;

  virtual std::unique_ptr<RepackReportBatch> getNextFailedArchiveRepackReportBatch(log::LogContext& lc) = 0;

  /**
   * Return all batches of subrequests from the database to be reported to repack.
   * @param lc log context
   * @return the list of all batches to be reported
   */
  virtual std::list<std::unique_ptr<RepackReportBatch>> getRepackReportBatches(log::LogContext& lc) = 0;

  /**
   * Set a batch of jobs as reported (modeled on ArchiveMount::setJobBatchSuccessful().
   * @param jobsBatch
   * @param lc
   */
  virtual void setRetrieveJobBatchReportedToUser(std::list<cta::SchedulerDatabase::RetrieveJob*>& jobsBatch,
                                                 log::TimingList& timingList,
                                                 utils::Timer& t,
                                                 log::LogContext& lc) = 0;

#ifdef CTA_PGSCHED
  /**
   * Batch-fail EOS/disk-report attempts; prepareFailReport() must have run on each job first.
   * Report retries exhausted -> RETRIEVE_FAILED_QUEUE; otherwise requeued with IS_REPORTING=FALSE.
   */
  virtual void failRetrieveJobBatchReport(std::vector<RetrieveJob*>& batch, log::LogContext& lc) = 0;
#endif

  /**
   * Get the summary (file count and total size) of all the failed retrieve jobs,
   * both the user and the repack ones.
   *
   * @param logContext  logging context
   */
  virtual JobsFailedSummary getRetrieveJobsFailedSummary(log::LogContext& logContext) = 0;

  /*============ Label management: user side =================================*/
  // TODO

  /*============ Label management: tape server side ==========================*/
  class LabelMount {};  // TODO

  /*============ Session management ==========================================*/
  /**
   * A structure describing a potential mount with all the information allowing
   * comparison between mounts.
   */
  struct PotentialMount {
    cta::common::dataStructures::MountType type; /**< Is this an archive, retireve or label? */
    std::string vid;                             /**< The tape VID (for a retieve) */
    std::string tapePool;                        /**< The name of the tape pool for both archive
                                   * and retrieve */
    std::string vo;                              // Virtual organization of the tape
    std::string mediaType;                       // Media type of the tape
    std::string vendor;                          // Vendor of the tape
    uint64_t capacityInBytes;                    // Capacity in bytes of the tape
    std::optional<cta::common::dataStructures::Label::Format> labelFormat;  // Label format of the tape

    uint64_t priority;            /**< The priority for the mount, defined as the highest
                                   * priority of all queued jobs */
    time_t minRequestAge;         /**< The maximum amount of time to wait before
                                   * forcing a mount in the absence of enough data.
                                   * Defined as the smallest value amongst jobs.*/
    uint64_t filesQueued;         /**< The number of files queued for this queue */
    uint64_t bytesQueued;         /**< The amount of data currently queued */
    time_t oldestJobStartTime;    /**< Creation time of oldest request */
    time_t youngestJobStartTime;  /**< Creation time of youngest request */
    std::string logicalLibrary;   /**< The logical library (for a retrieve) */
    double ratioOfMountQuotaUsed; /**< The [ 0.0, 1.0 ] ratio of existing
                                   * mounts/quota (for faire share of mounts)*/
    bool sleepingMount = false;   /**< Is the mount being slept due to lack of disk space? */
    time_t sleepStartTime = 0;    /**< Start time for the sleeping for lack of disk space. */
    std::string
      diskSystemName;       /**< Name of (one of) the disk system(s) that could was too full to start more retrieves. */
    uint64_t sleepTime = 0; /**< Length of time to be slept for for this disk system. */
    uint32_t
      mountCount; /**< The number of mounts for this tape pool (which is the current "chargeable" entity for quotas. */

    std::optional<std::string> activity; /**Activity if we have on for this potential mount */

    std::optional<std::string> highestPriorityMountPolicyName;
    std::optional<std::string> lowestRequestAgeMountPolicyName;

    std::map<std::string, uint64_t> mountPolicyCountMap = {};
    std::optional<std::list<std::string>> mountPolicyNames; /**< Names of mount policies for the mount*/

    std::optional<std::string> encryptionKeyName;  // The optional name of the encryption key.

    bool operator<(const PotentialMount& other) const {
      if (priority < other.priority) {
        return true;
      }
      if (priority > other.priority) {
        return false;
      }
      if (type == cta::common::dataStructures::MountType::ArchiveForUser
          && other.type != cta::common::dataStructures::MountType::ArchiveForUser) {
        return false;
      }
      if (other.type == cta::common::dataStructures::MountType::ArchiveForUser
          && type != cta::common::dataStructures::MountType::ArchiveForUser) {
        return true;
      }
      // If we have achieved a HIGHER ratio of our mount allowance, then the other mount will be privileged
      if (ratioOfMountQuotaUsed > other.ratioOfMountQuotaUsed) {
        return true;
      }
      if (ratioOfMountQuotaUsed < other.ratioOfMountQuotaUsed) {
        return false;
      }
      //The smaller the oldest job start time is, the bigger the age is, hence the inverted comparison
      if (oldestJobStartTime > other.oldestJobStartTime) {
        return true;
      }
      if (oldestJobStartTime < other.oldestJobStartTime) {
        return false;
      }
      /**
       * For the tests, we try to have the priority by
       * alphabetical order : vid1 / tapepool1 should be treated before vid2/tapepool2,
       * so if this->vid < other.vid : then this > other.vid, so return false
       */
      if (vid < other.vid) {
        return false;
      }
      if (vid > other.vid) {
        return true;
      }

      if (tapePool < other.tapePool) {
        return false;
      }
      if (tapePool > other.tapePool) {
        return true;
      }

      return false;
    }
  };

  /**
   * Information about the existing mounts.
   */
  struct ExistingMount {
    std::string driveName;
    cta::common::dataStructures::MountType type;
    std::string tapePool;
    std::string vo;
    std::string vid;
    bool currentMount;  ///< True if the mount is current (othermise, it's a next mount).
    uint64_t bytesTransferred;
    uint64_t filesTransferred;
    double averageBandwidth;
    uint64_t priority;
    std::optional<std::string> activity;
    std::optional<std::string> schedulerBackendName;
  };

  /**
   * An entry (to be indexed by drive name (string) in a map) for the dedication
   * lists of each drive.
   */
  struct DedicationEntry {
    // TODO.
  };

  /**
   * A class containing all the information needed for mount decision
   * and whose creation implicitly takes a global lock on the drive register
   * so that only one mount scheduling happens at a time. Two member functions
   * then allow the
   */
  class TapeMountDecisionInfo {
  public:
    std::vector<PotentialMount> potentialMounts;           /**< All the potential mounts */
    std::vector<ExistingMount> existingOrNextMounts;       /**< Existing mounts */
    std::map<std::string, DedicationEntry> dedicationInfo; /**< Drives dedication info */
    bool queueTrimRequired = false;                        /**< Indicates an empty queue was encountered */
    /**
     * Create a new archive mount. This implicitly releases the global scheduling
     * lock.
     */
    virtual std::unique_ptr<ArchiveMount> createArchiveMount(const cta::SchedulerDatabase::PotentialMount& mount,
                                                             const catalogue::TapeForWriting& tape,
                                                             const std::string& driveName,
                                                             const std::string& logicalLibrary,
                                                             const std::string& hostName) = 0;
    /**
     * Create a new retrieve mount. This implicitly releases the global scheduling
     * lock.
     */
    virtual std::unique_ptr<RetrieveMount> createRetrieveMount(const cta::SchedulerDatabase::PotentialMount& mount,
                                                               const std::string& driveName,
                                                               const std::string& logicalLibrary,
                                                               const std::string& hostName) = 0;
    /** Destructor: releases the global lock if not already done */
    virtual ~TapeMountDecisionInfo() = default;
  };

  // Enum to change the behaviour of the getMountInfoNoLock method
  // if SHOW_QUEUES, getMountInfoNoLock will return the queues of the
  // tape that are disabled
  enum PurposeGetMountInfo { GET_NEXT_MOUNT, SHOW_QUEUES };

  /**
- * A function dumping the relevant mount information for deciding which
- * tape to mount next. This also starts the mount decision process.
- */
  virtual std::unique_ptr<TapeMountDecisionInfo> getMountInfo(log::LogContext& logContext) = 0;
  virtual std::unique_ptr<TapeMountDecisionInfo> getMountInfo(log::LogContext& logContext, uint64_t timeout_us) = 0;
  // following method is used by RDBMS Scheduler DB type only
  virtual std::unique_ptr<TapeMountDecisionInfo> getMountInfo(std::optional<std::string_view> logicalLibraryName,
                                                              log::LogContext& logContext,
                                                              uint64_t timeout_us) = 0;

  /**
   * A function running a queue trim. This should be called if the corresponding
   * bit was set in the TapeMountDecisionInfo returned by getMountInfo().
   */
  virtual void trimEmptyQueues(log::LogContext& lc) = 0;

  /* Attempt to trim a ToReport queue. This is a dedicated function called by the
   * QueueCleanup to delete the ToReportQueue in case we did not fail any requests.
   */
  virtual bool trimEmptyToReportQueue(const std::string& queueName, log::LogContext& lc) = 0;

  /**
   * A function dumping the relevant mount information for reporting the system
   * status. It is identical to getMountInfo, yet does not take the global lock.
   */
  virtual std::unique_ptr<TapeMountDecisionInfo> getMountInfoNoLock(PurposeGetMountInfo purpose,
                                                                    log::LogContext& logContext) = 0;

};  // class SchedulerDatabase

}  // namespace cta
