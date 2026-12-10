/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/dataStructures/ArchiveFile.hpp"
#include "common/dataStructures/EntryLog.hpp"
#include "common/dataStructures/JobQueueType.hpp"
#include "common/dataStructures/LifecycleTimings.hpp"
#include "common/dataStructures/RetrieveFileQueueCriteria.hpp"
#include "common/dataStructures/RetrieveJobToAdd.hpp"
#include "common/dataStructures/RetrieveRequest.hpp"
#include "objectstore/AgentReference.hpp"
#include "objectstore/MountPolicySerDeser.hpp"
#include "objectstore/ObjectOps.hpp"
#include "objectstore/RetrieveActivityCountMap.hpp"

#include <list>
#include <string_view>

#include "objectstore/cta.pb.h"

namespace cta {
namespace objectstore {

class Backend;
class Agent;
class GenericObject;
class EntryLogSerDeser;

class RetrieveRequest : public ObjectOps<serializers::RetrieveRequest, serializers::RetrieveRequest_t> {
public:
  RetrieveRequest(const std::string& address, Backend& os);
  explicit RetrieveRequest(GenericObject& go);
  void initialize() override;
  void garbageCollect(const std::string& presumedOwner,
                      AgentReference& agentReference,
                      log::LogContext& lc,
                      cta::catalogue::Catalogue& catalogue) override;
  void garbageCollectRetrieveRequest(const std::string& presumedOwner,
                                     AgentReference& agentReference,
                                     log::LogContext& lc,
                                     cta::catalogue::Catalogue& catalogue);

  /**
   * Commit to the OS the failure reason (unable to requeue the request) of the RetrieveRequest.
   *
   * @param newOwner Reference to new queue addres where the job will be moved to.
   */
  void failJob(const std::string& newOwner);

  /**
   * Decide wether we can requeue the request to a different queue because we
   * have a second copy of the file available or fail the request.
   *
   * @param   catalogue reference to the catalogue
   * @param   lc        reference to the log context
   *
   * @returns std::nullopt if we have to fail the request or
   *          std::option<std::string> containing the VID to requeue the request
   */
  std::optional<std::string> decideRetrieveRequestDestination(cta::catalogue::Catalogue& catalogue,
                                                              log::LogContext& lc);
  common::dataStructures::RetrieveJobToAdd getJobToAdd();
  // Job management ============================================================
  void addJob(uint32_t copyNumber, uint16_t maxRetriesWithinMount, uint16_t maxTotalRetries, uint16_t maxReportRetries);
  std::string getLastActiveVid() const;
  void setFailureReason(const std::string& reason);
  static void updateLifecycleTiming(serializers::RetrieveRequest& payload,
                                    const cta::objectstore::serializers::RetrieveJob& retrieveJob);

  class JobDump {
  public:
    uint32_t copyNb;
    serializers::RetrieveJobStatus status;
  };

  // An asynchronous request deleting class.
  class AsyncJobDeleter {
    friend class RetrieveRequest;

  public:
    void wait();

  private:
    std::unique_ptr<Backend::AsyncDeleter> m_backendDeleter;
  };

  AsyncJobDeleter* asyncDeleteJob();

  class AsyncJobSucceedReporter {
    friend class RetrieveRequest;

  public:
    /**
     * Wait for the end of the execution of the updater callback
     */
    void wait();
    MountPolicySerDeser m_MountPolicy;

  private:
    // Callback to be executed by the AsyncUpdater
    std::function<std::string(const std::string&)> m_updaterCallback;
    // Hold the AsyncUpdater that will run asynchronously the m_updaterCallback
    // The updater must be declared after m_updaterCallback, so that it's destroyed first.
    // This ensures that it's internal reference to m_updaterCallback is never invalid.
    std::unique_ptr<Backend::AsyncUpdater> m_backendUpdater;
  };

  class AsyncJobSucceedForRepackReporter {
    friend class RetrieveRequest;

  public:
    /**
     * Wait for the end of the execution of the updater callback
     */
    void wait();
    MountPolicySerDeser m_MountPolicy;

  private:
    // Callback to be executed by the AsyncUpdater
    std::function<std::string(const std::string&)> m_updaterCallback;
    // Hold the AsyncUpdater that will run asynchronously the m_updaterCallback
    // The updater must be declared after m_updaterCallback, so that it's destroyed first.
    // This ensures that it's internal reference to m_updaterCallback is never invalid.
    std::unique_ptr<Backend::AsyncUpdater> m_backendUpdater;
  };

  /**
   * This class allows to hold the asynchronous updater and the callback
   * that will be executed for the transformation of a RetrieveRequest into an ArchiveRequest
   */
  class AsyncRetrieveToArchiveTransformer {
    friend class RetrieveRequest;

  public:
    void wait();

  private:
    // Callback to be executed by the AsyncUpdater
    std::function<std::string(const std::string&)> m_updaterCallback;
    // Hold the AsyncUpdater that will run asynchronously the m_updaterCallback
    // The updater must be declared after m_updaterCallback, so that it's destroyed first.
    // This ensures that it's internal reference to m_updaterCallback is never invalid.
    std::unique_ptr<Backend::AsyncUpdater> m_backendUpdater;
  };

  /**
   * Asynchronously report the RetrieveJob corresponding to the copyNb parameter
   * as RJS_Success
   * @param copyNb the copyNb corresponding to the RetrieveJob we want to report as
   * RJS_Succeeded
   * @return the class that is Responsible to save the updater callback
   * and the backend async updater (responsible for executing asynchronously the updater callback
   */
  AsyncJobSucceedReporter* asyncReportSucceed(uint32_t ui32CopyNb);

  /**
   * Asynchronously report the RetrieveJob corresponding to the copyNb parameter
   * as RJS_Success
   * @param copyNb the copyNb corresponding to the RetrieveJob we want to report as
   * RJS_Succeeded
   * @return the class that is Responsible to save the updater callback
   * and the backend async updater (responsible for executing asynchronously the updater callback
   */
  AsyncJobSucceedForRepackReporter* asyncReportSucceedForRepack(uint32_t ui32CopyNb);

  /**
   * Asynchronously transform the current RetrieveRequest into an ArchiveRequest
   * @param processAgent : The agent of the process that will transform the RetrieveRequest into an ArchiveRequest
   * @return the class that is Responsible to save the updater callback and the backend async updater.
   */
  AsyncRetrieveToArchiveTransformer* asyncTransformToArchiveRequest(AgentReference& processAgent);

  JobDump getJob(uint32_t copyNb) const;
  std::list<JobDump> getJobs() const;
  /**
   * Fail the job and determine if it should be re-queued
   *
   * @return true     The job completely failed and should not be requeued
   * @return false    The job should be requeued
   */
  bool addJobFailure(uint32_t copyNumber, uint64_t mountId, std::string_view failureReason, log::LogContext&);

  struct RetryStatus {
    uint64_t retriesWithinMount = 0;
    uint64_t maxRetriesWithinMount = 0;
    uint64_t totalRetries = 0;
    uint64_t maxTotalRetries = 0;
    uint64_t totalReportRetries = 0;
    uint64_t maxReportRetries = 0;
  };

  RetryStatus getRetryStatus(uint32_t copyNumber) const;
  enum class JobEvent { TransferFailed, ReportFailed };
  std::string eventToString(JobEvent jobEvent) const;

  struct EnqueueingNextStep {
    enum class NextStep {
      Nothing,
      EnqueueForTransferForUser,
      EnqueueForReportForUser,
      EnqueueForReportForRepack,
      StoreInFailedJobsContainer,
      Delete
    } nextStep = NextStep::Nothing;
    //! The copy number to enqueue. It could be different from the updated one in mixed success/failure scenario.
    serializers::RetrieveJobStatus nextStatus;
  };

  struct RepackInfo {
    bool isRepack = false;
    std::map<uint32_t, std::string> archiveRouteMap;
    std::set<uint32_t> copyNbsToRearchive;
    std::string repackRequestAddress;
    uint64_t fSeq;
    std::string fileBufferURL;
    bool hasUserProvidedFile = false;
  };

  void setRepackInfo(const RepackInfo& repackInfo);
  RepackInfo getRepackInfo() const;

  struct RepackInfoSerDeser : public RepackInfo {
    void serialize(cta::objectstore::serializers::RetrieveRequestRepackInfo& rrri) const {
      if (!isRepack) {
        throw exception::Exception("In RetrieveRequest::RepackInfoSerDeser::serialize(): isRepack is false.");
      }
      for (const auto& [copyNb, tapePool] : archiveRouteMap) {
        auto* ar = rrri.mutable_archive_routes()->Add();
        ar->set_copynb(copyNb);
        ar->set_tapepool(tapePool);
      }
      for (auto cntr : copyNbsToRearchive) {
        rrri.mutable_copy_nbs_to_rearchive()->Add(cntr);
      }
      rrri.set_file_buffer_url(fileBufferURL);
      rrri.set_repack_request_address(repackRequestAddress);
      rrri.set_fseq(fSeq);
      rrri.set_has_user_provided_file(hasUserProvidedFile);
    }

    void deserialize(const cta::objectstore::serializers::RetrieveRequestRepackInfo& rrri) {
      isRepack = true;
      for (auto& route : rrri.archive_routes()) {
        archiveRouteMap[route.copynb()] = route.tapepool();
      }
      for (auto& cntr : rrri.copy_nbs_to_rearchive()) {
        copyNbsToRearchive.insert(cntr);
      }
      fileBufferURL = rrri.file_buffer_url();
      repackRequestAddress = rrri.repack_request_address();
      fSeq = rrri.fseq();
      if (rrri.has_has_user_provided_file()) {
        hasUserProvidedFile = rrri.has_user_provided_file();
      }
    }
  };

  //public:
  //! Request retries
  static constexpr uint32_t RETRIES_WITHIN_MOUNT_FOR_REPACK = 1;
  static constexpr uint32_t RETRIES_WITHIN_MOUNT_FOR_USER = 3;
  static constexpr uint32_t TOTAL_RETRIES_FOR_REPACK = 1;
  static constexpr uint32_t TOTAL_RETRIES_FOR_USER = 6;
  static constexpr uint32_t REPORT_RETRIES = 2;

  //! Returns next step to take with the job
  EnqueueingNextStep
  addTransferFailure(uint32_t copyNumber, uint64_t sessionId, const std::string& failureReason, log::LogContext& lc);
  //! Returns next step to take with the job
  EnqueueingNextStep
  addReportFailure(uint32_t copyNumber, uint64_t sessionId, const std::string& failureReason, log::LogContext& lc);
  EnqueueingNextStep
  addReportAbort(uint32_t copyNumber, uint64_t mountId, const std::string& abortReason, log::LogContext& lc);
  //! Returns queue type depending on the compound statuses of all retrieve requests
  common::dataStructures::JobQueueType getQueueType() const;
  CTA_GENERATE_EXCEPTION_CLASS(JobNotQueueable);
  common::dataStructures::JobQueueType getQueueType(uint32_t copyNumber) const;
  std::list<std::string> getFailures() const;
  std::list<std::string> getReportFailures() const;
  std::string statusToString(const serializers::RetrieveJobStatus& status) const;
  serializers::RetrieveJobStatus getJobStatus(uint32_t copyNumber) const;
  void setJobStatus(uint32_t copyNumber, const serializers::RetrieveJobStatus& status);
  CTA_GENERATE_EXCEPTION_CLASS(NoSuchJob);

  // An asynchronous job ownership updating class.
  class AsyncJobOwnerUpdater {
    friend class RetrieveRequest;

  public:
    void wait();

    serializers::RetrieveJobStatus getJobStatus() const { return m_jobStatus; }

    const common::dataStructures::RetrieveRequest& getRetrieveRequest() const;
    const common::dataStructures::ArchiveFile& getArchiveFile() const;
    const RepackInfo& getRepackInfo() const;
    const std::optional<std::string>& getActivity();
    const std::optional<std::string>& getDiskSystemName();

    /// Latest failure log entry of the updated job, or an empty string.
    const std::string& getErrorMessageLog() const { return m_errorMessageLog; }

  private:
    std::function<std::string(const std::string&)> m_updaterCallback;
    std::unique_ptr<Backend::AsyncUpdater> m_backendUpdater;
    common::dataStructures::RetrieveRequest m_retrieveRequest;
    common::dataStructures::ArchiveFile m_archiveFile;
    RepackInfo m_repackInfo;
    serializers::RetrieveJobStatus m_jobStatus;
    std::optional<std::string> m_activity;
    std::optional<std::string> m_diskSystemName;
    std::string m_errorMessageLog;
  };

  // An owner updater factory. The owner MUST be previousOwner for the update to be executed.
  AsyncJobOwnerUpdater*
  asyncUpdateJobOwner(uint32_t ui32CopyNb, const std::string& strOwner, const std::string& strPreviousOwner);
  // ===========================================================================
  void setSchedulerRequest(const cta::common::dataStructures::RetrieveRequest& retrieveRequest);
  cta::common::dataStructures::RetrieveRequest getSchedulerRequest() const;

  void setRetrieveFileQueueCriteria(const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria);
  void setActivityIfNeeded(const cta::common::dataStructures::RetrieveRequest& retrieveRequest,
                           const cta::common::dataStructures::RetrieveFileQueueCriteria& criteria);
  std::optional<std::string> getActivity();
  void setDiskSystemName(const std::string& diskSystemName);
  std::optional<std::string> getDiskSystemName();
  cta::common::dataStructures::RetrieveFileQueueCriteria getRetrieveFileQueueCriteria() const;
  cta::common::dataStructures::ArchiveFile getArchiveFile() const;
  cta::common::dataStructures::EntryLog getEntryLog() const;
  cta::common::dataStructures::LifecycleTimings getLifecycleTimings() const;
  void setCreationTime(const uint64_t creationTime);
  uint64_t getCreationTime() const;

  void setFirstSelectedTime(const uint64_t firstSelectedTime);
  void setCompletedTime(const uint64_t completedTime);
  void setReportedTime(const uint64_t reportedTime);
  void setActiveCopyNumber(uint32_t activeCopyNb);
  uint32_t getActiveCopyNumber() const;

  void setIsVerifyOnly(bool isVerifyOnly) { m_payload.set_isverifyonly(isVerifyOnly); }

  /**
   * Sets the job as failed. Failed jobs are moved to the failed requests and cannot be deleted from the scheduler.
   */
  void setFailed();
  bool isFailed() const;
  // ===========================================================================
  std::list<JobDump> dumpJobs() const;
  std::string dump() const;

private:
  std::string asyncUpdateJobOwnerCallback(const std::string& strIn,
                                          AsyncJobOwnerUpdater& ret,
                                          uint32_t ui32CopyNb,
                                          const std::string& strOwner,
                                          const std::string& strPreviousOwner) const;
  std::string
  asyncJobSucceedReporterCallback(const std::string& strIn, AsyncJobSucceedReporter& ret, uint32_t ui32CopyNb) const;
  std::string asyncReportSucceedForRepackCallback(const std::string& strIn,
                                                  AsyncJobSucceedForRepackReporter& ret,
                                                  uint32_t ui32CopyNb) const;
  std::string asyncTransformToArchiveRequestCallback(const std::string& strIn,
                                                     AsyncRetrieveToArchiveTransformer& ret,
                                                     const std::string& strProcessAgentAddress) const;
  /*!
   * Determine and set the new status of the job.
   *
   * Determines whether the request should be queued or deleted after the job status change. This method
   * only handles failures, which have a more varied array of possibilities.
   *
   * @param[in] copyNumberToUpdate    the copy number to update
   * @param[in] jobEvent              the event that happened to the job
   * @param[in] lc                    the log context
   *
   * @returns    The next step to be taken by the caller (OStoreDB), which is in charge of the queueing
   *             and status setting
   */
  EnqueueingNextStep determineNextStep(uint32_t copyNumberToUpdate, JobEvent jobEvent, log::LogContext& lc) const;
};

}  // namespace objectstore
}  // namespace cta
