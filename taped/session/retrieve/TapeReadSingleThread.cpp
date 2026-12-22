/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/session/retrieve/TapeReadSingleThread.hpp"

#include "common/dataStructures/DriveDownReason.hpp"
#include "common/exception/Exception.hpp"
#include "taped/drive/DriveCleaner.hpp"
#include "taped/drive/DriveInterface.hpp"
#include "taped/file/ReadSession.hpp"
#include "taped/file/ReadSessionFactory.hpp"
#include "taped/session/retrieve/RecallTaskInjector.hpp"

#include <exception>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

namespace cta::tape::daemon {

//------------------------------------------------------------------------------
// Constructor for TapeReadSingleThread
//------------------------------------------------------------------------------
TapeReadSingleThread::TapeReadSingleThread(drive::DriveInterface& drive,
                                           mediachanger::MediaChangerProxy& mediaChanger,
                                           TapeSessionTracker& tracker,
                                           const VolumeInfo& volInfo,
                                           uint64_t maxFilesRequest,
                                           const log::LogContext& logContext,
                                           RecallReportPacker& reportPacker,
                                           const bool useLbp,
                                           const bool useRAO,
                                           const bool useEncryption,
                                           const std::string& encryptionKeyFile,
                                           const RetrieveMount& retrieveMount,
                                           const uint32_t tapeLoadTimeout,
                                           const uint32_t tapeUnloadTimeout,
                                           catalogue::Catalogue& catalogue)
    : TapeSingleThreadInterface<TapeReadTask>(drive,
                                              mediaChanger,
                                              tracker,
                                              volInfo,
                                              logContext,
                                              useEncryption,
                                              encryptionKeyFile,
                                              tapeLoadTimeout,
                                              tapeUnloadTimeout),
      m_maxFilesRequest(maxFilesRequest),
      m_reportPacker(reportPacker),
      m_useLbp(useLbp),
      m_useRAO(useRAO),
      m_retrieveMount(retrieveMount),
      m_catalogue(catalogue) {}

void TapeReadSingleThread::startThreadsWithInjector(RecallTaskInjector& injector) {
  m_taskInjector = &injector;
  TapeSingleThreadInterface<TapeReadTask>::startThreads();
}

void TapeReadSingleThread::TapeThreadFinalizer::setDriveReadyForRAO() {
  m_this.m_taskInjector->setDriveReadyForRAO(true);
  m_driveReadyForRAO = true;
}

//------------------------------------------------------------------------------
//TapeThreadFinalizer::~TapeThreadFinalizer()
//------------------------------------------------------------------------------
TapeReadSingleThread::TapeThreadFinalizer::~TapeThreadFinalizer() {
  try {
    // Only the tape thread publishes readiness, including failure before the normal handoff.
    // Publish it first so a failing finish() cannot leave the injector blocked in waitForDriveReadyForRAO().
    if (m_this.m_useRAO && !m_driveReadyForRAO) {
      m_this.m_taskInjector->setDriveReadyForRAO(false);
    }
  } catch (...) {
    m_this.m_tracker.recordFailure(TapeSessionFailure::WorkerSignalling);
    try {
      m_this.m_logContext.log(log::ERROR, "Failed to publish drive readiness for RAO during tape cleanup");
    } catch (...) {}
  }
  try {
    m_this.m_taskInjector->finish();
  } catch (...) {
    m_this.m_tracker.recordFailure(TapeSessionFailure::WorkerSignalling);
    // Still clean the drive; failed signalling does not guarantee injector shutdown.
    try {
      m_this.m_logContext.log(log::ERROR, "Failed to signal task injector shutdown during tape cleanup");
    } catch (...) {}
  }
  m_this.m_tracker.addDiskTransferStats({.waitReportingTime = m_timer.secs(utils::Timer::resetCounter)});
  try {
    m_this.logTapeAlerts();
  } catch (...) {}
  try {
    m_this.logSCSIMetrics();
  } catch (...) {}

  if (m_mountedTape) {
    m_mountedTape->cleanup();
  }

  // A failed mount constructor already cleaned and recorded its result.
  // No result means the thread failed before attempting a mount.
  if (m_cleanupResult) {
    m_this.m_driveReusable = m_cleanupResult->driveReusable();
    if (!m_this.m_driveReusable) {
      m_this.m_tracker.recordFailureIfNone(TapeSessionFailure::UnexpectedCleanup);
      // The enclosing DriveSession publishes terminal Down after all workers have stopped.
      m_this.m_cleanupError = m_cleanupResult->errorMessage;
    }
  }
}

//------------------------------------------------------------------------------
//TapeReadSingleThread::popAndRequestMoreJobs()
//------------------------------------------------------------------------------
TapeReadTask* TapeReadSingleThread::popAndRequestMoreJobs() {
  // Take the next task for the tape thread to execute and check how many left.
  // m_tasks queue gets more tasks when requestInjection() is called.
  // The queue may contain many small files that will be processed quickly
  // or a few big files that take time. We define several thresholds to make injection in time

  threading::BlockingQueue<TapeReadTask*>::valueRemainingPair vrp = m_tasks.popGetSize();
  if (vrp.remaining == 0) {
    // This is a last call: the task injector will make the last attempt to fetch more jobs.
    // In any case, the injector thread will terminate
    m_taskInjector->requestInjection(true);
  } else if (vrp.remaining == m_maxFilesRequest / 2 - 1) {
    // This is not a last call: we just passed half of the maximum file limit.
    // Probably there are many small files queued, that will be processed quickly,
    // so we need to request injection of new batch of tasks early
    m_taskInjector->requestInjection(false);
  } else if (vrp.remaining == 10) {
    // This is not a last call: we are close to the end of current tasks queue.
    // 10 is a magic number that will allow us to get new tasks
    // before we are done with current batch
    m_taskInjector->requestInjection(false);
  } else if (vrp.remaining == 1) {
    // This is not a last call: given there is only one big file in the queue,
    // it's time to request the next batch
    m_taskInjector->requestInjection(false);
  }
  return vrp.value;
}

//------------------------------------------------------------------------------
// TapeReadSingleThread::openReadSession()
//------------------------------------------------------------------------------
std::unique_ptr<tapeFile::ReadSession> TapeReadSingleThread::openReadSession() {
  try {
    auto readSession = tapeFile::ReadSessionFactory::create(m_drive, m_volInfo, m_useLbp);
    return readSession;
  } catch (exception::Exception& ex) {
    log::ScopedParamContainer scoped(m_logContext);
    scoped.add(semconv::log::exceptionMessage, ex.getMessageValue());
    m_logContext.log(log::ERROR, "Failed to tapeFile::ReadSession");
    throw exception::Exception("Tape's label is either missing or not valid");
  }
}

//------------------------------------------------------------------------------
//TapeReadSingleThread::run()
//------------------------------------------------------------------------------
void TapeReadSingleThread::run() {
  log::ScopedParamContainer threadGlobalParams(m_logContext);
  threadGlobalParams.add("thread", "TapeRead");
  utils::Timer timer, totalTimer;
  // This out-of-try-catch variables allows us to record the stage of the
  // process we're in, and to count the error if it occurs.
  // Stop counting the current stage once individual tasks take over error reporting.
  TapeSessionFailure currentErrorToCount = TapeSessionFailure::TapeMountForRead;
  bool countCurrentError = true;

  // Share operational failure cleanup; other exception types propagate to the caller.
  const auto handleFailure = [&](const std::string& errorMessage) {
    // Also transmit the error step to the session tracker.
    if (countCurrentError) {
      m_tracker.recordFailure(currentErrorToCount);
    } else {
      m_tracker.recordFailureIfNone(TapeSessionFailure::UnexpectedSession);
    }
    // Publish transfer statistics; the RAII cleaner recorded cleanup timings independently.
    m_tracker.updateTapeTransferStats(m_stats);
    // We end up here because one step failed, be it at mount time, of after
    // failing to position by fseq (this is fatal to a read session as we need
    // to know where we are to proceed to the next file incrementally in fseq
    // positioning mode).
    // This can happen late in the session, so we can still print the stats.
    log::ScopedParamContainer params(m_logContext);
    params.add("status", m_tracker.hasFailures() ? "error" : "success")
      .add(semconv::log::exceptionMessage, errorMessage);
    m_totalTime = totalTimer.secs();
    m_tracker.setTotalTime(m_totalTime);
    logWithStat(log::ERROR, "Tape thread complete for reading", params);
    // Flush the remaining tasks to cleanly exit.
    while (true) {
      TapeReadTask* task = m_tasks.pop();
      if (!task) {
        break;
      }
      task->reportCancellationToDiskTask();
      delete task;
    }

    // Notify tape thread is finished to gracefully end the session
    m_reportPacker.setTapeDone();
    m_reportPacker.setTapeComplete();

    if (m_reportPacker.allThreadsDone()) {
      // If disk threads finished before (for example, due to write error), report end of session
      m_reportPacker.reportEndOfSessionFromOutcome(m_tracker.outcomeSnapshot(), m_logContext);
    }
  };

  try {
    // Pair of brackets to create an artificial scope for the tapeCleaner
    {
      // Log and notify
      m_logContext.log(log::INFO, "Starting tape read thread");

      // The cleanup outcome outlives both the finalizer and mounted cartridge.
      std::optional<DriveCleaner::CleanupResult> cleanupResult;
      std::optional<MountedTape> mountedTape;
      TapeThreadFinalizer finalizer(*this, timer, mountedTape, cleanupResult);

      // Before anything, the tape should be mounted

      std::ostringstream ossLabelFormat;
      ossLabelFormat << std::showbase << std::internal << std::setfill('0') << std::hex << std::setw(4)
                     << static_cast<unsigned int>(m_volInfo.labelFormat);

      log::ScopedParamContainer params(m_logContext);
      params.add("mediaType", m_retrieveMount.getMediaType());
      params.add("logicalLibrary", m_drive.info.logicalLibrary);
      params.add("mountType", toCamelCaseString(m_volInfo.mountType));
      params.add("labelFormat", ossLabelFormat.str());
      params.add("vendor", m_retrieveMount.getVendor());
      params.add("capacityInBytes", m_retrieveMount.getCapacityInBytes());
      m_logContext.log(log::INFO, "Tape session started for read");

      currentErrorToCount = TapeSessionFailure::TapeLoad;
      m_tracker.reportState(session::TapeSessionState::Mounting);
      mountedTape.emplace(m_mediaChanger,
                          m_volInfo,
                          m_drive,
                          m_catalogue,
                          m_tapeUnloadTimeout,
                          cleanupResult,
                          m_logContext,
                          m_tracker);
      m_tracker.reportState(session::TapeSessionState::Loading);
      measureSetupTime(&TapeSetupStats::tapeLoadTime, [&] { waitForDrive(); });
      const double tapeLoadTime = m_tracker.stats().setup.tapeLoadTime;
      currentErrorToCount = TapeSessionFailure::CheckingTapeAlert;
      logTapeAlerts();
      m_tracker.addTapeSetupStats({.mountTime = timer.secs(utils::Timer::resetCounter)});
      {
        log::ScopedParamContainer scoped(m_logContext);
        scoped.add("mountTime", m_tracker.stats().setup.mountTime);
        scoped.add("tapeLoadTime", tapeLoadTime);
        m_logContext.log(log::INFO, "Tape mounted and drive ready");
      }
      m_retrieveMount.setTapeMounted(m_logContext);
      try {
        currentErrorToCount = TapeSessionFailure::TapeEncryptionEnable;
        // We want those scoped params to last for the whole mount.
        // This will allow each session to be logged with its encryption
        // status:
        log::ScopedParamContainer encryptionLogParams(m_logContext);
        {
          auto encryptionStatus = m_encryptionControl.tryEnable(m_drive, m_volInfo, m_catalogue, false);
          if (encryptionStatus.on) {
            encryptionLogParams.add("encryption", "on")
              .add("encryptionKeyName", encryptionStatus.keyName)
              .add("encryptionKeyFile", encryptionStatus.keyFile);
            m_logContext.log(log::INFO, "Drive encryption enabled for this mount");
          } else {
            encryptionLogParams.add("encryption", "off");
            m_logContext.log(log::INFO, "Drive encryption not enabled for this mount");
          }
        }
        m_tracker.addTapeSetupStats({.encryptionControlTime = timer.secs(utils::Timer::resetCounter)});
      } catch (exception::Exception& ex) {
        log::ScopedParamContainer exceptionParams(m_logContext);
        exceptionParams.add(semconv::log::exceptionMessage, ex.getMessage().str());
        m_logContext.log(log::ERROR, "Drive encryption could not be enabled for this mount.");
        throw;
      }
      if (m_useRAO) {
        /* Give the RecallTaskInjector access to the drive to perform RAO query */
        finalizer.setDriveReadyForRAO();
      }
      // Then we have to initialise the tape read session
      currentErrorToCount = TapeSessionFailure::TapesCheckLabelBeforeReading;
      auto readSession = openReadSession();
      m_tracker.addTapeSetupStats({.positionTime = timer.secs(utils::Timer::resetCounter)});
      // and then report
      {
        log::ScopedParamContainer scoped(m_logContext);
        scoped.add("positionTime", m_tracker.stats().setup.positionTime);
        scoped.add("useLbp", m_useLbp);
        scoped.add("detectedLbp", readSession->isTapeWithLbp());

        if (readSession->isTapeWithLbp() && !m_useLbp) {
          m_logContext.log(log::WARNING,
                           "Taped started without LBP support"
                           " but the tape with LBP label mounted");
        }
        switch (m_drive.getLbpToUse()) {
          case drive::lbpToUse::crc32cReadOnly:
            m_logContext.log(log::INFO,
                             "Tape read session session with LBP "
                             "crc32c in ReadOnly mode successfully started");
            break;
          case drive::lbpToUse::disabled:
            m_logContext.log(log::INFO,
                             "Tape read session session without LBP "
                             "successfully started");
            break;
          default:
            m_logContext.log(log::ERROR,
                             "Tape read session session with "
                             "unsupported LBP started");
        }
      }

      m_tracker.addDiskTransferStats({.waitReportingTime = timer.secs(utils::Timer::resetCounter)});
      // Then we will loop on the tasks as they get from
      // the task injector

      // We wait the task injector to finish inserting its first batch
      // before launching the loop.
      // We do it with a promise
      m_taskInjector->waitForFirstTasksInjectedPromise();
      // From now on, the tasks will identify problems when executed.
      countCurrentError = false;
      std::unique_ptr<TapeReadTask> task;

      m_tracker.reportState(session::TapeSessionState::Transferring);
      while (true) {
        // get a task
        task.reset(popAndRequestMoreJobs());
        m_stats.waitInstructionsTime += timer.secs(utils::Timer::resetCounter);
        // If we reached the end
        if (nullptr == task) {
          m_logContext.log(log::DEBUG, "No more files to read from tape");
          break;
        }
        // This can lead the session being marked as corrupt, so we test it in the while loop
        task->execute(*readSession, m_logContext, m_tracker, m_stats, timer);
        m_tracker.updateTapeTransferStats(m_stats);
        // The session could have been corrupted (failed positioning)
        if (readSession->isCorrupted()) {
          throw exception::Exception(
            "Session corrupted: exiting task execution loop in TapeReadSingleThread. Cleanup will follow.");
        }
      }
    }

    // The session completed successfully, and the cleaner (unmount) executed
    // at the end of the previous block. Log the results.
    log::ScopedParamContainer params(m_logContext);
    params.add("status", m_tracker.hasFailures() ? "error" : "success");
    m_totalTime = totalTimer.secs();
    m_tracker.setTotalTime(m_totalTime);
    logWithStat(log::INFO, "Tape thread complete", params);
    // Report one last time the stats, after unloading/unmounting.
    m_tracker.updateTapeTransferStats(m_stats);

    // End of session and log are reported by the last active disk thread
    // in DiskWriteThreadPool::DiskWriteWorkerThread::run() if it finishes after this TapeReadSingleThread
    // Otherwise end of session is reported here
    m_reportPacker.setTapeDone();
    m_reportPacker.setTapeComplete();

    if (m_reportPacker.allThreadsDone()) {
      // If disk threads finished before (for example, due to write error), report end of session
      m_reportPacker.reportEndOfSessionFromOutcome(m_tracker.outcomeSnapshot(), m_logContext);
    }
  } catch (const exception::Exception& ex) {
    handleFailure(ex.getMessageValue());
  } catch (const std::runtime_error& ex) {
    handleFailure(ex.what());
  }
  // Both the normal path and handled failures have finished tape cleanup and task cancellation.
  m_tracker.notifyTapeDone();
}

//------------------------------------------------------------------------------
//TapeReadSingleThread::logWithStat()
//------------------------------------------------------------------------------
void TapeReadSingleThread::logWithStat(cta::log::Level level,
                                       const std::string& msg,
                                       log::ScopedParamContainer& params) {
  const auto sessionStats = m_tracker.stats();
  params.add("type", "read")
    .add("tapeVid", m_volInfo.vid)
    .add("mountTime", sessionStats.setup.mountTime)
    .add("initialMountTime", sessionStats.setup.initialMountTime)
    .add("tapeLoadTime", sessionStats.setup.tapeLoadTime)
    .add("positionTime", sessionStats.setup.positionTime + m_stats.positionTime)
    .add("waitInstructionsTime", m_stats.waitInstructionsTime)
    .add("readWriteTime", m_stats.readWriteTime)
    .add("waitFreeMemoryTime", m_stats.waitFreeMemoryTime)
    .add("waitReportingTime", sessionStats.disk.waitReportingTime)
    .add("unloadTime", sessionStats.cleanup.unloadTime)
    .add("unmountTime", sessionStats.cleanup.unmountTime)
    .add("encryptionControlTime", sessionStats.setup.encryptionControlTime + sessionStats.cleanup.encryptionControlTime)
    .add("transferTime", m_stats.transferTime(sessionStats.disk.waitReportingTime))
    .add("totalTime", m_totalTime)
    .add("dataVolume", m_stats.dataVolume)
    .add("headerVolume", m_stats.headerVolume)
    .add("files", m_stats.filesCount)
    .add("payloadTransferSpeedMBps", m_totalTime ? 1.0 * m_stats.dataVolume / 1000 / 1000 / m_totalTime : 0.0)
    .add("driveTransferSpeedMBps",
         m_totalTime ? 1.0 * (m_stats.dataVolume + m_stats.headerVolume) / 1000 / 1000 / m_totalTime : 0.0);
  m_logContext.log(level, msg);
}

//------------------------------------------------------------------------------
//logSCSIMetrics
//------------------------------------------------------------------------------
void TapeReadSingleThread::logSCSIMetrics() {
  try {
    // mount general statistics
    log::ScopedParamContainer scopedContainer(m_logContext);
    appendDriveAndTapeInfoToScopedParams(scopedContainer);
    // get mount general stats
    std::map<std::string, uint64_t> scsi_read_metrics_hash = m_drive.getTapeReadErrors();
    appendMetricsToScopedParams(scopedContainer, scsi_read_metrics_hash);
    std::map<std::string, uint32_t> scsi_nonmedium_metrics_hash = m_drive.getTapeNonMediumErrors();
    appendMetricsToScopedParams(scopedContainer, scsi_nonmedium_metrics_hash);
    logSCSIStats("Logging mount general statistics",
                 semconv::log::EventNameValues::kTapeMountStatistics,
                 scsi_read_metrics_hash.size() + scsi_nonmedium_metrics_hash.size());
  } catch (const exception::Exception& ex) {
    log::ScopedParamContainer scoped(m_logContext);
    scoped.add(semconv::log::exceptionMessage, ex.getMessageValue());
    m_logContext.log(log::ERROR, "Exception in logging mount general statistics");
  }

  // drive statistic
  try {
    log::ScopedParamContainer scopedContainer(m_logContext);
    appendDriveAndTapeInfoToScopedParams(scopedContainer);
    // get drive stats
    std::map<std::string, float> scsi_quality_metrics_hash = m_drive.getQualityStats();
    appendMetricsToScopedParams(scopedContainer, scsi_quality_metrics_hash);
    std::map<std::string, uint32_t> scsi_drive_metrics_hash = m_drive.getDriveStats();
    appendMetricsToScopedParams(scopedContainer, scsi_drive_metrics_hash);
    logSCSIStats("Logging drive statistics",
                 semconv::log::EventNameValues::kTapeDriveStatistics,
                 scsi_quality_metrics_hash.size() + scsi_drive_metrics_hash.size());
  } catch (const exception::Exception& ex) {
    log::ScopedParamContainer scoped(m_logContext);
    scoped.add(semconv::log::exceptionMessage, ex.getMessageValue());
    m_logContext.log(log::ERROR, "Exception in logging drive statistics");
  }

  // volume statistics
  try {
    log::ScopedParamContainer scopedContainer(m_logContext);
    appendDriveAndTapeInfoToScopedParams(scopedContainer);
    std::map<std::string, uint32_t> scsi_metrics_hash = m_drive.getVolumeStats();
    appendMetricsToScopedParams(scopedContainer, scsi_metrics_hash);
    logSCSIStats("Logging volume statistics",
                 semconv::log::EventNameValues::kTapeVolumeStatistics,
                 scsi_metrics_hash.size());
  } catch (const exception::Exception& ex) {
    log::ScopedParamContainer scoped(m_logContext);
    scoped.add(semconv::log::exceptionMessage, ex.getMessageValue());
    m_logContext.log(log::ERROR, "Exception in logging volume statistics");
  }
}

}  // namespace cta::tape::daemon
