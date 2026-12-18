/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/session/TapeSession.hpp"

#include "common/dataStructures/ArchiveDismountPolicy.hpp"
#include "common/dataStructures/LabelFormat.hpp"
#include "common/exception/Exception.hpp"
#include "common/exception/NotImplementedException.hpp"
#include "common/exception/TimeoutException.hpp"
#include "common/log/ExceptionLogging.hpp"
#include "common/log/LogContext.hpp"
#include "common/log/Logger.hpp"
#include "common/process/ProcessCap.hpp"
#include "common/semconv/Attributes.hpp"
#include "common/utils/ScopeExit.hpp"
#include "scheduler/RetrieveMount.hpp"
#include "taped/drive/DriveFactory.hpp"
#include "taped/drive/DriveInterface.hpp"
#include "taped/rao/RAOParams.hpp"
#include "taped/session/ScopedTapeSessionReporter.hpp"
#include "taped/session/TapeSessionReporter.hpp"
#include "taped/session/VolumeInfo.hpp"
#include "taped/session/WorkerFailureHandling.hpp"
#include "taped/session/archive/DiskReadThreadPool.hpp"
#include "taped/session/archive/MigrationTaskInjector.hpp"
#include "taped/session/archive/TapeWriteSingleThread.hpp"
#include "taped/session/retrieve/DiskWriteThreadPool.hpp"
#include "taped/session/retrieve/RecallReportPacker.hpp"
#include "taped/session/retrieve/RecallTaskInjector.hpp"
#include "taped/session/retrieve/TapeReadSingleThread.hpp"
#include "telemetry/metrics/TapedMetrics.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace cta::tape::daemon {

namespace {
/// Populate VolumeInfo from a TapeMount
VolumeInfo volumeInfoFromMount(const TapeMount& mount) {
  VolumeInfo volume {};
  volume.mountType = mount.getMountType();
  volume.vid = mount.getVid();
  volume.nbFiles = mount.getNbFiles();
  volume.mountId = mount.getMountTransactionId();
  volume.labelFormat = mount.getLabelFormat();
  volume.encryptionKeyName = mount.getEncryptionKeyName();
  volume.tapePool = mount.getPoolName();
  return volume;
}

/// Resolve the immutable session type before publishing its first activity.
session::SessionType sessionTypeForMount(common::dataStructures::MountType mountType) {
  using session::SessionType;
  using enum common::dataStructures::MountType;
  switch (mountType) {
    case Retrieve:
      return SessionType::Retrieve;
    case ArchiveForUser:
    case ArchiveForRepack:
      return SessionType::Archive;
    case Label:
      return SessionType::Label;
    default:
      throw std::logic_error("Unsupported tape mount type");
  }
}

constexpr bool c_useLbp = true;
constexpr uint16_t c_xrootTimeout = 0;
constexpr const char* c_raoLtoAlgorithmOptions = "cost_heuristic_name:cta";

/// @brief Log the failure and retain the first exception outside CTA Exception and std::runtime_error for rethrow.
///
/// Contain logging failures so finalization can continue.
void recordFailure(std::exception_ptr failure, std::exception_ptr& fatalFailure, log::LogContext& lc) {
  const char* message = "Unrecoverable tape session failure";
  try {
    std::rethrow_exception(failure);
  } catch (const exception::Exception& ex) {
    message = ex.what();
  } catch (const std::runtime_error& ex) {
    message = ex.what();
  } catch (...) {
    if (!fatalFailure) {
      fatalFailure = failure;
    }
  }
  // Logging must not interrupt the remaining cleanup or replace the original exception.
  try {
    log::ScopedParamContainer params(lc);
    params.add(semconv::log::exceptionMessage, message);
    lc.log(log::ERR, "Tape session operation failed");
  } catch (...) {}
}
}  // namespace

// Local to one execute() call; transfer reporting takes over completion after startup.
struct TapeSession::ExecutionState {
  TapeSessionResult result;
  // The pipeline completes the mount once started.
  // The tape thread handles unmounting; drive reuse also waits for disk delivery and reporting.
  bool completionDelegated = false;
};

TapeSession::TapeSession(log::Logger& log,
                         System::virtualWrapper& sysWrapper,
                         const common::dataStructures::DriveInfo& driveInfo,
                         mediachanger::MediaChangerProxy& mc,
                         TapeMount& tapeMount,
                         const TapedConfig& config,
                         catalogue::Catalogue& catalogue)
    : m_tapeSessionTracker(std::make_shared<TapeSessionTracker>(
        [&tapeMount](session::TapeSessionState state) { tapeMount.reportTapeSessionState(state); },
        &log)),
      m_log(log),
      m_tapeMount(tapeMount),
      m_sysWrapper(sysWrapper),
      m_transfersConfig(config.transfers),
      m_useEncryption(config.featureEnabled(TapedConfig::Feature::Encryption)),
      m_hardwareRao(config.featureEnabled(TapedConfig::Feature::HardwareRao)),
      m_softwareRao(config.featureEnabled(TapedConfig::Feature::SoftwareRao)),
      m_tapeLoadTimeoutSecs(config.mounts.tape_load_timeout_secs),
      m_tapeUnloadTimeoutSecs(config.mounts.tape_unload_timeout_secs),
      m_driveInfo(driveInfo),
      m_mediaChanger(mc),
      m_catalogue(catalogue) {}

TapeSessionResult TapeSession::execute(std::stop_token stopToken) {
  telemetry::metrics::setMountType(common::dataStructures::MountType::NoMount);
  // Clear the active mount after session finalization and worker shutdown.
  const utils::ScopeExit mountScope(
    [] { telemetry::metrics::setMountType(common::dataStructures::MountType::NoMount); });
  log::LogContext lc(m_log);
  log::ScopedParamContainer params(lc);
  ExecutionState state;
  std::exception_ptr fatalFailure;
  TapeSessionReporter reporter(*m_tapeSessionTracker,
                               m_tapeMount,
                               lc,
                               std::chrono::seconds(m_transfersConfig.stats_report_interval_secs),
                               std::chrono::seconds(m_transfersConfig.no_block_move_timeout_secs));
  // Ensure reporting stops on scope exit (including error paths)
  ScopedTapeSessionReporter scopedReporter(reporter, lc);

  try {
    m_volInfo = volumeInfoFromMount(m_tapeMount);

    // Ensure we publish correctly what kind of mount type this session is for
    m_tapeSessionTracker->beginTapeSession(sessionTypeForMount(m_volInfo.mountType));
    telemetry::metrics::setMountType(m_volInfo.mountType);

    params.add("tapeVid", m_volInfo.vid)
      .add("mountId", m_volInfo.mountId)
      .add("vo", m_tapeMount.getVo())
      .add("tapePool", m_volInfo.tapePool);
    lc.log(log::INFO, "Got volume from client");

    // Keep periodic reporting active while the selected pipeline runs.
    switch (m_volInfo.mountType) {
      case common::dataStructures::MountType::Retrieve:
        scopedReporter.start();
        executeRead(lc, dynamic_cast<RetrieveMount&>(m_tapeMount), state, stopToken);
        break;
      case common::dataStructures::MountType::ArchiveForUser:
      case common::dataStructures::MountType::ArchiveForRepack:
        scopedReporter.start();
        executeWrite(lc, dynamic_cast<ArchiveMount&>(m_tapeMount), state, stopToken);
        break;
      case common::dataStructures::MountType::Label:
        throw exception::NotImplementedException();
      default:
        throw std::logic_error("Unsupported tape mount type");
    }
  } catch (...) {
    // Preserve a more specific pipeline failure when one has already been recorded.
    m_tapeSessionTracker->recordFailureIfNone(TapeSessionFailure::UnexpectedSession);
    recordFailure(std::current_exception(), fatalFailure, lc);
  }

  m_tapeSessionTracker->reportState(session::TapeSessionState::Finalizing);

  // It is the responsibility of the transfer pipeline to complete the mount.
  // However, in case of failures, that hand-off may not have completed,
  // so this ensures we still do the completion in those cases
  if (!state.completionDelegated) {
    try {
      m_tapeMount.complete();
    } catch (...) {
      // Failed to complete the mount
      m_tapeSessionTracker->recordFailure(TapeSessionFailure::UnexpectedSession);
      recordFailure(std::current_exception(), fatalFailure, lc);
    }
  }

  // Stop periodic reporting before publishing the final statistics.
  scopedReporter.finish();
  // Send the final session report even if startup failed before periodic reporting began.
  try {
    reporter.reportSessionFinished();
  } catch (...) {
    m_tapeSessionTracker->recordFailure(TapeSessionFailure::Reporting);
    log::logCurrentExceptionNoThrow(lc, "Failed to send final tape session statistics", log::WARNING);
  }
  // Only after final reporting are we done
  m_tapeSessionTracker->reportState(session::TapeSessionState::Finished);
  // Final reporting can turn an otherwise successful session into a failure.
  state.result.successful = !m_tapeSessionTracker->hasFailures();
  if (fatalFailure) {
    std::rethrow_exception(fatalFailure);
  }
  return state.result;
}

void TapeSession::executeRead(log::LogContext& logContext,
                              RetrieveMount& retrieveMount,
                              ExecutionState& state,
                              std::stop_token stopToken) {
  // We are ready to start the session. We need to create the whole machinery
  // in order to get the task injector ready to check if we actually have a
  // file to recall.

  // Drive discovery
  auto drive = findDrive(logContext, state);

  // We can now start instantiating all the components of the data path
  // Allocate all the elements of the memory management (in proper order
  // to refer them to each other)

  RecallReportPacker reportPacker(&retrieveMount, logContext, *m_tapeSessionTracker);
  reportPacker.disableBulk();  //no bulk needed anymore
  RecallMemoryManager memoryManager(m_transfersConfig.buffer_count, m_transfersConfig.buffer_size_bytes, logContext);
  TapeReadSingleThread tapeReadThread(*drive,
                                      m_mediaChanger,
                                      *m_tapeSessionTracker,
                                      m_volInfo,
                                      m_transfersConfig.retrieve.fetch_max_files,
                                      logContext,
                                      reportPacker,
                                      c_useLbp,
                                      (m_hardwareRao || m_softwareRao),
                                      m_useEncryption,
                                      (m_useEncryption ? m_transfersConfig.encryption_key_file : std::string {}),
                                      retrieveMount,
                                      m_tapeLoadTimeoutSecs,
                                      m_tapeUnloadTimeoutSecs,
                                      m_catalogue);

  DiskWriteThreadPool diskWriteThreadPool(m_transfersConfig.disk_io_threads,
                                          reportPacker,
                                          *m_tapeSessionTracker,
                                          logContext,
                                          c_xrootTimeout);
  RecallTaskInjector recallTaskInjector(memoryManager,
                                        tapeReadThread,
                                        diskWriteThreadPool,
                                        *drive,
                                        retrieveMount,
                                        m_transfersConfig.retrieve.fetch_max_files,
                                        m_transfersConfig.retrieve.fetch_max_bytes,
                                        *m_tapeSessionTracker,
                                        logContext,
                                        stopToken);

  // We are now ready to put everything in motion. First step is to check
  // we get any concrete job to be done from the client (via the task injector)
  utils::Timer startupTimer;

  // The RecallTaskInjector and the TapeReadSingleThread share the promise
  if (m_hardwareRao || m_softwareRao) {
    configureRAO(logContext, recallTaskInjector);
  }
  WorkFetchResult fetchResult;
  // Fetch initial retrieve work before attempting to mount the tape.
  try {
    fetchResult = recallTaskInjector.synchronousFetch();
  } catch (...) {
    m_tapeSessionTracker->recordFailure(TapeSessionFailure::TaskInjection);
    throw;
  }
  if (fetchResult == WorkFetchResult::StopRequested) {
    m_tapeSessionTracker->updateTapeTransferStats({});
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::EmptyMount);
    logContext.log(log::INFO, "Skipping retrieve tape mount: shutdown requested");
    return;
  }
  if (fetchResult == WorkFetchResult::NoWork) {
    m_tapeSessionTracker->updateTapeTransferStats({});
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::NoFilesToRecall);
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::EmptyMount);
    logContext.log(log::INFO, "Skipping retrieve tape mount: no files to retrieve");
    return;
  }

  // Check disk space reservation before committing to a tape mount.
  if (!recallTaskInjector.testDiskSpaceReservationWorking()) {
    m_tapeSessionTracker->updateTapeTransferStats({});
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::DiskSpaceReservationTestFailure);
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::EmptyMount);
    logContext.log(log::WARNING, "Skipping retrieve tape mount: disk space reservation test failed");
    return;
  }

  // We got something to retrieve. Time to start the machinery
  tapeReadThread.setWaitForInstructionsTime(startupTimer.secs());

  // We still haven't obtained a physical mount at this point: that will happen when we start the tape thread.
  // However, at this point we are sure we are at least attempting to physically mount a tape.
  m_tapeSessionTracker->setMountAttempted(true);
  // Do not unwind pipeline resources unless every worker has joined successfully.
  runOrExitOnWorkerFailure(logContext, [&] {
    tapeReadThread.startThreadsWithInjector(recallTaskInjector);
    diskWriteThreadPool.startThreads();
    reportPacker.startThreads();
    recallTaskInjector.startThreads();
    state.completionDelegated = true;
    // This thread is now going to be idle until the system unwinds at the end of the session
    // All client notifications are done by the report packer, including the end of session
    recallTaskInjector.waitThreads();
    diskWriteThreadPool.waitThreads();
    tapeReadThread.waitThreads();
    reportPacker.waitThread();
  });
  // Done with retrieval

  // Use the tape thread's cleanup result to decide whether the drive can be reused.
  state.result.driveReusable = tapeReadThread.isDriveReusable();
  if (!state.result.driveReusable) {
    state.result.downReason = common::dataStructures::DriveDownReason::DriveCleanupFailed;
    state.result.downDetail = tapeReadThread.cleanupError();
  }
}

void TapeSession::executeWrite(log::LogContext& logContext,
                               ArchiveMount& archiveMount,
                               ExecutionState& state,
                               std::stop_token stopToken) {
  // We are ready to start the session. We need to create the whole machinery
  // in order to get the task injector ready to check if we actually have a
  // file to migrate.

  // Drive discovery
  auto drive = findDrive(logContext, state);

  // We can now start instantiating all the components of the data path
  // Allocate all the elements of the memory management (in proper order
  // to refer them to each other)
  MigrationMemoryManager memoryManager(m_transfersConfig.buffer_count, m_transfersConfig.buffer_size_bytes, logContext);
  MigrationReportPacker reportPacker(&archiveMount, logContext, *m_tapeSessionTracker);
  TapeWriteSingleThread tapeWriteThread(*drive,
                                        m_mediaChanger,
                                        *m_tapeSessionTracker,
                                        m_volInfo,
                                        logContext,
                                        reportPacker,
                                        m_transfersConfig.archive.flush_max_files,
                                        m_transfersConfig.archive.flush_max_bytes,
                                        c_useLbp,
                                        m_useEncryption,
                                        (m_useEncryption ? m_transfersConfig.encryption_key_file : std::string {}),
                                        archiveMount,
                                        m_tapeLoadTimeoutSecs,
                                        m_tapeUnloadTimeoutSecs,
                                        m_catalogue);

  DiskReadThreadPool diskReadThreadPool(m_transfersConfig.disk_io_threads,
                                        m_transfersConfig.archive.fetch_max_files,
                                        m_transfersConfig.archive.fetch_max_bytes,
                                        *m_tapeSessionTracker,
                                        logContext,
                                        c_xrootTimeout);

  // Configure when the injector should stop waiting for more archive work.
  const auto& underfill = m_transfersConfig.archive.underfill;
  const common::dataStructures::ArchiveDismountPolicy archiveDismountPolicy(underfill.watch_period_secs,
                                                                            underfill.minimum_samples,
                                                                            underfill.start_threshold_percent,
                                                                            underfill.recovery_threshold_percent);
  MigrationTaskInjector migrationTaskInjector(memoryManager,
                                              diskReadThreadPool,
                                              tapeWriteThread,
                                              archiveMount,
                                              m_transfersConfig.archive.fetch_max_files,
                                              m_transfersConfig.archive.fetch_max_bytes,
                                              archiveDismountPolicy,
                                              *m_tapeSessionTracker,
                                              logContext,
                                              stopToken);
  // We are now ready to put everything in motion. First step is to check
  // we get any concrete job to be done from the client (via the task injector)
  utils::Timer startupTimer;
  WorkFetchResult fetchResult;
  // Inject initial archive work before attempting to mount the tape.
  try {
    fetchResult = migrationTaskInjector.synchronousInjection();
  } catch (...) {
    m_tapeSessionTracker->recordFailure(TapeSessionFailure::TaskInjection);
    throw;
  }
  if (fetchResult == WorkFetchResult::StopRequested) {
    m_tapeSessionTracker->updateTapeTransferStats({});
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::EmptyMount);
    logContext.log(log::INFO, "Skipping archive tape mount: shutdown requested");
    return;
  }
  if (fetchResult == WorkFetchResult::NoWork) {
    m_tapeSessionTracker->updateTapeTransferStats({});
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::NoFilesToMigrate);
    m_tapeSessionTracker->recordEvent(TapeSessionEvent::EmptyMount);
    logContext.log(log::INFO, "Skipping archive tape mount: no files to archive");
    return;
  }

  const uint64_t firstFseqFromClient = migrationTaskInjector.firstFseqToWrite();

  // The last fseq written on the tape is the first file's fseq minus one
  tapeWriteThread.setlastFseq(firstFseqFromClient - 1);

  // We got something to archive. Time to start the machinery

  // We still haven't obtained a physical mount at this point: that will happen when we start the tape thread.
  // However, at this point we are sure we are at least attempting to physically mount a tape.
  m_tapeSessionTracker->setMountAttempted(true);
  // Do not unwind pipeline resources unless every worker has joined successfully.
  runOrExitOnWorkerFailure(logContext, [&] {
    memoryManager.startThreads();
    diskReadThreadPool.startThreads(migrationTaskInjector);
    tapeWriteThread.setWaitForInstructionsTime(startupTimer.secs());
    tapeWriteThread.startThreadsWithInjector(migrationTaskInjector);
    reportPacker.startThreads();
    migrationTaskInjector.startThreads();
    state.completionDelegated = true;
    // This thread is now going to be idle until the system unwinds at the end of the session
    // All client notifications are done by the report packer, including the end of session
    migrationTaskInjector.waitThreads();
    tapeWriteThread.waitThreads();
    diskReadThreadPool.waitThreads();
    memoryManager.waitThreads();
    reportPacker.waitThread();
  });
  // Done with archival

  // Use the tape thread's cleanup result to decide whether the drive can be reused.
  state.result.driveReusable = tapeWriteThread.isDriveReusable();
  if (!state.result.driveReusable) {
    state.result.downReason = common::dataStructures::DriveDownReason::DriveCleanupFailed;
    state.result.downDetail = tapeWriteThread.cleanupError();
  }
}

std::unique_ptr<drive::DriveInterface> TapeSession::findDrive(log::LogContext& logContext, ExecutionState& state) {
  constexpr auto reason = common::dataStructures::DriveDownReason::SessionDriveAccessFailed;
  std::string_view stage = "Drive discovery failed";
  try {
    return drive::createDrive(m_driveInfo, m_sysWrapper, &stage);
  } catch (...) {
    // Record the operation stage and cause before propagating the original exception.
    std::string detail(stage);
    detail += ": ";
    detail += exception::currentExceptionMessage();
    state.result.downReason = reason;
    state.result.downDetail = detail;
    state.result.driveReusable = false;
    logContext.log(common::dataStructures::driveDownReasonSeverity(reason),
                   common::dataStructures::formatDriveDownReason(reason, detail));
    throw;
  }
}

void TapeSession::configureRAO(log::LogContext& logContext, RecallTaskInjector& taskInjector) {
  using LabelFormat = common::dataStructures::Label::Format;
  // Enstore did not store block IDs; its readers position by file sequence instead.
  constexpr std::array formatsWithoutRAO {LabelFormat::Enstore, LabelFormat::EnstoreLarge};
  if (std::ranges::find(formatsWithoutRAO, m_volInfo.labelFormat) != formatsWithoutRAO.end()) {
    LabelFormat format = static_cast<LabelFormat>(m_volInfo.labelFormat);
    std::ostringstream format_str;
    format_str << std::showbase << std::internal << std::setfill('0') << std::hex << std::setw(4)
               << static_cast<unsigned int>(format);
    log::ScopedParamContainer params(logContext);
    params.add("tapeVid", m_volInfo.vid).add("mountId", m_volInfo.mountId).add("labelFormat", format_str.str());
    logContext.log(log::INFO, "TapeSession::executeRead Tape LabelFormat incompatible with RAO. Setting RAO false.");
  } else {
    std::optional<rao::RAOParams> softwareRaoParams;
    if (m_softwareRao) {
      softwareRaoParams.emplace(m_transfersConfig.retrieve.rao_software_algorithm,
                                c_raoLtoAlgorithmOptions,
                                m_volInfo.vid);
    }
    taskInjector.initRAO(m_hardwareRao, softwareRaoParams, &m_catalogue);
  }
}

}  // namespace cta::tape::daemon
