/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/process/ProcessCap.hpp"
#include "common/process/threading/BlockingQueue.hpp"
#include "common/process/threading/Thread.hpp"
#include "common/utils/Timer.hpp"
#include "taped/drive/DriveInterface.hpp"
#include "taped/drive/MountedTape.hpp"
#include "taped/file/Exceptions.hpp"
#include "taped/file/FileWriter.hpp"
#include "taped/file/WriteSession.hpp"
#include "taped/session/TapeSessionTracker.hpp"
#include "taped/session/TapeSingleThreadInterface.hpp"
#include "taped/session/archive/MigrationReportPacker.hpp"
#include "taped/session/archive/TapeWriteTask.hpp"

#include <iostream>
#include <stdio.h>

namespace cta::tape::daemon {

// forward declaration
class MigrationTaskInjector;

/**
 * This class will execute the different tape write tasks.
 *
 */
class TapeWriteSingleThread : public TapeSingleThreadInterface<TapeWriteTask> {
public:
  /**
   * Constructor
   */
  TapeWriteSingleThread(cta::tape::drive::DriveInterface& drive,
                        cta::mediachanger::MediaChangerProxy& mediaChanger,
                        TapeSessionTracker& tracker,
                        const VolumeInfo& volInfo,
                        const cta::log::LogContext& logContext,
                        MigrationReportPacker& reportPacker,
                        uint64_t filesBeforeFlush,
                        uint64_t bytesBeforeFlush,
                        const bool useLbp,
                        const bool useEncryption,
                        const std::string& encryptionKeyFile,
                        const cta::ArchiveMount& archiveMount,
                        const uint32_t tapeLoadTimeout,
                        const uint32_t tapeUnloadTimeout,
                        cta::catalogue::Catalogue& catalogue);

  /// Attach the injector and start the tape writer.
  /// The tape thread needs it to stop further injection when a tape operation fails.
  /// Attach it here because constructing the injector requires the tape writer to exist first.
  /// The injector must remain alive until the tape writer has been joined.
  void startThreadsWithInjector(MigrationTaskInjector& injector);

  /**
   * Requeues all jobs in from the list of jobIDs failed tape tasks
   *
   * @param jobIDsList list of job IDs as strings
   * @param lc         logging context
   */
  void requeueUnprocessedTasks(const std::list<std::string>& jobIDsList, cta::log::LogContext& lc) const;
  /**
   *
   * @param lastFseq
   */
  void setlastFseq(uint64_t lastFseq);

private:
  // Finalize worker reporting around the mounted cartridge cleanup.
  class TapeThreadFinalizer {
    TapeWriteSingleThread& m_this;
    // As we are living in the single thread of tape, we can borrow the timer
    cta::utils::Timer& m_timer;
    std::optional<MountedTape>& m_mountedTape;
    const std::optional<DriveCleaner::CleanupResult>& m_cleanupResult;

  public:
    TapeThreadFinalizer(TapeWriteSingleThread& parent,
                        cta::utils::Timer& timer,
                        std::optional<MountedTape>& mountedTape,
                        const std::optional<DriveCleaner::CleanupResult>& cleanupResult)
        : m_this(parent),
          m_timer(timer),
          m_mountedTape(mountedTape),
          m_cleanupResult(cleanupResult) {}

    ~TapeThreadFinalizer();
  };

  /**
   * Will throw an exception if we cant write on the tape
   */
  void isTapeWritable() const;

  /**
   * Log m_stats parameters into m_logContext with msg at the given level
   */
  void logWithStats(cta::log::Level level, const std::string& msg, cta::log::ScopedParamContainer& params);

  /**
   * Function to open the WriteSession
   * If successful, returns a std::unique_ptr on it. A copy of that std::unique_ptr
   * will give the caller the ownership of the opened session (see unique_ptr
   * copy constructor, which has a move semantic)
   * @return the WriteSession we need to write on tape
   */
  std::unique_ptr<cta::tape::tapeFile::WriteSession> openWriteSession();

  /**
   * Execute flush on tape, do some log and report the flush to the client
   * @param message the message the log will register
   * @param bytes the number of bytes that have been written since the last flush
   * (for logging)
   * @param files the number of files that have been written since the last flush
   * (also for logging)
   */
  void tapeFlush(const std::string& message, uint64_t bytes, uint64_t files, cta::utils::Timer& timer);

  /**
   * After waiting for the drive, we will dump the tape alert log content, if it
   * is not empty
   * @return true if any critical for write alert was detected
   */
  bool logAndCheckTapeAlertsForWrite();

  void run() override;

  //m_filesBeforeFlush and m_bytesBeforeFlush are thresholds for flushing
  //the first one crossed will trigger the flush on tape

  ///how many file written before flushing on tape
  const uint64_t m_filesBeforeFlush;

  ///how many bytes written before flushing on tape
  const uint64_t m_bytesBeforeFlush;

  ///the object that will send reports to the client
  MigrationReportPacker& m_reportPacker;

  /// Last sequence written; initialized from the first injected file's sequence minus one.
  uint64_t m_lastFseq = 0;

  /// Whether to enable drive compression.
  const bool m_compress = false;

  /**
   * The boolean variable describing to use on not to use Logical
   * Block Protection.
   */
  const bool m_useLbp;

  /**
   * Reference to the archive mount object that
   * stores the virtual organization (vo) of the tape, the tape pool in which the tape is
   * and the density of the tape
   */
  const cta::ArchiveMount& m_archiveMount;

  /**
   * Reference to the catalogue. It is only used in EncryptionControl to modify tape information
   */
  cta::catalogue::Catalogue& m_catalogue;

protected:
  void countTapeAlert(uint16_t tapeAlertCode) override { m_tracker.incrementTapeAlert(tapeAlertCode); }

  /**
   * Logs SCSI metrics for write session.
   */
  void logSCSIMetrics() override;

private:
  /**
   *  Pointer to the task injector allowing termination signaling
   */
  MigrationTaskInjector* m_taskInjector {};

};  // class TapeWriteSingleThread

}  // namespace cta::tape::daemon
