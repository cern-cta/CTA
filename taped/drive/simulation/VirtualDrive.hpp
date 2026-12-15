/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#pragma once

#include "InMemoryTape.hpp"
#include "common/simulation/VirtualLibraryConfig.hpp"
#include "common/simulation/VirtualLibraryLayout.hpp"
#include "taped/drive/DriveInterface.hpp"

#include <chrono>
#include <filesystem>
#include <map>
#include <optional>
#include <string>

namespace cta::tape::drive {

/// State owned by a drive's open cartridge session; filesystem markers describe physical state.
struct VirtualTapeSession {
  std::filesystem::path m_path;
  InMemoryTape m_tape;
  common::simulation::VirtualMediaSimulationConfig m_simulation;
  bool m_dirty = false;
  uint64_t m_bytesWritten = 0;
  uint64_t m_bytesRead = 0;
  uint64_t m_bytesWrittenAtCompressionReset = 0;
  uint64_t m_bytesReadAtCompressionReset = 0;
  // A default timestamp means no file header has been transferred in this session.
  std::chrono::steady_clock::time_point m_lastWriteTime {};
  std::chrono::steady_clock::time_point m_lastReadTime {};
};

/// Filesystem-backed virtual drive for development and system tests.
/// Tape blocks are held in memory; changes are saved on unload, or on flush when configured.
/// The media changer moves cartridge files between slots and drive directories.
/// Tape I/O and position queries require a session opened by waitUntilTapeLoaded(); unload closes it.
class VirtualDrive : public DriveInterface {
public:
  /// Read shared media types from baseDir/config/media-types.toml.
  VirtualDrive(std::string driveName, std::string logicalLibraryName, std::filesystem::path baseDir);
  ~VirtualDrive() override = default;

  /// Read the loaded cartridge into memory; throw MediaNotReady if no cartridge is marked loaded.
  void waitUntilTapeLoaded(std::chrono::milliseconds timeout, bool retryWhenAbsent) override;

  MediaState refreshDevice() override;

  /// Save pending cartridge changes, then remove the shared .loaded marker.
  /// The cartridge remains in the drive directory until robotic dismount.
  void unloadTape() override;

  // Drive-status and hardware-info overrides.
  driveStatus getDriveStatus() override;
  deviceInfo getDeviceInfo() override;
  std::string getSerialNumber() override;

  // These SCSI concepts have no meaning for a virtual tape; silently ignored.
  void setDensityAndCompression(bool = true, unsigned char = 0) override {}

  void setSTBufferWrite(bool) override {}

  drive::LBPInfo getLBPInfo() override;

  void setLogicalBlockProtection(unsigned char, unsigned char, bool, bool) override {}

  void setEncryptionKey(const std::string&) override {}

  bool clearEncryptionKey() override { return false; }

  bool isEncryptionCapEnabled() override { return false; }

  /// Write a block, limiting the file rate at HDR1 labels when configured.
  void writeBlock(const void* data, size_t count) override;

  ssize_t readBlock(void* data, size_t count) override;

  /// Read one complete block, applying the configured file-rate limit at HDR1 labels.
  void readExactBlock(void* data, size_t count, const std::string& ctx) override;

  /// Report bytes transferred since the last reset; virtual tapes do not compress data.
  compressionStats getCompression() override;

  /// Reset compression accounting without changing the per-mount counters.
  void clearCompressionStats() override;

  // --- Delegation to InMemoryTape (tape-block operations) ---

  void positionToLogicalObject(uint32_t b) override { session().m_tape.positionToLogicalObject(b); }

  positionInfo getPositionInfo() override { return session().m_tape.getPositionInfo(); }

  physicalPositionInfo getPhysicalPositionInfo() override { return session().m_tape.getPhysicalPositionInfo(); }

  std::vector<endOfWrapPosition> getEndOfWrapPositions() override;
  void enableCRC32CLogicalBlockProtectionReadOnly() override;
  void enableCRC32CLogicalBlockProtectionReadWrite() override;
  void disableLogicalBlockProtection() override;

  void fastSpaceToEOM(void) override { session().m_tape.fastSpaceToEOM(); }

  void rewind(void) override { session().m_tape.rewind(); }

  void spaceToEOM(void) override { session().m_tape.spaceToEOM(); }

  void spaceFileMarksBackwards(size_t count) override { session().m_tape.spaceFileMarksBackwards(count); }

  void spaceFileMarksForward(size_t count) override { session().m_tape.spaceFileMarksForward(count); }

  /// Persist the mounted cartridge only when its media type enables persist_on_flush.
  void flush(void) override;

  void writeSyncFileMarks(size_t count) override;

  void writeImmediateFileMarks(size_t count) override { writeSyncFileMarks(count); }

  void readFileMark(const std::string& ctx) override { session().m_tape.readFileMark(ctx); }

  bool isWriteProtected() override;

  bool isAtBOT() override { return session().m_tape.isAtBOT(); }

  bool isAtEOD() override { return session().m_tape.isAtEOD(); }

  bool isTapeBlank() override { return session().m_tape.isTapeBlank(); }

  lbpToUse getLbpToUse() override;

  bool hasTapeInPlace() override;

  // --- Drive-metadata and SCSI stubs ---
  std::string getGenericSCSIPath() override { return ""; }

  std::string getDriveFirmwareVersion() override { return "0.0"; }

  // Match hardware log-page keys; report current-session bytes, or zero without an open session.
  std::map<std::string, uint64_t> getTapeWriteErrors() override {
    return {
      {"mountTotalCorrectedWriteErrors",   0                                        },
      {"mountTotalWriteBytesProcessed",    m_session ? m_session->m_bytesWritten : 0},
      {"mountTotalUncorrectedWriteErrors", 0                                        }
    };
  }

  std::map<std::string, uint64_t> getTapeReadErrors() override {
    return {
      {"mountTotalCorrectedReadErrors",   0                                     },
      {"mountTotalReadBytesProcessed",    m_session ? m_session->m_bytesRead : 0},
      {"mountTotalUncorrectedReadErrors", 0                                     }
    };
  }

  std::map<std::string, uint32_t> getTapeNonMediumErrors() override {
    return {
      {"mountTotalNonMediumErrorCounts", 0}
    };
  }

  std::map<std::string, float> getQualityStats() override {
    return {
      {"lifetimeMediumEfficiencyPrct", 100.0f},
      {"mountReadEfficiencyPrct",      100.0f},
      {"mountWriteEfficiencyPrct",     100.0f}
    };
  }

  std::map<std::string, uint32_t> getDriveStats() override {
    return {
      {"mountTemps",             0},
      {"mountReadTransients",    0},
      {"mountWriteTransients",   0},
      {"mountTotalReadRetries",  0},
      {"mountTotalWriteRetries", 0},
      {"mountServoTemps",        0},
      {"mountServoTransients",   0}
    };
  }

  std::map<std::string, uint32_t> getVolumeStats() override { return {}; }

  std::vector<uint16_t> getTapeAlertCodes() override { return {}; }

  std::vector<std::string> getTapeAlerts(const std::vector<uint16_t>&) override { return {}; }

  std::vector<std::string> getTapeAlertsCompact(const std::vector<uint16_t>&) override { return {}; }

  bool tapeAlertsCriticalForWrite(const std::vector<uint16_t>&) override { return false; }

  cta::tape::SCSI::Structures::RAO::udsLimits getLimitUDS() override;

  void queryRAO(std::list<SCSI::Structures::RAO::blockLims>& files, int) override { files.reverse(); }

private:
  const std::string m_driveName;
  const common::simulation::VirtualLibraryLayout m_layout;

  lbpToUse m_lbpToUse = lbpToUse::disabled;

  // Media-type properties indexed by name, loaded once at construction.
  std::map<std::string, common::simulation::VirtualMediaTypeConfig> m_mediaTypes;

  std::optional<VirtualTapeSession> m_session;

  /// Require an open cartridge session for tape I/O and position queries.
  VirtualTapeSession& session();

  /// True when the block is the HDR1 label, i.e. the first block of a file: the per-file marker
  /// both throttles key off.
  static bool isFileHeader(const void* data, size_t count);

  /// Sleep for the remaining file interval; idle time does not accumulate throttle debt.
  static void throttle(uint32_t rateHz, std::chrono::steady_clock::time_point& last);

  // Magic word and format version written at the beginning of each .tape file.
  static constexpr uint32_t k_magic = 0x43544150;  // 'CTAP'
  static constexpr uint32_t k_version = 1;

  // Save pending changes via an atomic tmp+rename; clear the dirty flag only after publication succeeds.
  static void savePendingChanges(VirtualTapeSession& session);

  // Prepare cartridge contents without modifying the active session; an empty file is a blank tape.
  static InMemoryTape loadTape(const std::filesystem::path& tapePath, uint64_t capacity);

  // Load shared media-type definitions; throws if missing or invalid.
  void parseMediaTypes();

  // Resolve cartridge metadata; throws if missing, invalid or referencing an unknown type.
  const common::simulation::VirtualMediaTypeConfig& infoForVid(const std::string& vid) const;
};

}  // namespace cta::tape::drive
