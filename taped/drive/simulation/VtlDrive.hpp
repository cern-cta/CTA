/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#pragma once

#include "InMemoryTape.hpp"
#include "taped/drive/DriveInterface.hpp"

#include <chrono>
#include <filesystem>
#include <limits>
#include <map>
#include <random>
#include <string>

namespace cta::tape::drive {

/// Filesystem-backed virtual drive for hardware-free stress tests.
/// Tape blocks are held in memory and saved on unload, or on flush when configured.
/// The media changer moves cartridge files between slots and drive directories.
class VtlDrive : public DriveInterface {
public:
  /// Read configuration from baseDir/config/<logicalLibraryName>/library.toml.
  VtlDrive(std::string driveName, std::string logicalLibraryName, std::filesystem::path baseDir);
  ~VtlDrive() override = default;

  /// Load the cartridge selected by the changer, synthesizing VOL1 for a blank tape.
  /// Simulated mount delay ranges from mountDelayMs to twice that value.
  void waitUntilTapeLoaded(std::chrono::milliseconds timeout, bool retryWhenAbsent) override;

  MediaState refreshDevice() override;

  /**
   * Serialises the current m_tape state back to the *.tape file via an atomic
   * tmp-rename, then marks the tape as absent.  Saving is skipped if no tape
   * was ever loaded in this session.
   */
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

  // --- Delegation to InMemoryTape (tape-block operations) ---
  compressionStats getCompression() override { return m_tape.getCompression(); }

  void clearCompressionStats() override { m_tape.clearCompressionStats(); }

  void positionToLogicalObject(uint32_t b) override { m_tape.positionToLogicalObject(b); }

  positionInfo getPositionInfo() override { return m_tape.getPositionInfo(); }

  physicalPositionInfo getPhysicalPositionInfo() override { return m_tape.getPhysicalPositionInfo(); }

  std::vector<endOfWrapPosition> getEndOfWrapPositions() override;
  void enableCRC32CLogicalBlockProtectionReadOnly() override;
  void enableCRC32CLogicalBlockProtectionReadWrite() override;
  void disableLogicalBlockProtection() override;

  void fastSpaceToEOM(void) override { m_tape.fastSpaceToEOM(); }

  void rewind(void) override { m_tape.rewind(); }

  void spaceToEOM(void) override { m_tape.spaceToEOM(); }

  void spaceFileMarksBackwards(size_t count) override { m_tape.spaceFileMarksBackwards(count); }

  void spaceFileMarksForward(size_t count) override { m_tape.spaceFileMarksForward(count); }

  /**
   * In-memory flush, plus an eager saveTape() when the current cartridge's media type has
   * persistOnFlush enabled (default off — see MediaTypeInfo::persistOnFlush).
   */
  void flush(void) override;

  void writeSyncFileMarks(size_t count) override { m_tape.writeSyncFileMarks(count); }

  void writeImmediateFileMarks(size_t count) override { m_tape.writeImmediateFileMarks(count); }

  void readFileMark(const std::string& ctx) override { m_tape.readFileMark(ctx); }

  bool isWriteProtected() override;

  bool isAtBOT() override { return m_tape.isAtBOT(); }

  bool isAtEOD() override { return m_tape.isAtEOD(); }

  bool isTapeBlank() override { return m_tape.isTapeBlank(); }

  lbpToUse getLbpToUse() override;

  bool hasTapeInPlace() override;

  // --- Drive-metadata and SCSI stubs ---
  std::string getGenericSCSIPath() override { return ""; }

  std::string getDriveFirmwareVersion() override { return "0.0"; }

  // Match the hardware log-page keys, with measured bytes and no simulated medium errors.
  std::map<std::string, uint64_t> getTapeWriteErrors() override {
    return {
      {"mountTotalCorrectedWriteErrors",   0                  },
      {"mountTotalWriteBytesProcessed",    m_mountBytesWritten},
      {"mountTotalUncorrectedWriteErrors", 0                  }
    };
  }

  std::map<std::string, uint64_t> getTapeReadErrors() override {
    return {
      {"mountTotalCorrectedReadErrors",   0               },
      {"mountTotalReadBytesProcessed",    m_mountBytesRead},
      {"mountTotalUncorrectedReadErrors", 0               }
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

  // Per-media-type properties derived from library.toml at construction time.
  struct MediaTypeInfo {
    uint64_t capacityBytes = std::numeric_limits<uint64_t>::max();
    uint32_t mountDelayMs = 0;
    // Adaptive-throttle ceilings in files/sec (one HDR1 block per file).
    // 0 = disabled (transfer at RAM speed).
    uint32_t maxWriteRateHz = 0;
    uint32_t maxReadRateHz = 0;
    // Persist on flush as well as unload; otherwise transfers remain in memory until unload.
    bool persistOnFlush = false;
  };

private:
  /// Find the mounted cartridge, rejecting ambiguous drive contents.
  std::filesystem::path mountedTapePath() const;

  const std::string m_driveName;
  const std::string m_logicalLibrary;
  const std::filesystem::path m_baseDir;

  InMemoryTape m_tape;
  bool m_unloaded = false;
  lbpToUse m_lbpToUse = lbpToUse::disabled;

  // Maps VID prefix (e.g. "ST") → MediaTypeInfo for that media type.
  // Populated by parseLibraryConf() at construction.
  std::map<std::string, MediaTypeInfo> m_mediaTypes;

  // Full path to the *.tape file in drives/<driveName>/ after waitUntilTapeLoaded().
  // Empty when no tape is loaded in the current session.
  std::filesystem::path m_currentTapePath;

  // Bytes written to and read from the cartridge since it was loaded, reported through
  // getTapeWriteErrors()/getTapeReadErrors() as a real drive reports its SCSI log-page counters.
  // Reset by waitUntilTapeLoaded() for each newly loaded cartridge.
  uint64_t m_mountBytesWritten = 0;
  uint64_t m_mountBytesRead = 0;

  // Per-file rate limits and clocks, reset when a cartridge is loaded.
  uint32_t m_maxWriteRateHz = 0;
  uint32_t m_maxReadRateHz = 0;
  // Set from MediaTypeInfo::persistOnFlush at each waitUntilTapeLoaded call; see flush().
  bool m_persistOnFlush = false;
  // Default-constructed time_point (epoch) signals "no file transferred yet on this cartridge".
  // Both are reset when a cartridge is loaded, so the tape change is not mistaken for queue wait.
  std::chrono::steady_clock::time_point m_lastWriteBlockTime;
  std::chrono::steady_clock::time_point m_lastReadBlockTime;

  /// True when the block is the HDR1 label, i.e. the first block of a file: the per-file marker
  /// both throttles key off.
  static bool isFileHeader(const void* data, size_t count);

  /// Sleep for the remaining file interval; idle time does not accumulate throttle debt.
  static void throttle(uint32_t rateHz, std::chrono::steady_clock::time_point& last);

  // Per-drive RNG for jittering mount delay; seeded from drive name XOR current time.
  std::mt19937 m_rng;

  // Magic word and format version written at the beginning of each .tape file.
  static constexpr uint32_t k_magic = 0x43544150;  // 'CTAP'
  static constexpr uint32_t k_version = 1;

  // Serialise m_tape to m_currentTapePath via an atomic tmp+rename.
  void saveTape() const;

  // Deserialise from tapePath into m_tape.  Clears m_tape first.
  // An empty file leaves m_tape empty (blank tape).
  void loadTape(const std::filesystem::path& tapePath);

  // Parse baseDir/config/<lib>/library.toml.  Populates m_mediaTypes.
  // Throws if the file is missing or malformed.
  void parseLibraryConf();

  // Look up MediaTypeInfo for a given VID by longest-prefix match.
  // Returns a default-constructed MediaTypeInfo (unlimited capacity, no delay)
  // if no prefix matches.
  MediaTypeInfo infoForVid(const std::string& vid) const;
};

}  // namespace cta::tape::drive
