/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "taped/drive/DriveInterface.hpp"
#include "vtl/VirtualDrive.hpp"

#include <limits>

namespace cta::tape::drive {

/// @brief Map virtual cartridge operations and counters to the tape drive contract.
///
/// See lib/cpp/cta-vtl/README.md for why the factories use adapters.
class VirtualDriveAdapter final : public DriveInterface {
public:
  VirtualDriveAdapter(const std::string& driveName, const std::string& library, const std::filesystem::path& baseDir)
      : m_drive(driveName, library, baseDir) {}

  void waitUntilTapeLoaded(std::chrono::milliseconds, bool) override;
  MediaState refreshDevice() override;

  void unloadTape() override;

  void writeBlock(const void* data, size_t count) override { loadedDrive().writeBlock(data, count); }

  ssize_t readBlock(void* data, size_t count) override { return loadedDrive().readBlock(data, count); }

  void readExactBlock(void* data, size_t count, const std::string& ctx) override {
    loadedDrive().readExactBlock(data, count, ctx);
  }

  void positionToLogicalObject(uint32_t block) override { loadedDrive().positionToLogicalObject(block); }

  positionInfo getPositionInfo() override {
    return {.currentPosition = loadedDrive().position(),
            .oldestDirtyObject = 0,
            .dirtyObjectsCount = 0,
            .dirtyBytesCount = 0};
  }

  // For simplicity, simulate a single wrap with the logical block number as the longitudinal position.
  physicalPositionInfo getPhysicalPositionInfo() override { return {.wrap = 0, .lpos = loadedDrive().position()}; }

  std::vector<endOfWrapPosition> getEndOfWrapPositions() override {
    return {
      {0, std::numeric_limits<uint32_t>::max(), 0}
    };
  }

  void fastSpaceToEOM() override { loadedDrive().spaceToEOM(); }

  void rewind() override { loadedDrive().rewind(); }

  void spaceToEOM() override { loadedDrive().spaceToEOM(); }

  void spaceFileMarksBackwards(size_t count) override { loadedDrive().spaceFileMarksBackwards(count); }

  void spaceFileMarksForward(size_t count) override { loadedDrive().spaceFileMarksForward(count); }

  void flush() override { loadedDrive().flush(); }

  void writeSyncFileMarks(size_t count) override { loadedDrive().writeFileMarks(count); }

  void writeImmediateFileMarks(size_t count) override { loadedDrive().writeFileMarks(count); }

  void readFileMark(const std::string& ctx) override { loadedDrive().readFileMark(ctx); }

  // Status and transfer statistics.

  driveStatus getDriveStatus() override;

  bool hasTapeInPlace() override { return m_drive.hasTapeInPlace(); }

  bool isWriteProtected() override { return false; }

  bool isAtBOT() override { return loadedDrive().isAtBOT(); }

  bool isAtEOD() override { return loadedDrive().isAtEOD(); }

  bool isTapeBlank() override { return loadedDrive().isTapeBlank(); }

  /// Report bytes transferred since the last reset; virtual tapes do not compress data.
  compressionStats getCompression() override;

  /// Reset compression accounting without changing the per-mount counters.
  void clearCompressionStats() override { m_transfersAtLastReset = loadedDrive().transfers(); }

  // Match hardware log-page keys; report current-session bytes, or zero without an open session.
  std::map<std::string, uint64_t> getTapeWriteErrors() override;

  std::map<std::string, uint64_t> getTapeReadErrors() override;

  std::map<std::string, uint32_t> getTapeNonMediumErrors() override;

  std::map<std::string, float> getQualityStats() override;

  std::map<std::string, uint32_t> getDriveStats() override;

  std::map<std::string, uint32_t> getVolumeStats() override {
    return {
      {"vtlIgnoredIncompleteBatch", m_drive.ignoredIncompleteBatch()}
    };
  }

  // Hardware identity and unsupported SCSI features.

  deviceInfo getDeviceInfo() override;

  std::string getSerialNumber() override { return m_drive.getSerialNumber(); }

  std::string getGenericSCSIPath() override { return ""; }

  std::string getDriveFirmwareVersion() override { return "0.0"; }

  // Virtual drives accept hardware configuration calls without changing the cartridge format.
  void setDensityAndCompression(bool = true, unsigned char = 0) override {}

  void setSTBufferWrite(bool) override {}

  LBPInfo getLBPInfo() override { return {}; }

  void setLogicalBlockProtection(unsigned char, unsigned char, bool, bool) override {}

  void setEncryptionKey(const std::string&) override {}

  bool clearEncryptionKey() override { return false; }

  bool isEncryptionCapEnabled() override { return false; }

  void enableCRC32CLogicalBlockProtectionReadOnly() override;
  void enableCRC32CLogicalBlockProtectionReadWrite() override;
  void disableLogicalBlockProtection() override;

  lbpToUse getLbpToUse() override;

  std::vector<uint16_t> getTapeAlertCodes() override { return {}; }

  std::vector<std::string> getTapeAlerts(const std::vector<uint16_t>&) override { return {}; }

  std::vector<std::string> getTapeAlertsCompact(const std::vector<uint16_t>&) override { return {}; }

  bool tapeAlertsCriticalForWrite(const std::vector<uint16_t>&) override { return false; }

  RaoLimits getLimitUDS() override { return {.maxSupported = 30, .maxSize = 30000}; }

  void queryRAO(std::list<RaoBlockRange>& files, int) override { files.reverse(); }

private:
  /// Require an open session for tape I/O, positioning and transfer counters.
  vtl::VirtualDrive& loadedDrive();

  vtl::VirtualDrive m_drive;
  // Snapshot at the last compression reset. Flush reports use the difference, while mount totals keep accumulating.
  vtl::VirtualDrive::Transfers m_transfersAtLastReset;
  lbpToUse m_lbpToUse = lbpToUse::disabled;
};

}  // namespace cta::tape::drive
