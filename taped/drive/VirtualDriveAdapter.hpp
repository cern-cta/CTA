/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "taped/drive/DriveInterface.hpp"
#include "vtl/VirtualDrive.hpp"

namespace cta::tape::drive {

/// Map the virtual cartridge operations and counters to the tape drive contract.
class VirtualDriveAdapter final : public DriveInterface {
public:
  VirtualDriveAdapter(const std::string& driveName, const std::string& library, const std::filesystem::path& baseDir)
      : m_drive(driveName, library, baseDir) {}

  void waitUntilTapeLoaded(std::chrono::milliseconds, bool) override;
  MediaState refreshDevice() override;

  void unloadTape() override { m_drive.unloadTape(); }

  void writeBlock(const void* data, size_t count) override { m_drive.writeBlock(data, count); }

  ssize_t readBlock(void* data, size_t count) override { return m_drive.readBlock(data, count); }

  void readExactBlock(void* data, size_t count, const std::string& ctx) override {
    m_drive.readExactBlock(data, count, ctx);
  }

  void positionToLogicalObject(uint32_t block) override { m_drive.positionToLogicalObject(block); }

  positionInfo getPositionInfo() override {
    return {.currentPosition = m_drive.position(),
            .oldestDirtyObject = 0,
            .dirtyObjectsCount = 0,
            .dirtyBytesCount = 0};
  }

  physicalPositionInfo getPhysicalPositionInfo() override {
    return {.wrap = static_cast<uint8_t>(m_drive.position()), .lpos = 0};
  }

  void fastSpaceToEOM() override { m_drive.spaceToEOM(); }

  void rewind() override { m_drive.rewind(); }

  void spaceToEOM() override { m_drive.spaceToEOM(); }

  void spaceFileMarksBackwards(size_t count) override { m_drive.spaceFileMarksBackwards(count); }

  void spaceFileMarksForward(size_t count) override { m_drive.spaceFileMarksForward(count); }

  void flush() override { m_drive.flush(); }

  void writeSyncFileMarks(size_t count) override { m_drive.writeFileMarks(count); }

  void writeImmediateFileMarks(size_t count) override { m_drive.writeFileMarks(count); }

  void readFileMark(const std::string& ctx) override { m_drive.readFileMark(ctx); }

  // Status and transfer statistics.

  driveStatus getDriveStatus() override;

  bool hasTapeInPlace() override { return m_drive.hasTapeInPlace(); }

  bool isWriteProtected() override { return false; }

  bool isAtBOT() override { return m_drive.isAtBOT(); }

  bool isAtEOD() override { return m_drive.isAtEOD(); }

  bool isTapeBlank() override { return m_drive.isTapeBlank(); }

  /// Report bytes transferred since the last reset; virtual tapes do not compress data.
  compressionStats getCompression() override;

  /// Reset compression accounting without changing the per-mount counters.
  void clearCompressionStats() override { m_reset = m_drive.transfers(); }

  // Match hardware log-page keys; report current-session bytes, or zero without an open session.
  std::map<std::string, uint64_t> getTapeWriteErrors() override;

  std::map<std::string, uint64_t> getTapeReadErrors() override;

  std::map<std::string, uint32_t> getTapeNonMediumErrors() override;

  std::map<std::string, float> getQualityStats() override;

  std::map<std::string, uint32_t> getDriveStats() override;

  std::map<std::string, uint32_t> getVolumeStats() override { return {}; }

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

  std::vector<endOfWrapPosition> getEndOfWrapPositions() override;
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
  vtl::VirtualDrive m_drive;
  vtl::VirtualDrive::Transfers m_reset;
  lbpToUse m_lbpToUse = lbpToUse::disabled;
};

}  // namespace cta::tape::drive
