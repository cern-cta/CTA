/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "VirtualDriveAdapter.hpp"

namespace cta::tape::drive {

void VirtualDriveAdapter::waitUntilTapeLoaded(std::chrono::milliseconds, bool) {
  try {
    m_drive.openTape();
  } catch (const vtl::CartridgeNotReady& ex) {
    throw MediaNotReady(ex.getMessageValue());
  }
}

void VirtualDriveAdapter::unloadTape() {
  m_drive.unloadTape();
  m_transfersAtLastReset = {};
}

vtl::VirtualDrive& VirtualDriveAdapter::loadedDrive() {
  if (!m_drive.hasSession()) {
    throw MediaNotReady("No virtual tape session open; call waitUntilTapeLoaded first");
  }
  return m_drive;
}

MediaState VirtualDriveAdapter::refreshDevice() {
  switch (m_drive.cartridgeState()) {
    case vtl::CartridgeState::Loaded:
      return MediaState::Ready;
    case vtl::CartridgeState::Empty:
      return MediaState::Absent;
    case vtl::CartridgeState::Unloaded:
      return MediaState::NotReady;
  }
  throw cta::exception::Exception("Unknown virtual cartridge state");
}

compressionStats VirtualDriveAdapter::getCompression() {
  const auto current = loadedDrive().transfers();
  compressionStats stats;
  stats.fromHost = stats.toTape = current.written - m_transfersAtLastReset.written;
  stats.fromTape = stats.toHost = current.read - m_transfersAtLastReset.read;
  return stats;
}

std::map<std::string, uint64_t> VirtualDriveAdapter::getTapeWriteErrors() {
  return {
    {"mountTotalCorrectedWriteErrors",   0                                                     },
    {"mountTotalWriteBytesProcessed",    m_drive.hasSession() ? m_drive.transfers().written : 0},
    {"mountTotalUncorrectedWriteErrors", 0                                                     }
  };
}

std::map<std::string, uint64_t> VirtualDriveAdapter::getTapeReadErrors() {
  return {
    {"mountTotalCorrectedReadErrors",   0                                                  },
    {"mountTotalReadBytesProcessed",    m_drive.hasSession() ? m_drive.transfers().read : 0},
    {"mountTotalUncorrectedReadErrors", 0                                                  }
  };
}

std::map<std::string, uint32_t> VirtualDriveAdapter::getTapeNonMediumErrors() {
  return {
    {"mountTotalNonMediumErrorCounts", 0}
  };
}

std::map<std::string, float> VirtualDriveAdapter::getQualityStats() {
  return {
    {"lifetimeMediumEfficiencyPrct", 100.0f},
    {"mountReadEfficiencyPrct",      100.0f},
    {"mountWriteEfficiencyPrct",     100.0f}
  };
}

std::map<std::string, uint32_t> VirtualDriveAdapter::getDriveStats() {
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

driveStatus VirtualDriveAdapter::getDriveStatus() {
  const bool ready = refreshDevice() == MediaState::Ready;
  // Position is known only after this object has opened the loaded cartridge.
  return {.ready = ready,
          .writeProtection = ready && isWriteProtected(),
          .eod = ready && m_drive.hasSession() && isAtEOD(),
          .bot = ready && m_drive.hasSession() && isAtBOT(),
          .hasTapeInPlace = ready};
}

deviceInfo VirtualDriveAdapter::getDeviceInfo() {
  deviceInfo devInfo;
  devInfo.product = "VirtualDrive";
  devInfo.productRevisionLevel = "0.0";
  devInfo.vendor = "CTA";
  devInfo.isPIsupported = false;
  devInfo.serialNumber = getSerialNumber();
  return devInfo;
}

void VirtualDriveAdapter::enableCRC32CLogicalBlockProtectionReadOnly() {
  m_lbpToUse = lbpToUse::crc32cReadOnly;
}

void VirtualDriveAdapter::enableCRC32CLogicalBlockProtectionReadWrite() {
  m_lbpToUse = lbpToUse::crc32cReadWrite;
}

void VirtualDriveAdapter::disableLogicalBlockProtection() {
  m_lbpToUse = lbpToUse::disabled;
}

lbpToUse VirtualDriveAdapter::getLbpToUse() {
  return m_lbpToUse;
}

std::vector<endOfWrapPosition> VirtualDriveAdapter::getEndOfWrapPositions() {
  return {
    {0, 208310, 0},
    {1, 416271, 0},
    {2, 624562, 0}
  };
}

}  // namespace cta::tape::drive
