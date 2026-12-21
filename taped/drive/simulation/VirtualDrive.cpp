/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "VirtualDrive.hpp"

#include "common/exception/Exception.hpp"
#include "common/exception/UserError.hpp"
#include "common/simulation/VirtualTapeLookup.hpp"
#include "runtime/config/ConfigLoader.hpp"

#include <cryptopp/filters.h>
#include <cryptopp/hex.h>
#include <cryptopp/sha.h>
#include <fstream>
#include <string_view>
#include <thread>
#include <utility>

namespace cta::tape::drive {

// Binary format for .tape files:
//
//   [uint32_t magic   ]  -- k_magic, sanity check
//   [uint32_t version ]  -- k_version
//   for each block:
//     [uint64_t dataSize           ]  -- 0 for a file mark, >0 for a data block
//     [char     data[dataSize]     ]  -- absent for file marks
//     [uint64_t remainingSpaceAfter]
//
// The format is little-endian on all platforms where CTA runs (x86-64).
// An empty file (size 0) means a blank tape.

VirtualDrive::VirtualDrive(std::string driveName, std::string logicalLibraryName, std::filesystem::path baseDir)
    : m_driveName(std::move(driveName)),
      m_layout(std::move(baseDir), std::move(logicalLibraryName)) {
  parseMediaTypes();
}

bool VirtualDrive::hasTapeInPlace() {
  return !common::simulation::findMountedTape(m_layout.driveDirectory(m_driveName)).empty()
         && std::filesystem::exists(m_layout.driveLoadedPath(m_driveName));
}

MediaState VirtualDrive::refreshDevice() {
  if (!common::simulation::findMountedTape(m_layout.driveDirectory(m_driveName)).empty()) {
    return std::filesystem::exists(m_layout.driveLoadedPath(m_driveName)) ? MediaState::Ready : MediaState::NotReady;
  }
  // Orphaned markers and interrupted moves still require robotic cleanup.
  if (std::filesystem::exists(m_layout.driveLockPath(m_driveName))
      || std::filesystem::exists(m_layout.driveLoadedPath(m_driveName))) {
    return MediaState::NotReady;
  }
  return MediaState::Absent;
}

void VirtualDrive::waitUntilTapeLoaded(std::chrono::milliseconds /*timeout*/, bool /*retryWhenAbsent*/) {
  const auto tapeFile = common::simulation::findMountedTape(m_layout.driveDirectory(m_driveName));
  if (tapeFile.empty() || !std::filesystem::exists(m_layout.driveLoadedPath(m_driveName))) {
    throw MediaNotReady("No virtual tape loaded in drive " + m_driveName);
  }

  // Cleanup may request readiness again; do not discard unsaved blocks.
  if (m_session) {
    if (m_session->m_path != tapeFile) {
      throw MediaNotReady("Virtual drive " + m_driveName
                          + " has a different cartridge open: " + m_session->m_path.string());
    }
    return;
  }

  const auto& info = infoForVid(tapeFile.stem().string());
  // Publish a complete session only after metadata and cartridge contents have been read successfully.
  m_session = VirtualTapeSession {.m_path = tapeFile,
                                  .m_tape = loadTape(tapeFile, info.capacity_bytes),
                                  .m_simulation = info.simulation};
}

VirtualDrive::VirtualTapeSession& VirtualDrive::session() {
  if (!m_session) {
    throw MediaNotReady("No virtual tape session open in drive " + m_driveName + "; call waitUntilTapeLoaded first");
  }
  return *m_session;
}

void VirtualDrive::unloadTape() {
  if (m_session) {
    savePendingChanges(*m_session);
  }
  // Retain the session if saving or publishing the unloaded state fails, so cleanup can retry.
  std::filesystem::remove(m_layout.driveLoadedPath(m_driveName));
  m_session.reset();
}

void VirtualDrive::flush(void) {
  auto& current = session();
  if (current.m_simulation.persist_on_flush) {
    savePendingChanges(current);
  }
}

compressionStats VirtualDrive::getCompression() {
  const auto& current = session();
  compressionStats stats;
  stats.fromHost = stats.toTape = current.m_bytesWritten - current.m_bytesWrittenAtCompressionReset;
  stats.fromTape = stats.toHost = current.m_bytesRead - current.m_bytesReadAtCompressionReset;
  return stats;
}

void VirtualDrive::clearCompressionStats() {
  auto& current = session();
  current.m_bytesWrittenAtCompressionReset = current.m_bytesWritten;
  current.m_bytesReadAtCompressionReset = current.m_bytesRead;
}

std::map<std::string, uint64_t> VirtualDrive::getTapeWriteErrors() {
  return {
    {"mountTotalCorrectedWriteErrors",   0                                        },
    {"mountTotalWriteBytesProcessed",    m_session ? m_session->m_bytesWritten : 0},
    {"mountTotalUncorrectedWriteErrors", 0                                        }
  };
}

std::map<std::string, uint64_t> VirtualDrive::getTapeReadErrors() {
  return {
    {"mountTotalCorrectedReadErrors",   0                                     },
    {"mountTotalReadBytesProcessed",    m_session ? m_session->m_bytesRead : 0},
    {"mountTotalUncorrectedReadErrors", 0                                     }
  };
}

std::map<std::string, uint32_t> VirtualDrive::getTapeNonMediumErrors() {
  return {
    {"mountTotalNonMediumErrorCounts", 0}
  };
}

std::map<std::string, float> VirtualDrive::getQualityStats() {
  return {
    {"lifetimeMediumEfficiencyPrct", 100.0f},
    {"mountReadEfficiencyPrct",      100.0f},
    {"mountWriteEfficiencyPrct",     100.0f}
  };
}

std::map<std::string, uint32_t> VirtualDrive::getDriveStats() {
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

namespace {

// A payload can also start with HDR1. Only ANSI label records are candidates for throttling.
constexpr bool isFileHeader(std::string_view block) {
  constexpr size_t kAnsiLabelSize = 80;
  return block.size() == kAnsiLabelSize && block.starts_with("HDR1");
}

static_assert(!isFileHeader("HDR1xxxx"));

}  // namespace

void VirtualDrive::throttle(uint32_t rateHz, std::chrono::steady_clock::time_point& last) {
  if (rateHz == 0) {
    return;
  }
  if (last != std::chrono::steady_clock::time_point {}) {
    const auto elapsed = std::chrono::steady_clock::now() - last;
    const std::chrono::nanoseconds minInterval {1'000'000'000LL / rateHz};
    if (elapsed < minInterval) {
      std::this_thread::sleep_for(minInterval - elapsed);
    }
  }
  last = std::chrono::steady_clock::now();
}

void VirtualDrive::writeBlock(const void* data, size_t count) {
  auto& current = session();
  // One throttle per file: HDR1 is the first block the writer emits for a file.
  if (isFileHeader({static_cast<const char*>(data), count})) {
    throttle(current.m_simulation.max_write_rate_hz, current.m_lastWriteTime);
  }
  current.m_tape.writeBlock(data, count);
  current.m_dirty = true;
  current.m_bytesWritten += count;
}

void VirtualDrive::writeSyncFileMarks(size_t count) {
  auto& current = session();
  current.m_tape.writeSyncFileMarks(count);
  if (count > 0) {
    current.m_dirty = true;
  }
}

ssize_t VirtualDrive::readBlock(void* data, size_t count) {
  auto& current = session();
  const ssize_t read = current.m_tape.readBlock(data, count);
  if (read > 0) {
    current.m_bytesRead += static_cast<uint64_t>(read);
  }
  return read;
}

void VirtualDrive::readExactBlock(void* data, size_t count, const std::string& ctx) {
  auto& current = session();
  current.m_tape.readExactBlock(data, count, ctx);
  current.m_bytesRead += count;
  if (isFileHeader({static_cast<const char*>(data), count})) {
    throttle(current.m_simulation.max_read_rate_hz, current.m_lastReadTime);
  }
}

void VirtualDrive::savePendingChanges(VirtualTapeSession& current) {
  if (!current.m_dirty) {
    return;
  }

  const auto tmpPath = std::filesystem::path(current.m_path.string() + ".tmp");

  {
    std::ofstream f(tmpPath, std::ios::binary | std::ios::trunc);
    if (!f) {
      throw cta::exception::Exception("VirtualDrive::savePendingChanges: cannot open " + tmpPath.string()
                                      + " for writing");
    }

    const auto write32 = [&](uint32_t v) { f.write(reinterpret_cast<const char*>(&v), sizeof(v)); };
    const auto write64 = [&](uint64_t v) { f.write(reinterpret_cast<const char*>(&v), sizeof(v)); };

    write32(k_magic);
    write32(k_version);

    for (const auto& block : current.m_tape.blocks()) {
      const uint64_t sz = block.data.size();
      write64(sz);
      if (sz > 0) {
        f.write(block.data.data(), static_cast<std::streamsize>(sz));
      }
      write64(block.remainingSpaceAfter);
    }

    f.flush();
    if (!f) {
      std::filesystem::remove(tmpPath);
      throw cta::exception::Exception("VirtualDrive::savePendingChanges: I/O error writing " + tmpPath.string()
                                      + " (disk full? check shared volume space)");
    }
  }

  std::filesystem::rename(tmpPath, current.m_path);
  current.m_dirty = false;
}

InMemoryTape VirtualDrive::loadTape(const std::filesystem::path& tapePath, uint64_t capacity) {
  InMemoryTape tape(capacity);
  const auto fileSize = std::filesystem::file_size(tapePath);
  if (fileSize == 0) {
    // Empty files represent blank tapes awaiting explicit labelling.
    return tape;
  }

  std::ifstream f(tapePath, std::ios::binary);
  if (!f) {
    throw cta::exception::Exception("VirtualDrive::loadTape: cannot open " + tapePath.string() + " for reading");
  }

  uint32_t magic = 0, version = 0;
  f.read(reinterpret_cast<char*>(&magic), sizeof(magic));
  f.read(reinterpret_cast<char*>(&version), sizeof(version));
  if (!f || magic != k_magic) {
    throw cta::exception::Exception("VirtualDrive::loadTape: " + tapePath.string() + " has wrong magic (got "
                                    + std::to_string(magic) + ", expected " + std::to_string(k_magic) + ")");
  }
  if (version != k_version) {
    throw cta::exception::Exception("VirtualDrive::loadTape: " + tapePath.string() + " has unsupported version "
                                    + std::to_string(version));
  }

  std::vector<InMemoryTape::Block> blocks;
  auto remainingBytes = fileSize - sizeof(magic) - sizeof(version);
  while (remainingBytes > 0) {
    if (remainingBytes < 2 * sizeof(uint64_t)) {
      throw cta::exception::Exception("VirtualDrive::loadTape: truncated block in " + tapePath.string());
    }
    InMemoryTape::Block block;
    uint64_t sz = 0;
    f.read(reinterpret_cast<char*>(&sz), sizeof(sz));
    if (!f) {
      throw cta::exception::Exception("VirtualDrive::loadTape: truncated block size in " + tapePath.string());
    }
    remainingBytes -= sizeof(sz);
    // Check the payload and trailing capacity field before allocating from an on-disk size.
    if (sz > remainingBytes - sizeof(block.remainingSpaceAfter)) {
      throw cta::exception::Exception("VirtualDrive::loadTape: block size exceeds remaining data in "
                                      + tapePath.string());
    }
    if (sz > 0) {
      block.data.resize(sz);
      f.read(block.data.data(), static_cast<std::streamsize>(sz));
      if (!f) {
        throw cta::exception::Exception("VirtualDrive::loadTape: truncated block in " + tapePath.string());
      }
    }
    f.read(reinterpret_cast<char*>(&block.remainingSpaceAfter), sizeof(block.remainingSpaceAfter));
    if (!f) {
      throw cta::exception::Exception("VirtualDrive::loadTape: truncated block in " + tapePath.string());
    }
    remainingBytes -= sz + sizeof(block.remainingSpaceAfter);
    blocks.push_back(std::move(block));
  }
  tape.loadBlocks(std::move(blocks));
  return tape;
}

void VirtualDrive::parseMediaTypes() {
  const auto config =
    runtime::loadFromToml<common::simulation::VirtualMediaTypesConfig>(m_layout.mediaTypesFile().string());
  for (const auto& mediaType : config.media_types) {
    m_mediaTypes.emplace(mediaType.name, mediaType);
  }
}

const common::simulation::VirtualMediaTypeConfig& VirtualDrive::infoForVid(const std::string& vid) const {
  const auto path = m_layout.tapeConfigFile(vid);
  const auto config = runtime::loadFromToml<common::simulation::VirtualTapeConfig>(path.string());
  const auto it = m_mediaTypes.find(config.media_type);
  if (it == m_mediaTypes.end()) {
    throw cta::exception::UserError("Unknown media_type '" + config.media_type + "' in " + path.string()
                                    + "; define it in " + m_layout.mediaTypesFile().string());
  }
  return it->second;
}

cta::tape::drive::driveStatus VirtualDrive::getDriveStatus() {
  const bool ready = refreshDevice() == MediaState::Ready;
  // Position is known only after this object has opened the loaded cartridge.
  return {.ready = ready,
          .writeProtection = ready && isWriteProtected(),
          .eod = ready && m_session && isAtEOD(),
          .bot = ready && m_session && isAtBOT(),
          .hasTapeInPlace = ready};
}

std::string VirtualDrive::getSerialNumber() {
  // UHL1/UTL1 labels have a 12-character serial field. Truncating generated drive names would discard
  // their distinguishing suffixes, so use a stable SHA-256 prefix instead. Both identity APIs use this
  // value; 48 bits make collisions unlikely, but do not guarantee uniqueness.
  CryptoPP::SHA256 hash;
  std::string serial;
  CryptoPP::StringSource source(
    m_driveName,
    true,
    new CryptoPP::HashFilter(hash, new CryptoPP::HexEncoder(new CryptoPP::StringSink(serial))));
  return serial.substr(0, 12);
}

cta::tape::drive::LBPInfo VirtualDrive::getLBPInfo() {
  LBPInfo info;
  info.method = 0;
  info.methodLength = 0;
  info.enableLBPforRead = false;
  info.enableLBPforWrite = false;
  return info;
}

cta::tape::SCSI::Structures::RAO::udsLimits VirtualDrive::getLimitUDS() {
  cta::tape::SCSI::Structures::RAO::udsLimits lims;
  lims.maxSize = 30000;
  lims.maxSupported = 30;
  return lims;
}

cta::tape::drive::deviceInfo VirtualDrive::getDeviceInfo() {
  deviceInfo devInfo;
  devInfo.product = "VirtualDrive";
  devInfo.productRevisionLevel = "0.0";
  devInfo.vendor = "CTA";
  devInfo.isPIsupported = false;
  devInfo.serialNumber = getSerialNumber();
  return devInfo;
}

void VirtualDrive::enableCRC32CLogicalBlockProtectionReadOnly() {
  m_lbpToUse = lbpToUse::crc32cReadOnly;
}

void VirtualDrive::enableCRC32CLogicalBlockProtectionReadWrite() {
  m_lbpToUse = lbpToUse::crc32cReadWrite;
}

void VirtualDrive::disableLogicalBlockProtection() {
  m_lbpToUse = lbpToUse::disabled;
}

lbpToUse VirtualDrive::getLbpToUse() {
  return m_lbpToUse;
}

bool VirtualDrive::isWriteProtected() {
  return false;
}

std::vector<endOfWrapPosition> VirtualDrive::getEndOfWrapPositions() {
  return {
    {0, 208310, 0},
    {1, 416271, 0},
    {2, 624562, 0}
  };
}

}  // namespace cta::tape::drive
