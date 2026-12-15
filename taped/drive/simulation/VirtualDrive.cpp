/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "VirtualDrive.hpp"

#include "common/exception/Exception.hpp"
#include "common/exception/UserError.hpp"
#include "common/simulation/VirtualTapeLookup.hpp"
#include "runtime/config/ConfigLoader.hpp"

#include <cstring>
#include <fstream>
#include <limits>
#include <thread>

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
      m_layout(std::move(baseDir), std::move(logicalLibraryName)),
      m_tape(std::numeric_limits<uint64_t>::max()) {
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
  if (!m_currentTapePath.empty()) {
    return;
  }

  const std::string vid = tapeFile.stem().string();

  // Resolve the stationary cartridge metadata against the shared media types.
  const auto& info = infoForVid(vid);

  m_tape.setCapacity(info.capacity_bytes);
  m_simulationConfig = info.simulation;

  loadTape(tapeFile);
  m_currentTapePath = tapeFile;
  m_tape.resetPosition();

  // A real drive's log-page counters cover the current mount only; reset them with the cartridge.
  m_mountBytesWritten = 0;
  m_mountBytesRead = 0;
  // Reset the throttle clocks too: the gap the tape change leaves is not queue wait, and mirroring
  // it would make the first file of every cartridge pay the mount delay a second time.
  m_lastWriteBlockTime = {};
  m_lastReadBlockTime = {};
}

void VirtualDrive::unloadTape() {
  if (!m_currentTapePath.empty()) {
    saveTape();
  }
  // Publish unloading only after the cartridge contents have been saved successfully.
  std::filesystem::remove(m_layout.driveLoadedPath(m_driveName));
  m_currentTapePath.clear();
}

void VirtualDrive::flush(void) {
  if (m_simulationConfig.persist_on_flush && !m_currentTapePath.empty()) {
    saveTape();
  }
}

bool VirtualDrive::isFileHeader(const void* data, size_t count) {
  return count >= 4 && std::memcmp(data, "HDR1", 4) == 0;
}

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
  // One throttle per file: HDR1 is the first block the writer emits for a file.
  if (isFileHeader(data, count)) {
    throttle(m_simulationConfig.max_write_rate_hz, m_lastWriteBlockTime);
  }
  m_tape.writeBlock(data, count);
  m_mountBytesWritten += count;
}

ssize_t VirtualDrive::readBlock(void* data, size_t count) {
  const ssize_t read = m_tape.readBlock(data, count);
  if (read > 0) {
    m_mountBytesRead += static_cast<uint64_t>(read);
  }
  return read;
}

void VirtualDrive::readExactBlock(void* data, size_t count, const std::string& ctx) {
  m_tape.readExactBlock(data, count, ctx);
  m_mountBytesRead += count;
  // One throttle per file, as on the write side. The content is only known once read, so the
  // sleep follows the header instead of preceding it, which makes no difference to the rate.
  if (isFileHeader(data, count)) {
    throttle(m_simulationConfig.max_read_rate_hz, m_lastReadBlockTime);
  }
}

void VirtualDrive::saveTape() const {
  const auto tmpPath = std::filesystem::path(m_currentTapePath.string() + ".tmp");

  {
    std::ofstream f(tmpPath, std::ios::binary | std::ios::trunc);
    if (!f) {
      throw cta::exception::Exception("VirtualDrive::saveTape: cannot open " + tmpPath.string() + " for writing");
    }

    const auto write32 = [&](uint32_t v) { f.write(reinterpret_cast<const char*>(&v), sizeof(v)); };
    const auto write64 = [&](uint64_t v) { f.write(reinterpret_cast<const char*>(&v), sizeof(v)); };

    write32(k_magic);
    write32(k_version);

    for (const auto& block : m_tape.blocks()) {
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
      throw cta::exception::Exception("VirtualDrive::saveTape: I/O error writing " + tmpPath.string()
                                      + " (disk full? check shared volume space)");
    }
  }

  std::filesystem::rename(tmpPath, m_currentTapePath);
}

void VirtualDrive::loadTape(const std::filesystem::path& tapePath) {
  if (std::filesystem::file_size(tapePath) == 0) {
    // Empty files represent blank tapes awaiting explicit labeling.
    m_tape.loadBlocks({});
    return;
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
  while (f.peek() != std::char_traits<char>::eof()) {
    InMemoryTape::Block block;
    uint64_t sz = 0;
    f.read(reinterpret_cast<char*>(&sz), sizeof(sz));
    if (!f) {
      throw cta::exception::Exception("VirtualDrive::loadTape: truncated block size in " + tapePath.string());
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
    blocks.push_back(std::move(block));
  }
  m_tape.loadBlocks(std::move(blocks));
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
  // Position flags are meaningful only while the cartridge is loaded.
  return {.ready = ready,
          .writeProtection = ready && isWriteProtected(),
          .eod = ready && isAtEOD(),
          .bot = ready && isAtBOT(),
          .hasTapeInPlace = ready};
}

std::string VirtualDrive::getSerialNumber() {
  return "VTL-" + m_driveName;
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
  // UTL1::verifyCommon() checks serialNumber against the value written at archive
  // time, so it must be non-empty.  Capped at 12 chars to fit UHL1/UTL1 field
  // width without silent truncation.
  deviceInfo devInfo;
  devInfo.product = "VirtualDrive";
  devInfo.productRevisionLevel = "0.0";
  devInfo.vendor = "CTA";
  devInfo.isPIsupported = false;
  devInfo.serialNumber = m_driveName.substr(0, 12);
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
