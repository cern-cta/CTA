/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "vtl/VirtualDrive.hpp"

#include "VirtualTapeLookup.hpp"
#include "common/exception/Exception.hpp"
#include "common/exception/UserError.hpp"
#include "runtime/config/ConfigLoader.hpp"

#include <cryptopp/filters.h>
#include <cryptopp/hex.h>
#include <cryptopp/sha.h>
#include <string_view>
#include <thread>
#include <utility>

namespace cta::vtl {

VirtualDrive::VirtualDrive(std::string driveName, std::string logicalLibraryName, std::filesystem::path baseDir)
    : m_driveName(std::move(driveName)),
      m_layout(std::move(baseDir), std::move(logicalLibraryName)) {
  parseMediaTypes();
}

CartridgeState VirtualDrive::cartridgeState() const {
  if (!findMountedTape(m_layout.driveDirectory(m_driveName)).empty()) {
    return std::filesystem::exists(m_layout.driveLoadedPath(m_driveName)) ? CartridgeState::Loaded :
                                                                            CartridgeState::Unloaded;
  }
  // A cartridge in transit has not reached the drive directory yet.
  if (std::filesystem::exists(m_layout.driveMountingPath(m_driveName))
      || std::filesystem::exists(m_layout.driveLoadedPath(m_driveName))) {
    return CartridgeState::Unloaded;
  }
  return CartridgeState::Empty;
}

void VirtualDrive::openTape() {
  const auto tapeFile = findMountedTape(m_layout.driveDirectory(m_driveName));
  if (tapeFile.empty() || !std::filesystem::exists(m_layout.driveLoadedPath(m_driveName))) {
    throw CartridgeNotReady("No virtual tape loaded in drive " + m_driveName);
  }

  // Cleanup may request readiness again; do not discard unsaved blocks.
  if (m_session) {
    if (m_session->m_persistence.path() != tapeFile) {
      throw CartridgeNotReady("Virtual drive " + m_driveName
                              + " has a different cartridge open: " + m_session->m_persistence.path().string());
    }
    return;
  }

  const auto& info = infoForVid(tapeFile.stem().string());
  // Publish a complete session only after metadata and cartridge contents have been read successfully.
  m_session.emplace(tapeFile, info);
}

VirtualDrive::VirtualTapeSession& VirtualDrive::session() {
  if (!m_session) {
    throw CartridgeNotReady("No virtual tape session open in drive " + m_driveName + "; call openTape first");
  }
  return *m_session;
}

void VirtualDrive::unloadTape() {
  if (m_session) {
    m_session->m_persistence.save(m_session->m_tape);
  }
  // Retain the session if saving or publishing the unloaded state fails, so cleanup can retry.
  std::filesystem::remove(m_layout.driveLoadedPath(m_driveName));
  m_session.reset();
}

void VirtualDrive::flush(void) {
  auto& current = session();
  if (current.m_simulation.save_tape_on_flush) {
    current.m_persistence.save(current.m_tape);
  }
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
  const auto position = current.m_tape.position();
  current.m_tape.writeBlock(data, count);
  current.m_persistence.invalidateOnOverwrite(position);
  current.m_transfers.written += count;
}

void VirtualDrive::writeFileMarks(size_t count) {
  auto& current = session();
  const auto position = current.m_tape.position();
  current.m_tape.writeFileMarks(count);
  if (count > 0) {
    current.m_persistence.invalidateOnOverwrite(position);
  }
}

ssize_t VirtualDrive::readBlock(void* data, size_t count) {
  auto& current = session();
  const ssize_t read = current.m_tape.readBlock(data, count);
  if (read > 0) {
    current.m_transfers.read += static_cast<uint64_t>(read);
  }
  return read;
}

void VirtualDrive::readExactBlock(void* data, size_t count, const std::string& ctx) {
  auto& current = session();
  current.m_tape.readExactBlock(data, count, ctx);
  current.m_transfers.read += count;
  if (isFileHeader({static_cast<const char*>(data), count})) {
    throttle(current.m_simulation.max_read_rate_hz, current.m_lastReadTime);
  }
}

void VirtualDrive::parseMediaTypes() {
  const auto config = runtime::loadFromToml<VirtualMediaTypesConfig>(m_layout.mediaTypesFile().string());
  for (const auto& mediaType : config.media_types) {
    m_mediaTypes.emplace(mediaType.name, mediaType);
  }
}

const VirtualMediaTypeConfig& VirtualDrive::infoForVid(const std::string& vid) const {
  const auto path = m_layout.tapeConfigFile(vid);
  const auto config = runtime::loadFromToml<VirtualTapeConfig>(path.string());
  const auto it = m_mediaTypes.find(config.media_type);
  if (it == m_mediaTypes.end()) {
    throw cta::exception::UserError("Unknown media_type '" + config.media_type + "' in " + path.string()
                                    + "; define it in " + m_layout.mediaTypesFile().string());
  }
  return it->second;
}

std::string VirtualDrive::getSerialNumber() const {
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

}  // namespace cta::vtl
