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
#include <fcntl.h>
#include <fstream>
#include <functional>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <utility>

namespace cta::vtl {

// Binary format for .tape files:
//
//   [uint32_t magic   ]  -- k_magic, sanity check
//   [uint32_t version ]  -- k_version
//   for each block:
//     [uint64_t dataSize           ]  -- 0 for a file mark, >0 for a data block
//     [char     data[dataSize]     ]  -- absent for file marks
//
// The format is little-endian on all platforms where CTA runs (x86-64).
// An empty file (size 0) means a blank tape.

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
  // A reserved drive can be waiting for a cartridge in transit.
  if (std::filesystem::exists(m_layout.driveReservedPath(m_driveName))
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
    if (m_session->m_path != tapeFile) {
      throw CartridgeNotReady("Virtual drive " + m_driveName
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
    throw CartridgeNotReady("No virtual tape session open in drive " + m_driveName + "; call openTape first");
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

std::string VirtualDrive::extractFileIdFromHDR1(std::string_view block) {
  // HDR1 layout (ECMA/ANSI label): "HDR1", then a 17 byte file identifier that holds the archive
  // file id, hex encoded and right padded with spaces (see taped/file/Structures.hpp). Parsed by
  // byte offset, so this library needs no dependency on the taped label structures.
  constexpr size_t kFileIdOffset = 4;
  constexpr size_t kFileIdLen = 17;
  if (!block.starts_with("HDR1") || block.size() < kFileIdOffset + kFileIdLen) {
    return {};
  }
  std::string fileId(block.substr(kFileIdOffset, kFileIdLen));
  const auto lastNonSpace = fileId.find_last_not_of(' ');
  if (lastNonSpace == std::string::npos) {
    return {};
  }
  fileId.erase(lastNonSpace + 1);
  // A data file id is the archive file id in upper case hex (taped/file/FileWriter.cpp).
  // Anything else is a label artifact, such as the fixed "PRELABEL" id that cta-tape-label
  // writes, and must never become a fault candidate: a fault there fails the label command.
  if (fileId.find_first_not_of("0123456789ABCDEF") != std::string::npos) {
    return {};
  }
  return fileId;
}

bool VirtualDrive::tryClaimFaultOnce(const char* kind, const std::string& fileId) const {
  const auto markersDir = m_layout.faultMarkersDirectory(kind);
  std::error_code ec;
  std::filesystem::create_directories(markersDir, ec);  // a lost creation race is harmless
  // O_CREAT|O_EXCL is atomic on POSIX: exactly one claimer succeeds, across every drive and
  // every taped pod that mounts this volume. The marker is never removed. It records that the
  // file spent its one fault, which must hold for the whole lifetime of the file.
  const int fd = ::open((markersDir / fileId).c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
  if (fd >= 0) {
    ::close(fd);
    return true;
  }
  return false;
}

void VirtualDrive::maybeInjectFault(std::string_view block, double rate, const char* kind) const {
  if (rate <= 0.0) {
    return;
  }
  const std::string fileId = extractFileIdFromHDR1(block);
  if (fileId.empty()) {
    return;
  }
  // The hash makes eligibility a fixed property of the file, never re-rolled per attempt or per
  // drive. Only the marker varies across attempts. Together they inject at most one fault per
  // file, however many drives or retries the file passes through, so the injection alone can
  // never exhaust a retry budget. The marker is only visible to drives that mount this volume.
  // The failure test therefore runs every drive of a tape pool on one library volume.
  constexpr uint64_t kHashSpan = 1'000'000;
  const uint64_t h = std::hash<std::string> {}(fileId);
  if (static_cast<double>(h % kHashSpan) >= rate * static_cast<double>(kHashSpan)) {
    return;
  }
  if (!tryClaimFaultOnce(kind, fileId)) {
    return;
  }
  throw InjectedTransferFault(std::string("VirtualDrive: injected ") + kind + " fault for file id " + fileId);
}

void VirtualDrive::writeBlock(const void* data, size_t count) {
  auto& current = session();
  const std::string_view block {static_cast<const char*>(data), count};
  // One throttle per file: HDR1 is the first block the writer emits for a file.
  if (isFileHeader(block)) {
    throttle(current.m_simulation.max_write_rate_hz, current.m_lastWriteTime);
    // Checked before the tape commits anything of this file. An injected fault leaves no
    // partial trace, the same as a real I/O error at the start of a file.
    maybeInjectFault(block, current.m_simulation.transfer_failure_rate, "write");
  }
  current.m_tape.writeBlock(data, count);
  current.m_dirty = true;
  current.m_transfers.written += count;
}

void VirtualDrive::writeFileMarks(size_t count) {
  auto& current = session();
  current.m_tape.writeFileMarks(count);
  if (count > 0) {
    current.m_dirty = true;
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
  const std::string_view block {static_cast<const char*>(data), count};
  if (isFileHeader(block)) {
    throttle(current.m_simulation.max_read_rate_hz, current.m_lastReadTime);
    maybeInjectFault(block, current.m_simulation.retrieve_failure_rate, "read");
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
    }

    f.close();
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
  uint64_t payloadBytes = 0;
  auto remainingBytes = fileSize - sizeof(magic) - sizeof(version);
  while (remainingBytes > 0) {
    if (remainingBytes < sizeof(uint64_t)) {
      throw cta::exception::Exception("VirtualDrive::loadTape: truncated block in " + tapePath.string());
    }
    InMemoryTape::Block block;
    uint64_t sz = 0;
    f.read(reinterpret_cast<char*>(&sz), sizeof(sz));
    if (!f) {
      throw cta::exception::Exception("VirtualDrive::loadTape: truncated block size in " + tapePath.string());
    }
    remainingBytes -= sizeof(sz);
    if (sz > remainingBytes) {
      throw cta::exception::Exception("VirtualDrive::loadTape: block size exceeds remaining data in "
                                      + tapePath.string());
    }
    remainingBytes -= sz;
    payloadBytes += sz;
    if (payloadBytes > capacity) {
      // Count the full payload for the diagnostic without loading more data.
      f.seekg(static_cast<std::streamoff>(sz), std::ios::cur);
      continue;
    }
    if (sz > 0) {
      block.data.resize(sz);
      f.read(block.data.data(), static_cast<std::streamsize>(sz));
      if (!f) {
        throw cta::exception::Exception("VirtualDrive::loadTape: truncated block in " + tapePath.string());
      }
    }
    block.remainingSpaceAfter = capacity - payloadBytes;
    blocks.push_back(std::move(block));
  }
  if (payloadBytes > capacity) {
    throw cta::exception::UserError(
      "VirtualDrive::loadTape: " + tapePath.string() + " contains " + std::to_string(payloadBytes)
      + " bytes, exceeding the configured capacity of " + std::to_string(capacity)
      + " bytes. Increase capacity_bytes for this media type to at least " + std::to_string(payloadBytes) + ".");
  }
  tape.loadBlocks(std::move(blocks));
  return tape;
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
