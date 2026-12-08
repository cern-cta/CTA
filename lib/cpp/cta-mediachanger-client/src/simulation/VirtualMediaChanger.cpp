/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger-client/simulation/VirtualMediaChanger.hpp"

#include "common/exception/Exception.hpp"
#include "common/exception/UserError.hpp"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <thread>
#include <toml++/toml.hpp>
#include <unistd.h>
#include <utility>

namespace {

// RAII guard for the single-changer robot lock (changer/.lock).
// Lock file is created with O_CREAT|O_EXCL (atomic on POSIX).
// Callers spin-wait with 50 ms backoff up to timeoutMs (default 30 s).
struct ChangerGuard {
  const std::filesystem::path m_lockPath;

  ChangerGuard(std::filesystem::path lockPath, int timeoutMs) : m_lockPath(std::move(lockPath)) {
    constexpr int kRetryMs = 50;
    for (int waited = 0;; waited += kRetryMs) {
      int fd = ::open(m_lockPath.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
      if (fd >= 0) {
        ::close(fd);
        return;
      }
      if (errno != EEXIST) {
        throw cta::exception::Exception("StressMediaChanger: cannot acquire changer lock at " + m_lockPath.string()
                                        + ": " + std::strerror(errno));
      }
      if (waited >= timeoutMs) {
        throw cta::exception::Exception("StressMediaChanger: timeout (" + std::to_string(timeoutMs / 1000)
                                        + " s) waiting for changer lock at " + m_lockPath.string()
                                        + " — another mount/dismount is stuck or a previous run left a stale lock");
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(kRetryMs));
    }
  }

  ~ChangerGuard() noexcept {
    try {
      std::filesystem::remove(m_lockPath);
    } catch (...) {}
  }

  ChangerGuard(const ChangerGuard&) = delete;
  ChangerGuard& operator=(const ChangerGuard&) = delete;
};

}  // namespace

namespace cta::mediachanger {

VirtualMediaChanger::VirtualMediaChanger(std::string driveName,
                                         std::string logicalLibrary,
                                         std::filesystem::path baseDir)
    : m_driveName(std::move(driveName)),
      m_layout(std::move(baseDir), std::move(logicalLibrary)) {
  std::filesystem::create_directories(m_layout.driveDirectory(m_driveName));
  std::filesystem::create_directories(m_layout.changerDirectory());

  const auto confPath = m_layout.configFile();
  if (std::filesystem::exists(confPath)) {
    const auto tbl = toml::parse_file(confPath.string());
    if (auto v = tbl["library"]["changerTimeoutMs"].value<int>()) {
      m_changerTimeoutMs = *v;
    }
    const auto delayNode = tbl["library"]["mountDelayMs"];
    if (delayNode) {
      const auto delay = delayNode.value<int64_t>();
      if (!delay || *delay < 0 || *delay > std::numeric_limits<uint32_t>::max()) {
        throw cta::exception::UserError(confPath.string() + ": mountDelayMs must be an integer in [0, 4294967295]");
      }
      m_mountDelayMs = static_cast<uint32_t>(*delay);
    }
  }
}

void VirtualMediaChanger::mountTapeReadOnly(const std::string& vid, const LibrarySlot& /*slot*/) {
  mountTape(vid);
}

void VirtualMediaChanger::mountTapeReadWrite(const std::string& vid, const LibrarySlot& /*slot*/) {
  mountTape(vid);
}

void VirtualMediaChanger::dismountTape(const std::string& vid, const LibrarySlot& /*slot*/) {
  const ChangerGuard guard(m_layout.changerLock(), m_changerTimeoutMs);
  const auto driveDir = m_layout.driveDirectory(m_driveName);

  std::filesystem::path drivePath;
  if (vid.empty()) {
    // Cleanup without a known VID ejects the single cartridge present in the drive.
    for (const auto& entry : std::filesystem::directory_iterator(driveDir)) {
      if (entry.path().extension() != ".tape") {
        continue;
      }
      if (!drivePath.empty()) {
        // Ambiguous drive contents require recovery rather than choosing an arbitrary cartridge.
        throw cta::exception::Exception("VirtualMediaChanger::dismountTape: multiple .tape files in "
                                        + driveDir.string() + " with an empty vid — cannot tell which to eject");
      }
      drivePath = entry.path();
    }
    if (drivePath.empty()) {
      std::filesystem::remove(m_layout.driveLock(m_driveName));
      return;  // Cleanup also clears an orphaned occupancy marker.
    }
  } else {
    drivePath = m_layout.driveTapePath(m_driveName, vid);
    if (!std::filesystem::exists(drivePath)) {
      if (std::filesystem::exists(m_layout.driveLock(m_driveName))) {
        throw cta::exception::Exception("VirtualMediaChanger::dismountTape: occupied drive does not contain vid=" + vid
                                        + "; retry with an empty VID for cleanup");
      }
      return;
    }
  }

  const auto actualVid = drivePath.stem().string();
  const auto changerTape = m_layout.changerTapePath(actualVid);
  const auto slotPath = m_layout.slotTapePath(actualVid);

  std::filesystem::rename(drivePath, changerTape);  // drives/<drv>/ → changer/
  std::filesystem::rename(changerTape, slotPath);   // changer/ → slots/
  std::filesystem::remove(m_layout.driveLock(m_driveName));
}

void VirtualMediaChanger::mountTape(const std::string& vid) {
  const auto slotPath = m_layout.slotTapePath(vid);
  const auto changerTape = m_layout.changerTapePath(vid);
  const auto drivePath = m_layout.driveTapePath(m_driveName, vid);

  const ChangerGuard guard(m_layout.changerLock(), m_changerTimeoutMs);
  // Match rmcd's cartridge lookup before attempting a move into the destination.
  if (std::filesystem::exists(changerTape)) {
    throw cta::exception::Exception("VirtualMediaChanger::mountTape: volume in use: vid=" + vid
                                    + " location=" + changerTape.string());
  }
  for (const auto& drive : std::filesystem::directory_iterator(m_layout.drivesDirectory())) {
    if (drive.is_directory()) {
      const auto tapePath = m_layout.driveTapePath(drive.path().filename().string(), vid);
      if (std::filesystem::exists(tapePath)) {
        throw cta::exception::Exception("VirtualMediaChanger::mountTape: volume in use: vid=" + vid
                                        + " location=" + tapePath.string());
      }
    }
  }
  if (!std::filesystem::exists(slotPath)) {
    throw cta::exception::Exception("VirtualMediaChanger::mountTape: volume not in library: vid=" + vid);
  }

  const auto driveLock = m_layout.driveLock(m_driveName);
  bool occupied = std::filesystem::exists(driveLock);
  for (const auto& entry : std::filesystem::directory_iterator(m_layout.driveDirectory(m_driveName))) {
    occupied = occupied || entry.path().extension() == ".tape";
  }
  if (occupied) {
    throw cta::exception::Exception(
      "VirtualMediaChanger::mountTape: Medium Destination Element Full: drive=" + m_driveName + " vid=" + vid);
  }

  // This persistent marker represents occupancy, including an interrupted mount.
  // Dismount (also used by the cleaner session) clears it after ejecting the cartridge.
  const int fd = ::open(driveLock.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
  if (fd < 0) {
    throw cta::exception::Exception("VirtualMediaChanger::mountTape: cannot create drive occupancy marker at "
                                    + driveLock.string() + ": " + std::strerror(errno));
  }
  ::close(fd);
  std::filesystem::rename(slotPath, changerTape);  // slots/ → changer/
  // The robot remains occupied while transporting the cartridge.
  if (m_mountDelayMs > 0) {
    std::uniform_int_distribution<uint64_t> delay(m_mountDelayMs, 2ULL * m_mountDelayMs);
    std::this_thread::sleep_for(std::chrono::milliseconds(delay(m_rng)));
  }
  std::filesystem::rename(changerTape, drivePath);  // changer/ → drives/<drv>/
}

}  // namespace cta::mediachanger
