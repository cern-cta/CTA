/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger-client/simulation/VirtualMediaChanger.hpp"

#include "common/exception/Exception.hpp"
#include "common/simulation/VirtualLibraryConfig.hpp"
#include "common/simulation/VirtualTapeLookup.hpp"
#include "runtime/config/ConfigLoader.hpp"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <thread>
#include <unistd.h>
#include <utility>

namespace {

// Creates an empty marker file without taking ownership of its lifetime. Returns zero or the creation errno.
// O_CREAT | O_EXCL atomically creates the file only if absent, returning EEXIST if it already exists.
// O_WRONLY opens it for writing; no data is written, and the descriptor is closed immediately.
int createMarkerFile(const std::filesystem::path& path) {
  const int fd = ::open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0644);
  if (fd < 0) {
    return errno;
  }
  ::close(fd);
  return 0;
}

// RAII guard for the single-changer robot lock (changer/.lock).
// Callers spin-wait with 50 ms backoff up to timeoutMs (default 30 s).
struct ChangerGuard {
  const std::filesystem::path m_lockPath;

  ChangerGuard(std::filesystem::path lockPath, uint32_t timeoutMs) : m_lockPath(std::move(lockPath)) {
    constexpr int kRetryMs = 50;
    for (uint64_t waited = 0;; waited += kRetryMs) {
      const int error = createMarkerFile(m_lockPath);
      if (error == 0) {
        return;
      }
      if (error != EEXIST) {
        throw cta::exception::Exception("VirtualMediaChanger: cannot acquire changer lock at " + m_lockPath.string()
                                        + ": " + std::strerror(error));
      }
      if (waited >= timeoutMs) {
        throw cta::exception::Exception("VirtualMediaChanger: timeout (" + std::to_string(timeoutMs / 1000)
                                        + " s) waiting for changer lock at " + m_lockPath.string()
                                        + "; another mount/dismount is stuck or a previous run left a stale lock");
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
                                         std::filesystem::path baseDir,
                                         bool simulateMountDelay)
    : m_driveName(std::move(driveName)),
      m_layout(std::move(baseDir), std::move(logicalLibrary)) {
  const auto config =
    runtime::loadFromToml<common::simulation::VirtualLibraryFileConfig>(m_layout.configFile().string());
  m_changerTimeoutMs = config.library.changer_timeout_ms;
  if (simulateMountDelay) {
    m_mountDurationMinMs = config.library.mount_duration_min_ms;
    m_mountDurationMaxMs = config.library.mount_duration_max_ms;
  }

  std::filesystem::create_directories(m_layout.driveDirectory(m_driveName));
  std::filesystem::create_directories(m_layout.changerDirectory());
}

void VirtualMediaChanger::mountTapeReadOnly(const std::string& vid, const LibrarySlot& /*slot*/) {
  mountTape(vid);
}

void VirtualMediaChanger::mountTapeReadWrite(const std::string& vid, const LibrarySlot& /*slot*/) {
  mountTape(vid);
}

void VirtualMediaChanger::dismountTape(const std::string& vid, const LibrarySlot& /*slot*/) {
  const ChangerGuard guard(m_layout.changerLockPath(), m_changerTimeoutMs);

  std::filesystem::path drivePath;
  if (vid.empty()) {
    // Cleanup without a known VID ejects the single cartridge present in the drive.
    drivePath = common::simulation::findMountedTape(m_layout.driveDirectory(m_driveName));
    if (drivePath.empty()) {
      std::filesystem::remove(m_layout.driveLoadedPath(m_driveName));
      std::filesystem::remove(m_layout.driveLockPath(m_driveName));
      return;  // Cleanup also clears orphaned drive markers.
    }
  } else {
    drivePath = m_layout.driveTapePath(m_driveName, vid);
    if (!std::filesystem::exists(drivePath)) {
      if (std::filesystem::exists(m_layout.driveLockPath(m_driveName))) {
        throw cta::exception::Exception("VirtualMediaChanger::dismountTape: occupied drive does not contain vid=" + vid
                                        + "; retry with an empty VID for cleanup");
      }
      return;
    }
  }

  const auto actualVid = drivePath.stem().string();
  const auto changerTape = m_layout.changerTapePath(actualVid);
  const auto slotPath = m_layout.slotTapePath(actualVid);

  std::filesystem::remove(m_layout.driveLoadedPath(m_driveName));
  std::filesystem::rename(drivePath, changerTape);  // drives/<drv>/ → changer/
  std::filesystem::rename(changerTape, slotPath);   // changer/ → slots/
  std::filesystem::remove(m_layout.driveLockPath(m_driveName));
}

void VirtualMediaChanger::mountTape(const std::string& vid) {
  const auto slotPath = m_layout.slotTapePath(vid);
  const auto changerTape = m_layout.changerTapePath(vid);
  const auto drivePath = m_layout.driveTapePath(m_driveName, vid);

  const ChangerGuard guard(m_layout.changerLockPath(), m_changerTimeoutMs);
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

  const auto driveLockPath = m_layout.driveLockPath(m_driveName);
  bool occupied = std::filesystem::exists(driveLockPath);
  for (const auto& entry : std::filesystem::directory_iterator(m_layout.driveDirectory(m_driveName))) {
    occupied = occupied || entry.path().extension() == ".tape";
  }
  if (occupied) {
    throw cta::exception::Exception(
      "VirtualMediaChanger::mountTape: Medium Destination Element Full: drive=" + m_driveName + " vid=" + vid);
  }

  // This persistent marker represents occupancy, including an interrupted mount.
  // Dismount (also used by the cleaner session) clears it after ejecting the cartridge.
  if (const int error = createMarkerFile(driveLockPath); error != 0) {
    throw cta::exception::Exception("VirtualMediaChanger::mountTape: cannot create drive occupancy marker at "
                                    + driveLockPath.string() + ": " + std::strerror(error));
  }
  std::filesystem::remove(m_layout.driveLoadedPath(m_driveName));
  std::filesystem::rename(slotPath, changerTape);  // slots/ → changer/
  // The robot remains occupied while transporting the cartridge.
  if (m_mountDurationMaxMs > 0) {
    std::uniform_int_distribution<uint32_t> delay(m_mountDurationMinMs, m_mountDurationMaxMs);
    std::this_thread::sleep_for(std::chrono::milliseconds(delay(m_rng)));
  }
  std::filesystem::rename(changerTape, drivePath);  // changer/ → drives/<drv>/
  const auto loadedPath = m_layout.driveLoadedPath(m_driveName);
  if (const int error = createMarkerFile(loadedPath); error != 0) {
    throw cta::exception::Exception("VirtualMediaChanger::mountTape: cannot create loaded marker at "
                                    + loadedPath.string() + ": " + std::strerror(error));
  }
}

}  // namespace cta::mediachanger
