/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger-client/simulation/VirtualMediaChanger.hpp"

#include "common/exception/Exception.hpp"

#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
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

  ChangerGuard(const std::filesystem::path& changerDir, int timeoutMs) : m_lockPath(changerDir / ".lock") {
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
      m_logicalLibrary(std::move(logicalLibrary)),
      m_baseDir(std::move(baseDir)) {
  const auto contentsBase = m_baseDir / "contents" / m_logicalLibrary;
  std::filesystem::create_directories(contentsBase / "drives" / m_driveName);
  std::filesystem::create_directories(contentsBase / "changer");

  const auto confPath = m_baseDir / "config" / m_logicalLibrary / "library.toml";
  if (std::filesystem::exists(confPath)) {
    const auto tbl = toml::parse_file(confPath.string());
    if (auto v = tbl["library"]["changerTimeoutMs"].value<int>()) {
      m_changerTimeoutMs = *v;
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
  const auto contentsBase = m_baseDir / "contents" / m_logicalLibrary;
  const auto driveDir = contentsBase / "drives" / m_driveName;
  const auto changerDir = contentsBase / "changer";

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
      return;  // nothing in the drive to eject
    }
  } else {
    drivePath = driveDir / (vid + ".tape");
    if (!std::filesystem::exists(drivePath)) {
      return;
    }
  }

  const auto actualVid = drivePath.stem().string();
  const auto changerTape = changerDir / (actualVid + ".tape");
  const auto slotPath = contentsBase / "slots" / (actualVid + ".tape");

  const ChangerGuard guard(changerDir, m_changerTimeoutMs);
  std::filesystem::rename(drivePath, changerTape);  // drives/<drv>/ → changer/
  std::filesystem::rename(changerTape, slotPath);   // changer/ → slots/
}

void VirtualMediaChanger::mountTape(const std::string& vid) {
  const auto contentsBase = m_baseDir / "contents" / m_logicalLibrary;
  const auto slotPath = contentsBase / "slots" / (vid + ".tape");
  const auto changerDir = contentsBase / "changer";
  const auto changerTape = changerDir / (vid + ".tape");
  const auto drivePath = contentsBase / "drives" / m_driveName / (vid + ".tape");

  const ChangerGuard guard(changerDir, m_changerTimeoutMs);
  if (!std::filesystem::exists(slotPath)) {
    throw cta::exception::Exception("Virtual tape is not in its slot: " + slotPath.string());
  }
  std::filesystem::rename(slotPath, changerTape);   // slots/  → changer/
  std::filesystem::rename(changerTape, drivePath);  // changer/ → drives/<drv>/
}

}  // namespace cta::mediachanger
