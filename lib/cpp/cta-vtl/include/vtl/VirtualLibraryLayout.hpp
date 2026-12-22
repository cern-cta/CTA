/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <filesystem>
#include <string>
#include <utility>

namespace cta::vtl {

/// Paths shared by virtual drives and media changers; constructing a layout performs no filesystem I/O.
/// Library names, drive names and VIDs are expected to be single path components.
class VirtualLibraryLayout {
public:
  VirtualLibraryLayout(std::filesystem::path baseDir, std::string logicalLibrary)
      : m_baseDir(std::move(baseDir)),
        m_logicalLibrary(std::move(logicalLibrary)) {}

  std::filesystem::path configFile() const { return m_baseDir / "config" / m_logicalLibrary / "library.toml"; }

  std::filesystem::path mediaTypesFile() const { return m_baseDir / "config" / "media-types.toml"; }

  std::filesystem::path tapeConfigFile(const std::string& vid) const {
    return m_baseDir / "config" / m_logicalLibrary / "tapes" / (vid + ".toml");
  }

  std::filesystem::path slotsDirectory() const { return contentsDirectory() / "slots"; }

  std::filesystem::path changerDirectory() const { return contentsDirectory() / "changer"; }

  std::filesystem::path changerLockPath() const { return changerDirectory() / ".lock"; }

  std::filesystem::path drivesDirectory() const { return contentsDirectory() / "drives"; }

  std::filesystem::path driveReservedPath(const std::string& driveName) const {
    return driveDirectory(driveName) / ".reserved";
  }

  // Cartridge location and mechanism state are independent; only a loaded drive has this marker.
  std::filesystem::path driveLoadedPath(const std::string& driveName) const {
    return driveDirectory(driveName) / ".loaded";
  }

  std::filesystem::path driveDirectory(const std::string& driveName) const { return drivesDirectory() / driveName; }

  std::filesystem::path slotTapePath(const std::string& vid) const { return slotsDirectory() / (vid + ".tape"); }

  /// Spent fault markers of the failure injection, one file per archive file id.
  /// Deliberately outside contentsDirectory(): the at-most-once guarantee must cover every
  /// logical library that shares this volume, not one library's contents.
  std::filesystem::path faultMarkersDirectory(const std::string& kind) const { return m_baseDir / "faults" / kind; }

  std::filesystem::path changerTapePath(const std::string& vid) const { return changerDirectory() / (vid + ".tape"); }

  std::filesystem::path driveTapePath(const std::string& driveName, const std::string& vid) const {
    return driveDirectory(driveName) / (vid + ".tape");
  }

private:
  std::filesystem::path contentsDirectory() const { return m_baseDir / "contents" / m_logicalLibrary; }

  std::filesystem::path m_baseDir;
  std::string m_logicalLibrary;
};

}  // namespace cta::vtl
