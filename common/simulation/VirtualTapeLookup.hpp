/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/exception/Exception.hpp"

#include <filesystem>

namespace cta::common::simulation {

/// Return the single .tape path, or an empty path when the drive directory contains no cartridge.
/// Throws on missing/inaccessible directories or multiple cartridges; callers own any required locking.
inline std::filesystem::path findMountedTape(const std::filesystem::path& driveDirectory) {
  std::filesystem::path tapePath;
  for (const auto& entry : std::filesystem::directory_iterator(driveDirectory)) {
    if (entry.path().extension() != ".tape") {
      continue;
    }
    if (!tapePath.empty()) {
      throw cta::exception::Exception("Multiple .tape files in " + driveDirectory.string()
                                      + " — only one tape can be mounted at a time");
    }
    tapePath = entry.path();
  }
  return tapePath;
}

}  // namespace cta::common::simulation
