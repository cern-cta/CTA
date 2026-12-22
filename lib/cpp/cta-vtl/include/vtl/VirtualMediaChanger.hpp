/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "vtl/VirtualLibraryLayout.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <random>
#include <string>

namespace cta::vtl {

/// Moves virtual cartridges between slots and drives under baseDir/contents/<logicalLibrary>.
/// A shared lock serializes moves through the library's changer directory.
class VirtualMediaChanger {
public:
  VirtualMediaChanger(std::string driveName,
                      std::string logicalLibrary,
                      std::filesystem::path baseDir,
                      std::chrono::seconds lockTimeout,
                      bool simulateMountDelay = true);

  void mountTape(const std::string& vid);

  /// An empty VID ejects whichever cartridge is in the drive.
  void dismountTape(const std::string& vid);

private:
  std::string m_driveName;
  VirtualLibraryLayout m_layout;
  std::chrono::seconds m_lockTimeout;
  uint32_t m_mountDurationMinMs = 0;
  uint32_t m_mountDurationMaxMs = 0;
  std::mt19937 m_rng {std::random_device {}()};
};

}  // namespace cta::vtl
