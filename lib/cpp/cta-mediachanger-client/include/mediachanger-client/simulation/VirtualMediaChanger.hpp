/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/simulation/VirtualLibraryLayout.hpp"
#include "mediachanger-client/MediaChangerProxy.hpp"

#include <cstdint>
#include <filesystem>
#include <random>

namespace cta::mediachanger {

/// Moves virtual cartridges between slots and drives under baseDir/contents/<logicalLibrary>.
/// A shared lock serializes moves through the library's changer directory.
class VirtualMediaChanger : public MediaChangerProxy {
public:
  VirtualMediaChanger(std::string driveName,
                      std::string logicalLibrary,
                      std::filesystem::path baseDir,
                      bool simulateMountDelay = true);

  void mountTapeReadOnly(const std::string& vid, const LibrarySlot& slot) override;
  void mountTapeReadWrite(const std::string& vid, const LibrarySlot& slot) override;
  /// An empty VID ejects whichever cartridge is in the drive.
  void dismountTape(const std::string& vid, const LibrarySlot& slot) override;

private:
  void mountTape(const std::string& vid);

  std::string m_driveName;
  common::simulation::VirtualLibraryLayout m_layout;
  uint32_t m_changerTimeoutMs = 30'000;
  uint32_t m_mountDurationMinMs = 0;
  uint32_t m_mountDurationMaxMs = 0;
  std::mt19937 m_rng {std::random_device {}()};
};

}  // namespace cta::mediachanger
