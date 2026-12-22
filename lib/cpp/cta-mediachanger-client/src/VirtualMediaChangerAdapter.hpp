/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/dataStructures/DriveInfo.hpp"
#include "mediachanger-client/MediaChangerProxy.hpp"
#include "vtl/VirtualMediaChanger.hpp"

#include <chrono>

namespace cta::mediachanger {

/// @brief Bind the virtual changer to one drive and use the same mount operation for both access modes.
///
/// See lib/cpp/cta-vtl/README.md for why the factories use adapters.
class VirtualMediaChangerAdapter final : public MediaChangerProxy {
public:
  VirtualMediaChangerAdapter(const common::dataStructures::DriveInfo& drive,
                             std::chrono::seconds lockTimeout,
                             bool simulateMountDelay);

  void mountTapeReadOnly(const std::string& vid, const LibrarySlot&) override;
  void mountTapeReadWrite(const std::string& vid, const LibrarySlot&) override;
  void dismountTape(const std::string& vid, const LibrarySlot&) override;

private:
  vtl::VirtualMediaChanger m_changer;
};

}  // namespace cta::mediachanger
