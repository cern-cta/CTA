/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/dataStructures/DriveInfo.hpp"
#include "mediachanger-client/MediaChangerProxy.hpp"
#include "vtl/VirtualMediaChanger.hpp"

namespace cta::mediachanger {

/// The virtual changer is bound to a drive at construction and mounts both access modes identically.
class VirtualMediaChangerAdapter final : public MediaChangerProxy {
public:
  VirtualMediaChangerAdapter(const common::dataStructures::DriveInfo& drive, bool simulateMountDelay);

  void mountTapeReadOnly(const std::string& vid, const LibrarySlot&) override;
  void mountTapeReadWrite(const std::string& vid, const LibrarySlot&) override;
  void dismountTape(const std::string& vid, const LibrarySlot&) override;

private:
  vtl::VirtualMediaChanger m_changer;
};

}  // namespace cta::mediachanger
