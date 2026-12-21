/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "VirtualMediaChangerAdapter.hpp"

namespace cta::mediachanger {

VirtualMediaChangerAdapter::VirtualMediaChangerAdapter(const common::dataStructures::DriveInfo& drive,
                                                       bool simulateMountDelay)
    : m_changer(drive.driveName, drive.logicalLibrary, drive.virtualBaseDirectory(), simulateMountDelay) {}

void VirtualMediaChangerAdapter::mountTapeReadOnly(const std::string& vid, const LibrarySlot&) {
  m_changer.mountTape(vid);
}

void VirtualMediaChangerAdapter::mountTapeReadWrite(const std::string& vid, const LibrarySlot&) {
  m_changer.mountTape(vid);
}

void VirtualMediaChangerAdapter::dismountTape(const std::string& vid, const LibrarySlot&) {
  m_changer.dismountTape(vid);
}

}  // namespace cta::mediachanger
