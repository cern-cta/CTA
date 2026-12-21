/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger-client/MediaChangerFactory.hpp"

#include "mediachanger-client/DmcProxy.hpp"
#include "mediachanger-client/LibrarySlotParser.hpp"
#include "mediachanger-client/RmcProxy.hpp"
#include "vtl/VirtualMediaChanger.hpp"

namespace cta::mediachanger {

namespace {

// A virtual changer is bound to its drive at construction and uses the same mount for both access modes.
class VirtualMediaChangerProxy final : public MediaChangerProxy {
public:
  VirtualMediaChangerProxy(const common::dataStructures::DriveInfo& drive, bool simulateMountDelay)
      : m_changer(drive.driveName, drive.logicalLibrary, drive.virtualBaseDirectory(), simulateMountDelay) {}

  void mountTapeReadOnly(const std::string& vid, const LibrarySlot&) override { m_changer.mountTape(vid); }

  void mountTapeReadWrite(const std::string& vid, const LibrarySlot&) override { m_changer.mountTape(vid); }

  void dismountTape(const std::string& vid, const LibrarySlot&) override { m_changer.dismountTape(vid); }

private:
  vtl::VirtualMediaChanger m_changer;
};

}  // namespace

std::unique_ptr<MediaChangerProxy> createMediaChanger(const common::dataStructures::DriveInfo& driveInfo,
                                                      const std::string& rmcHost,
                                                      uint16_t rmcPort,
                                                      uint32_t netTimeout,
                                                      uint32_t maxRqstAttempts,
                                                      log::Logger& log,
                                                      bool simulateMountDelay) {
  if (driveInfo.isVirtual()) {
    return std::make_unique<VirtualMediaChangerProxy>(driveInfo, simulateMountDelay);
  }
  if (LibrarySlotParser::parse(driveInfo.rawLibrarySlot).isDummy()) {
    return std::make_unique<DmcProxy>(log);
  }
  return std::make_unique<RmcProxy>(rmcHost, rmcPort, netTimeout, maxRqstAttempts);
}

}  // namespace cta::mediachanger
