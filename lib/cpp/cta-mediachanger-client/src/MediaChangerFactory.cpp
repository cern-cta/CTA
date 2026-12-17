/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger-client/MediaChangerFactory.hpp"

#include "mediachanger-client/DmcProxy.hpp"
#include "mediachanger-client/LibrarySlotParser.hpp"
#include "mediachanger-client/RmcProxy.hpp"
#include "mediachanger-client/simulation/VirtualMediaChanger.hpp"

namespace cta::mediachanger {

std::unique_ptr<MediaChangerProxy> createMediaChanger(const common::dataStructures::DriveInfo& driveInfo,
                                                      const std::string& rmcHost,
                                                      uint16_t rmcPort,
                                                      uint32_t netTimeout,
                                                      uint32_t maxRqstAttempts,
                                                      log::Logger& log,
                                                      bool simulateMountDelay) {
  if (driveInfo.isVirtual()) {
    return std::make_unique<VirtualMediaChanger>(driveInfo.driveName,
                                                 driveInfo.logicalLibrary,
                                                 driveInfo.virtualBaseDirectory(),
                                                 simulateMountDelay);
  }
  if (LibrarySlotParser::parse(driveInfo.rawLibrarySlot).isDummy()) {
    return std::make_unique<DmcProxy>(log);
  }
  return std::make_unique<RmcProxy>(rmcHost, rmcPort, netTimeout, maxRqstAttempts);
}

}  // namespace cta::mediachanger
