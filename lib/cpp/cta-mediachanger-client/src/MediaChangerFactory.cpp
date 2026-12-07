/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger-client/MediaChangerFactory.hpp"

#include "mediachanger-client/DmcProxy.hpp"
#include "mediachanger-client/LibrarySlotParser.hpp"
#include "mediachanger-client/RmcProxy.hpp"
#include "mediachanger-client/simulation/VirtualMediaChanger.hpp"

#include <string_view>

namespace cta::mediachanger {

std::unique_ptr<MediaChangerProxy> createMediaChanger(const common::dataStructures::DriveInfo& driveInfo,
                                                      const std::string& rmcHost,
                                                      uint16_t rmcPort,
                                                      uint32_t netTimeout,
                                                      uint32_t maxRqstAttempts,
                                                      log::Logger& log) {
  constexpr std::string_view virtualPrefix = "virtual://";
  if (driveInfo.devFilename.starts_with(virtualPrefix)) {
    return std::make_unique<VirtualMediaChanger>(driveInfo.driveName,
                                                 driveInfo.logicalLibrary,
                                                 driveInfo.devFilename.substr(virtualPrefix.size()));
  }
  if (LibrarySlotParser::parse(driveInfo.rawLibrarySlot).isDummy()) {
    return std::make_unique<DmcProxy>(log);
  }
  return std::make_unique<RmcProxy>(rmcHost, rmcPort, netTimeout, maxRqstAttempts);
}

}  // namespace cta::mediachanger
