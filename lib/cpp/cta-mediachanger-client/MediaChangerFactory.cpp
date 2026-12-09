/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "lib/cpp/cta-mediachanger-client/MediaChangerFactory.hpp"

#include "lib/cpp/cta-mediachanger-client/DmcProxy.hpp"
#include "lib/cpp/cta-mediachanger-client/LibrarySlotParser.hpp"
#include "lib/cpp/cta-mediachanger-client/RmcProxy.hpp"

namespace cta::mediachanger {

std::unique_ptr<MediaChangerProxy> createMediaChanger(const common::dataStructures::DriveInfo& driveInfo,
                                                      const std::string& rmcHost,
                                                      uint16_t rmcPort,
                                                      uint32_t netTimeout,
                                                      uint32_t maxRqstAttempts,
                                                      log::Logger& log) {
  if (LibrarySlotParser::parse(driveInfo.rawLibrarySlot).isDummy()) {
    return std::make_unique<DmcProxy>(log);
  }
  return std::make_unique<RmcProxy>(rmcHost, rmcPort, netTimeout, maxRqstAttempts);
}

}  // namespace cta::mediachanger
