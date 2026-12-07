/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/dataStructures/DriveInfo.hpp"
#include "common/log/Logger.hpp"
#include "mediachanger/MediaChangerProxy.hpp"

#include <cstdint>
#include <memory>

namespace cta::mediachanger {

/// Selects a virtual changer for virtual://<baseDir>, otherwise DMC for dummy slots or RMC for SCSI slots.
/// The configured changer type remains fixed for the returned object; RMC accepts drive ordinals per operation.
std::unique_ptr<MediaChangerProxy> createMediaChanger(const common::dataStructures::DriveInfo& driveInfo,
                                                      const std::string& rmcHost,
                                                      uint16_t rmcPort,
                                                      uint32_t netTimeout,
                                                      uint32_t maxRqstAttempts,
                                                      log::Logger& log);

}  // namespace cta::mediachanger
