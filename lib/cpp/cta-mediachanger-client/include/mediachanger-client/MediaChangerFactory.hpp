/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/dataStructures/DriveInfo.hpp"
#include "common/log/Logger.hpp"
#include "mediachanger-client/MediaChangerProxy.hpp"

#include <cstdint>
#include <memory>
#include <string>

namespace cta::mediachanger {

/// Select the virtual changer for virtual: devices, DMC for dummy slots, or RMC for SCSI slots.
/// requestTimeoutSecs limits RMC network I/O or the wait for the virtual changer lock.
/// simulateMountDelay controls only virtual transport timing; hardware changers ignore it.
/// Invalid hardware slots throw.
/// The changer type is fixed at construction; RMC accepts drive ordinals per operation.
/// The logger must outlive the returned dummy changer.
std::unique_ptr<MediaChangerProxy> createMediaChanger(const common::dataStructures::DriveInfo& driveInfo,
                                                      const std::string& rmcHost,
                                                      uint16_t rmcPort,
                                                      uint32_t requestTimeoutSecs,
                                                      uint32_t maxRqstAttempts,
                                                      log::Logger& log,
                                                      bool simulateMountDelay = true);

}  // namespace cta::mediachanger
