/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "taped/drive/DriveInterface.hpp"

#include <memory>
#include <string_view>

namespace cta::tape::drive {

/// @brief Create a drive implementation selected from the discovered device identity.
/// The returned pointer owns the drive; the borrowed system wrapper must outlive it.
/// Unsupported device types and device-open failures raise exceptions.
std::unique_ptr<DriveInterface> createDrive(const SCSI::DeviceInfo& di, System::virtualWrapper& sw);

/// Create a VtlDrive for virtual://<base_dir>, otherwise discover and open a hardware drive.
/// The returned drive's info is initialized from driveInfo.
/// When supplied, stage identifies the discovery, lookup or opening step for exception diagnostics.
std::unique_ptr<DriveInterface> createDrive(const cta::common::dataStructures::DriveInfo& driveInfo,
                                            System::virtualWrapper& sw,
                                            std::string_view* stage = nullptr);

}  // namespace cta::tape::drive
