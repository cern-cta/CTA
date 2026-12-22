/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "taped/drive/DriveInterface.hpp"

#include <memory>
#include <string_view>

namespace cta::tape::SCSI {
struct DeviceInfo;
}

namespace cta::tape::System {
class virtualWrapper;
}

namespace cta::tape::drive {

/// Create a drive selected from the discovered device identity; unsupported types throw.
/// The borrowed system wrapper must outlive the returned drive.
std::unique_ptr<DriveInterface> createDrive(const SCSI::DeviceInfo& di, System::virtualWrapper& sw);

/// Discover and open the configured drive using the system device functions.
std::unique_ptr<DriveInterface> createDrive(const common::dataStructures::DriveInfo& driveInfo);

/// Create a VirtualDrive for virtual:///<base_dir>, otherwise discover and open a hardware drive.
/// Initialize the returned drive info from driveInfo.
/// The borrowed system wrapper must outlive the returned drive.
/// On failure, stage identifies the discovery, lookup or opening step when supplied.
std::unique_ptr<DriveInterface> createDrive(const common::dataStructures::DriveInfo& driveInfo,
                                            System::virtualWrapper& sw,
                                            std::string_view* stage = nullptr);

}  // namespace cta::tape::drive
