/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "EmptyDriveProbe.hpp"

#include "DriveInterface.hpp"
#include "common/exception/Exception.hpp"
#include "taped/drive/DriveFactory.hpp"

namespace cta::tape::daemon {

EmptyDriveProbeResult probeEmptyDrive(const common::dataStructures::DriveInfo& driveInfo,
                                      System::virtualWrapper& sysWrapper) {
  using Status = EmptyDriveProbeResult::Status;
  try {
    auto drive = drive::createDrive(driveInfo, sysWrapper);

    // Only inspect presence: even an empty drive must retain its current configuration.
    return {drive->hasTapeInPlace() ? Status::CartridgePresent : Status::Empty, {}};
  } catch (...) {
    return {Status::Failed, exception::currentExceptionMessage()};
  }
}

}  // namespace cta::tape::daemon
