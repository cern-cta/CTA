/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/drive/DriveFactory.hpp"

#include "taped/drive/DriveGeneric.hpp"
#include "taped/drive/FakeDrive.hpp"
#include "taped/drive/VirtualDriveAdapter.hpp"
#include "taped/scsi/Device.hpp"
#include "taped/system/Wrapper.hpp"

#include <fcntl.h>

namespace cta::tape::drive {

std::unique_ptr<DriveInterface> createDrive(const SCSI::DeviceInfo& di, System::virtualWrapper& sw) {
  // Some mhVTL drives are identifiable only by their serial number, which sysfs does not expose.
  int fd = -1;
  std::string serialNumber = "";

  try {
    cta::exception::Errnum::throwOnMinusOne(fd = sw.open(di.nst_dev.c_str(), O_RDWR | O_NONBLOCK),
                                            std::string("Could not open device file: ") + di.nst_dev);
    serialNumber = getSerialNumber(fd, sw);
  } catch (cta::exception::Errnum&) {
    // Test drives may have no device file; selection can still use their product identity.
  }

  if (fd != -1) {
    sw.close(fd);
  }

  if (std::string::npos != di.product.find("MHVTL") || std::string::npos != serialNumber.find("MHVTL")) {
    return std::make_unique<DriveMHVTL>(di, sw);
  } else if (std::string::npos != di.product.find("ULT") || std::string::npos != di.product.find("Ultrium")) {
    return std::make_unique<DriveLTO>(di, sw);
  } else if (std::string::npos != di.product.find("03592")) {
    return std::make_unique<DriveIBM3592>(di, sw);
  } else if (std::string::npos != di.product.find("VIRTUAL")) {
    // The test wrapper may already own a drive populated with tape contents.
    drive::DriveInterface* ret = sw.getDriveByPath(di.nst_dev);
    if (ret) {
      return std::unique_ptr<DriveInterface>(ret);
    } else {
      return std::make_unique<FakeDrive>();
    }
  } else {
    throw cta::exception::Exception(std::string("Unsupported drive type: ") + di.product);
  }
}

std::unique_ptr<DriveInterface> createDrive(const common::dataStructures::DriveInfo& driveInfo) {
  // Drives borrow the stateless wrapper for their entire lifetime.
  static System::realWrapper wrapper;
  return createDrive(driveInfo, wrapper);
}

std::unique_ptr<DriveInterface>
createDrive(const common::dataStructures::DriveInfo& driveInfo, System::virtualWrapper& sw, std::string_view* stage) {
  const auto setStage = [stage](std::string_view value) {
    if (stage) {
      *stage = value;
    }
  };
  std::unique_ptr<DriveInterface> drive;
  if (driveInfo.isVirtual()) {
    // Virtual drives bypass SCSI discovery; construction failures belong to the opening stage.
    setStage("Drive opening failed");
    drive = std::make_unique<VirtualDriveAdapter>(driveInfo.driveName,
                                                  driveInfo.logicalLibrary,
                                                  driveInfo.virtualBaseDirectory());
  } else {
    setStage("Drive discovery failed");
    SCSI::DeviceVector devices(sw);
    setStage("Configured drive lookup failed");
    const auto device = devices.findBySymlink(driveInfo.devFilename);
    setStage("Drive opening failed");
    drive = createDrive(device, sw);
  }

  drive->info = driveInfo;
  return drive;
}

}  // namespace cta::tape::drive
