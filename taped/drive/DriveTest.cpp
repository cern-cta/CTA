/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "DriveGeneric.hpp"
#include "DriveInterface.hpp"
#include "FakeDrive.hpp"
#include "taped/drive/DriveFactory.hpp"
#include "taped/scsi/Device.hpp"
#include "taped/system/Wrapper.hpp"

#include <gmock/gmock-cardinalities.h>
#include <gtest/gtest.h>
#include <memory>

using ::testing::_;
using ::testing::An;
using ::testing::AtLeast;
using ::testing::Return;

namespace unitTests {

TEST(cta_tape_drive_Drive, ConfiguredFactoryPreservesPreparedDriveAndSetsInfo) {
  cta::tape::System::fakeWrapper system;
  system.setupForVirtualDriveSLC6();
  auto* prepared = new cta::tape::drive::FakeDrive();
  prepared->writeBlock("data", 4);
  prepared->rewind();
  system.m_pathToDrive["/dev/nst0"] = prepared;
  const cta::common::dataStructures::DriveInfo info("drive", "host", "library", "/dev/tape_T10D6116", "dummy");

  auto drive = cta::tape::drive::createDrive(info, system);

  ASSERT_EQ(prepared, drive.get());
  EXPECT_EQ(info.driveName, drive->info.driveName);
  EXPECT_EQ(info.host, drive->info.host);
  EXPECT_EQ(info.logicalLibrary, drive->info.logicalLibrary);
  EXPECT_EQ(info.devFilename, drive->info.devFilename);
  EXPECT_EQ(info.rawLibrarySlot, drive->info.rawLibrarySlot);
  char data[4];
  ASSERT_EQ(4, drive->readBlock(data, sizeof(data)));
  EXPECT_EQ("data", std::string(data, sizeof(data)));
}

TEST(cta_tape_drive_Drive, ConfiguredFactoryReportsLookupFailure) {
  cta::tape::System::fakeWrapper system;
  system.setupForVirtualDriveSLC6();
  const cta::common::dataStructures::DriveInfo info("drive", "host", "library", "/dev/missing", "dummy");
  std::string_view stage;

  EXPECT_THROW(cta::tape::drive::createDrive(info, system, &stage), cta::exception::Exception);
  EXPECT_EQ("Configured drive lookup failed", stage);
}

TEST(cta_tape_drive_Drive, RejectsPhysicalT10000) {
  cta::tape::System::fakeWrapper system;
  system.setupSLC5();
  cta::tape::SCSI::DeviceInfo device {};
  device.nst_dev = "/dev/nst0";
  device.product = "T10000B";
  try {
    cta::tape::drive::createDrive(device, system);
    FAIL() << "Expected an unsupported drive error";
  } catch (const cta::exception::Exception& ex) {
    EXPECT_EQ("Unsupported drive type: T10000B", ex.getMessageValue());
  }
}

TEST(cta_tape_drive_Drive, OpensCorrectly) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(4);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  /* Check we detected things properly */
  ASSERT_EQ("03584L22", dl[0].product);
  ASSERT_EQ("IBM", dl[0].vendor);
  ASSERT_EQ("F030", dl[0].productRevisionLevel);
  ASSERT_EQ("03592E08", dl[1].product);
  ASSERT_EQ("IBM", dl[1].vendor);
  ASSERT_EQ("460E", dl[1].productRevisionLevel);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
      ASSERT_NE(nullptr, dynamic_cast<cta::tape::drive::DriveIBM3592*>(drive.get()));
    }
  }
}

TEST(cta_tape_drive_Drive, getPositionInfoAndPositionToLogicalObject) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
      cta::tape::drive::positionInfo posInfo;
      cta::tape::drive::physicalPositionInfo physicalPosInfo;

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      posInfo = drive->getPositionInfo();

      ASSERT_EQ(0xABCDEF12U, posInfo.currentPosition);
      ASSERT_EQ(0x12EFCDABU, posInfo.oldestDirtyObject);
      ASSERT_EQ(0xABCDEFU, posInfo.dirtyObjectsCount);
      ASSERT_EQ(0x12EFCDABU, posInfo.dirtyBytesCount);

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      physicalPosInfo = drive->getPhysicalPositionInfo();
      ASSERT_EQ(0x0, physicalPosInfo.wrap);
      ASSERT_EQ(0x0, physicalPosInfo.lpos);
      ASSERT_EQ(cta::tape::drive::physicalPositionInfo::FORWARD, physicalPosInfo.direction());

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      drive->positionToLogicalObject(0xABCDEF0);

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      posInfo = drive->getPositionInfo();

      ASSERT_EQ(0xABCDEF0U, posInfo.currentPosition);
      ASSERT_EQ(0xABCDEF0U, posInfo.oldestDirtyObject);
      ASSERT_EQ(0x0U, posInfo.dirtyObjectsCount);
      ASSERT_EQ(0x0U, posInfo.dirtyBytesCount);
    }
  }
}

TEST(cta_tape_drive_Drive, setDensityAndCompression) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(2);
      drive->setDensityAndCompression();

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(2);
      drive->setDensityAndCompression(true);

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(2);
      drive->setDensityAndCompression(false);

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(2);
      drive->setDensityAndCompression(0x42, true);

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(2);
      drive->setDensityAndCompression(0x46, false);
    }
  }
}

TEST(cta_tape_drive_Drive, setStDriverOptions) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<struct mtop*>())).Times(1);
      drive->setSTBufferWrite(true);

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<struct mtop*>())).Times(1);
      drive->setSTBufferWrite(false);
    }
  }
}

TEST(cta_tape_drive_Drive, getDeviceInfo) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(4));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
      cta::tape::drive::deviceInfo devInfo;

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(2);
      devInfo = drive->getDeviceInfo();

      ASSERT_EQ("IBM     ", devInfo.vendor);
      ASSERT_EQ("03592E08        ", devInfo.product);
      ASSERT_EQ("460E", devInfo.productRevisionLevel);
      ASSERT_EQ("XYZZY_A2  ", devInfo.serialNumber);
    }
  }
}

TEST(cta_tape_drive_Drive, getCompressionAndClearCompressionStats) {
  // Use the shared compression pages. IBM's vendor handler interprets LTO page 0x32 as write errors.
  struct CompressionDevice : cta::tape::System::stIBM3592DeviceFile {
    int ioctlLogSense(sg_io_hdr_t* request) override { return stDeviceFile::ioctlLogSense(request); }

    bool countersResetOnDevice() const { return clearCompressionStats; }
  } file;

  cta::tape::System::fakeWrapper system;
  cta::tape::SCSI::DeviceInfo device {};
  device.nst_dev = "/dev/nst0";
  system.m_files[device.nst_dev] = &file;

  const auto checkCounters =
    [&](const std::string& product, uint64_t fromHost, uint64_t toHost, uint64_t fromTape, uint64_t toTape) {
      SCOPED_TRACE(product);
      device.product = product;
      auto drive = cta::tape::drive::createDrive(device, system);
      auto comp = drive->getCompression();
      EXPECT_EQ(fromHost, comp.fromHost);
      EXPECT_EQ(toHost, comp.toHost);
      EXPECT_EQ(fromTape, comp.fromTape);
      EXPECT_EQ(toTape, comp.toTape);

      drive->clearCompressionStats();
      EXPECT_EQ(product != "MHVTL", file.countersResetOnDevice());
      comp = drive->getCompression();
      EXPECT_EQ(0U, comp.fromHost);
      EXPECT_EQ(0U, comp.toHost);
      EXPECT_EQ(0U, comp.fromTape);
      EXPECT_EQ(0U, comp.toTape);
    };

  checkCounters("MHVTL", 0xABCDEF1122334455ULL, 0x2233445566778899ULL, 0x99AABBCCDDEEFF11ULL, 0x1122334455667788ULL);
  checkCounters("03592E08", 0x4488CD1000ULL, 0x15599DE2000ULL, 0x377BBFC4400ULL, 0x266AAEF3000ULL);
  checkCounters("ULT3580", 0x209DB2BE187D9ULL, 0x105707026D088ULL, 0x928C54DFC8A11ULL, 0xA2D3009B64262ULL);
}

TEST(cta_tape_drive_Drive, getLBPInfo) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(3));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(3));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
      cta::tape::drive::LBPInfo LBPdata;

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      LBPdata = drive->getLBPInfo();

      ASSERT_EQ(0xFA, LBPdata.method);
      ASSERT_EQ(0x3C, LBPdata.methodLength);
      ASSERT_TRUE(LBPdata.enableLBPforRead);
      ASSERT_FALSE(LBPdata.enableLBPforWrite);
    }
  }
}

TEST(cta_tape_drive_Drive, setLogicalBlockProtection) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(3));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(3));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
      cta::tape::drive::LBPInfo LBPdata;

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(3);
      drive->setLogicalBlockProtection(cta::tape::SCSI::logicBlockProtectionMethod::CRC32C,
                                       cta::tape::SCSI::logicBlockProtectionMethod::CRC32CLength,
                                       true,
                                       true);
      LBPdata = drive->getLBPInfo();

      ASSERT_EQ(cta::tape::SCSI::logicBlockProtectionMethod::CRC32C, LBPdata.method);
      ASSERT_EQ(cta::tape::SCSI::logicBlockProtectionMethod::CRC32CLength, LBPdata.methodLength);
      ASSERT_TRUE(LBPdata.enableLBPforRead);
      ASSERT_TRUE(LBPdata.enableLBPforWrite);
    }
  }
}

TEST(cta_tape_drive_Drive, disableLogicalBlockProtection) {
  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapper;
  sysWrapper.fake.setupSLC5();
  sysWrapper.delegateToFake();

  /* We expect the following calls: */
  EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(3));
  EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
  EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(3));
  EXPECT_CALL(sysWrapper, realpath(_, _)).Times(6);
  EXPECT_CALL(sysWrapper, open(_, _)).Times(46);
  EXPECT_CALL(sysWrapper, read(_, _, _)).Times(76);
  EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
  EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
  EXPECT_CALL(sysWrapper, close(_)).Times(46);
  EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(6);
  EXPECT_CALL(sysWrapper, stat(_, _)).Times(14);

  /* Test: detect devices, then open the device files */
  cta::tape::SCSI::DeviceVector dl(sysWrapper);
  for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
    if (cta::tape::SCSI::Types::tape == i->type) {
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
      std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
      cta::tape::drive::LBPInfo LBPdata;

      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(5);
      drive->setLogicalBlockProtection(cta::tape::SCSI::logicBlockProtectionMethod::CRC32C,
                                       cta::tape::SCSI::logicBlockProtectionMethod::CRC32CLength,
                                       true,
                                       true);
      drive->disableLogicalBlockProtection();
      LBPdata = drive->getLBPInfo();

      ASSERT_EQ(cta::tape::SCSI::logicBlockProtectionMethod::DoNotUse, LBPdata.method);
      ASSERT_EQ(0, LBPdata.methodLength);
      ASSERT_FALSE(LBPdata.enableLBPforRead);
      ASSERT_FALSE(LBPdata.enableLBPforWrite);
    }
  }
}

TEST(cta_tape_drive_Drive, getReadErrors) {
  struct {
    void operator()(cta::tape::System::mockWrapper& sysWrapper) {
      EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(68));
      EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, realpath(_, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, open(_, _)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, read(_, _, _)).Times(AtLeast(76));
      EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(8);
      EXPECT_CALL(sysWrapper, close(_)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, stat(_, _)).Times(AtLeast(14));

      /* Test: detect devices, then open the device files */
      cta::tape::SCSI::DeviceVector dl(sysWrapper);
      for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
        if (cta::tape::SCSI::Types::tape == i->type) {
          std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
          std::map<std::string, uint64_t> readErrorsStats = drive->getTapeReadErrors();
          ASSERT_EQ(2, readErrorsStats["mountTotalCorrectedReadErrors"]);
          ASSERT_EQ(2048, readErrorsStats["mountTotalReadBytesProcessed"]);
          ASSERT_EQ(1, readErrorsStats["mountTotalUncorrectedReadErrors"]);
        }
      }
    }
  } test_functor;

  cta::tape::System::mockWrapper sysWrapperSLC5;
  cta::tape::System::mockWrapper sysWrapperSLC6;
  sysWrapperSLC5.fake.setupSLC5();
  sysWrapperSLC6.fake.setupSLC6();
  sysWrapperSLC5.delegateToFake();
  sysWrapperSLC6.delegateToFake();
  test_functor(sysWrapperSLC5);
  test_functor(sysWrapperSLC6);
}

TEST(cta_tape_drive_Drive, getWriteErrors) {
  struct {
    void operator()(cta::tape::System::mockWrapper& sysWrapper) {
      EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(68));
      EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, realpath(_, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, open(_, _)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, read(_, _, _)).Times(AtLeast(76));
      EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(8);
      EXPECT_CALL(sysWrapper, close(_)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, stat(_, _)).Times(AtLeast(14));

      /* Test: detect devices, then open the device files */
      cta::tape::SCSI::DeviceVector dl(sysWrapper);
      for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
        if (cta::tape::SCSI::Types::tape == i->type) {
          std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
          std::map<std::string, uint64_t> writeErrorsStats = drive->getTapeWriteErrors();
          ASSERT_EQ(2, writeErrorsStats["mountTotalCorrectedWriteErrors"]);
          ASSERT_EQ(2048, writeErrorsStats["mountTotalWriteBytesProcessed"]);
          ASSERT_EQ(1, writeErrorsStats["mountTotalUncorrectedWriteErrors"]);
        }
      }
    }
  } test_functor;

  cta::tape::System::mockWrapper sysWrapperSLC5;
  cta::tape::System::mockWrapper sysWrapperSLC6;
  sysWrapperSLC5.fake.setupSLC5();
  sysWrapperSLC6.fake.setupSLC6();
  sysWrapperSLC5.delegateToFake();
  sysWrapperSLC6.delegateToFake();
  test_functor(sysWrapperSLC5);
  test_functor(sysWrapperSLC6);
}

TEST(cta_tape_drive_Drive, getNonMediumErrors) {
  struct {
    void operator()(cta::tape::System::mockWrapper& sysWrapper) {
      EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(68));
      EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, realpath(_, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, open(_, _)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, read(_, _, _)).Times(AtLeast(76));
      EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(8);
      EXPECT_CALL(sysWrapper, close(_)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, stat(_, _)).Times(AtLeast(14));

      /* Test: detect devices, then open the device files */
      cta::tape::SCSI::DeviceVector dl(sysWrapper);
      for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
        if (cta::tape::SCSI::Types::tape == i->type) {
          std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
          std::map<std::string, uint32_t> nonMediumErrorsStats = drive->getTapeNonMediumErrors();
          ASSERT_EQ(3, nonMediumErrorsStats["mountTotalNonMediumErrorCounts"]);
        }
      }
    }
  } test_functor;

  cta::tape::System::mockWrapper sysWrapperSLC5;
  cta::tape::System::mockWrapper sysWrapperSLC6;
  sysWrapperSLC5.fake.setupSLC5();
  sysWrapperSLC6.fake.setupSLC6();
  sysWrapperSLC5.delegateToFake();
  sysWrapperSLC6.delegateToFake();
  test_functor(sysWrapperSLC5);
  test_functor(sysWrapperSLC6);
}

TEST(cta_tape_drive_Drive, getVolumeStats) {
  struct {
    void operator()(cta::tape::System::mockWrapper& sysWrapper) {
      EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(68));
      EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, realpath(_, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, open(_, _)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, read(_, _, _)).Times(AtLeast(76));
      EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(8);
      EXPECT_CALL(sysWrapper, close(_)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, stat(_, _)).Times(AtLeast(14));

      /* Test: detect devices, then open the device files */
      cta::tape::SCSI::DeviceVector dl(sysWrapper);
      for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
        if (cta::tape::SCSI::Types::tape == i->type) {
          std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
          std::map<std::string, uint32_t> volumeStats = drive->getVolumeStats();
          ASSERT_EQ(true, volumeStats["validity"]);
          ASSERT_EQ(18886754, volumeStats["lifetimeVolumeMounts"]);
          ASSERT_EQ(16843223, volumeStats["lifetimeVolumeRecoveredReadErrors"]);
          ASSERT_EQ(514, volumeStats["lifetimeVolumeUnrecoveredReadErrors"]);
          ASSERT_EQ(16909057, volumeStats["lifetimeVolumeRecoveredWriteErrors"]);
          ASSERT_EQ(1, volumeStats["lifetimeVolumeUnrecoveredWriteErrors"]);
          ASSERT_EQ(20140815, volumeStats["volumeManufacturingDate"]);
          ASSERT_EQ(33752868, volumeStats["lifetimeBOTPasses"]);
          ASSERT_EQ(16908566, volumeStats["lifetimeMOTPasses"]);
        }
      }
    }
  } test_functor;

  cta::tape::System::mockWrapper sysWrapperSLC5;
  cta::tape::System::mockWrapper sysWrapperSLC6;
  sysWrapperSLC5.fake.setupSLC5();
  sysWrapperSLC6.fake.setupSLC6();
  sysWrapperSLC5.delegateToFake();
  sysWrapperSLC6.delegateToFake();
  test_functor(sysWrapperSLC5);
  test_functor(sysWrapperSLC6);
}

TEST(cta_tape_drive_Drive, getQualityStats) {
  struct {
    void operator()(cta::tape::System::mockWrapper& sysWrapper) {
      EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(68));
      EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, realpath(_, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, open(_, _)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, read(_, _, _)).Times(AtLeast(76));
      EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(20);
      EXPECT_CALL(sysWrapper, close(_)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, stat(_, _)).Times(AtLeast(14));

      /* Test: detect devices, then open the device files */
      cta::tape::SCSI::DeviceVector dl(sysWrapper);
      for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
        if (cta::tape::SCSI::Types::tape == i->type) {
          std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
          std::map<std::string, float> qualityStats = drive->getQualityStats();
          ASSERT_EQ(68, (int) qualityStats["lifetimeDriveEfficiencyPrct"]);
          ASSERT_EQ(68, (int) qualityStats["lifetimeInterfaceEfficiency0Prct"]);
          ASSERT_EQ(68, (int) qualityStats["lifetimeInterfaceEfficiency1Prct"]);
          ASSERT_EQ(68, (int) qualityStats["lifetimeLibraryEfficiencyPrct"]);
          ASSERT_EQ(96, (int) qualityStats["lifetimeReadEfficiencyPrct"]);
          ASSERT_EQ(98, (int) qualityStats["lifetimeWriteEfficiencyPrct"]);
          ASSERT_EQ(68, (int) qualityStats["lifetimeMediumEfficiencyPrct"]);

          ASSERT_EQ(68, (int) qualityStats["mountDriveEfficiencyPrct"]);
          ASSERT_EQ(68, (int) qualityStats["mountInterfaceEfficiency0Prct"]);
          ASSERT_EQ(68, (int) qualityStats["mountInterfaceEfficiency1Prct"]);
          ASSERT_EQ(68, (int) qualityStats["mountLibraryEfficiencyPrct"]);
          ASSERT_EQ(96, (int) qualityStats["mountReadEfficiencyPrct"]);
          ASSERT_EQ(98, (int) qualityStats["mountWriteEfficiencyPrct"]);
          ASSERT_EQ(68, (int) qualityStats["mountMediumEfficiencyPrct"]);
        }
      }
    }
  } test_functor;

  cta::tape::System::mockWrapper sysWrapperSLC5;
  cta::tape::System::mockWrapper sysWrapperSLC6;
  sysWrapperSLC5.fake.setupSLC5();
  sysWrapperSLC6.fake.setupSLC6();
  sysWrapperSLC5.delegateToFake();
  sysWrapperSLC6.delegateToFake();
  test_functor(sysWrapperSLC5);
  test_functor(sysWrapperSLC6);
}

TEST(cta_tape_drive_Drive, getDriveStats) {
  struct {
    void operator()(cta::tape::System::mockWrapper& sysWrapper) {
      EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(68));
      EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(5));
      EXPECT_CALL(sysWrapper, realpath(_, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, open(_, _)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, read(_, _, _)).Times(AtLeast(76));
      EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(16);
      EXPECT_CALL(sysWrapper, close(_)).Times(AtLeast(42));
      EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(AtLeast(6));
      EXPECT_CALL(sysWrapper, stat(_, _)).Times(AtLeast(14));

      /* Test: detect devices, then open the device files */
      cta::tape::SCSI::DeviceVector dl(sysWrapper);
      for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
        if (cta::tape::SCSI::Types::tape == i->type) {
          std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
          std::map<std::string, uint32_t> driveStats = drive->getDriveStats();
          ASSERT_EQ(687, driveStats["mountServoTemps"]);
          ASSERT_EQ(771, driveStats["mountServoTransients"]);
          ASSERT_EQ(753, driveStats["mountTemps"]);
          ASSERT_EQ(497, driveStats["mountReadTransients"]);
          ASSERT_EQ(258, driveStats["mountWriteTransients"]);
          ASSERT_EQ(273, driveStats["mountTotalReadRetries"]);
          ASSERT_EQ(306, driveStats["mountTotalWriteRetries"]);
        }
      }
    }
  } test_functor;

  cta::tape::System::mockWrapper sysWrapperSLC5;
  cta::tape::System::mockWrapper sysWrapperSLC6;
  sysWrapperSLC5.fake.setupSLC5();
  sysWrapperSLC6.fake.setupSLC6();
  sysWrapperSLC5.delegateToFake();
  sysWrapperSLC6.delegateToFake();
  test_functor(sysWrapperSLC5);
  test_functor(sysWrapperSLC6);
}

TEST(cta_tape_drive_Drive, getTapeAlerts) {
  // Exercise both SLC5 and SLC6 device layouts.
  struct {
    void operator()(cta::tape::System::mockWrapper& sysWrapper) {
      /* We expect the following calls: */
      EXPECT_CALL(sysWrapper, opendir(_)).Times(AtLeast(3));
      EXPECT_CALL(sysWrapper, readdir(_)).Times(AtLeast(30));
      EXPECT_CALL(sysWrapper, closedir(_)).Times(AtLeast(3));
      EXPECT_CALL(sysWrapper, realpath(_, _)).Times(AtLeast(3));
      EXPECT_CALL(sysWrapper, open(_, _)).Times(AtLeast(21));
      EXPECT_CALL(sysWrapper, read(_, _, _)).Times(AtLeast(38));
      EXPECT_CALL(sysWrapper, write(_, _, _)).Times(0);
      EXPECT_CALL(sysWrapper, ioctl(_, _, An<mtget*>())).Times(0);
      EXPECT_CALL(sysWrapper, close(_)).Times(AtLeast(21));
      EXPECT_CALL(sysWrapper, readlink(_, _, _)).Times(AtLeast(3));
      EXPECT_CALL(sysWrapper, stat(_, _)).Times(AtLeast(7));

      /* Test: detect devices, then open the device files */
      cta::tape::SCSI::DeviceVector dl(sysWrapper);
      for (std::vector<cta::tape::SCSI::DeviceInfo>::iterator i = dl.begin(); i != dl.end(); i++) {
        if (cta::tape::SCSI::Types::tape == i->type) {
          EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
          std::unique_ptr<cta::tape::drive::DriveInterface> drive(cta::tape::drive::createDrive(*i, sysWrapper));
          EXPECT_CALL(sysWrapper, ioctl(_, _, An<sg_io_hdr_t*>())).Times(1);
          std::vector<uint16_t> tapeAlertCodes = drive->getTapeAlertCodes();
          std::vector<std::string> alerts = drive->getTapeAlerts(tapeAlertCodes);
          ASSERT_EQ(4U, alerts.size());
          ASSERT_FALSE(alerts.end()
                       == find(alerts.begin(), alerts.end(), std::string("Unexpected tapeAlert code: 0x41")));
          ASSERT_FALSE(alerts.end()
                       == find(alerts.begin(), alerts.end(), std::string("Obsolete tapeAlert code: 0x28")));
          ASSERT_FALSE(alerts.end() == find(alerts.begin(), alerts.end(), std::string("Forced eject")));
          ASSERT_FALSE(alerts.end() == find(alerts.begin(), alerts.end(), std::string("Lost statistics")));
          ASSERT_TRUE(drive->tapeAlertsCriticalForWrite(tapeAlertCodes));

          for (std::vector<uint16_t>::const_iterator code = tapeAlertCodes.begin(); code != tapeAlertCodes.end();
               code++) {
            if (cta::tape::SCSI::isTapeAlertCriticalForWrite(*code)) {
              ASSERT_NE(0x32U, *code);
            } else {
              ASSERT_EQ(0x32U, *code);
            }
          }
        }
      }
    }
  } test_functor;

  /* Prepare the test harness */
  cta::tape::System::mockWrapper sysWrapperSLC5;
  cta::tape::System::mockWrapper sysWrapperSLC6;
  sysWrapperSLC5.fake.setupSLC5();
  sysWrapperSLC6.fake.setupSLC6();
  sysWrapperSLC5.delegateToFake();
  sysWrapperSLC6.delegateToFake();
  test_functor(sysWrapperSLC5);
  test_functor(sysWrapperSLC6);
}

}  // namespace unitTests
