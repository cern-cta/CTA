/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "VirtualDriveAdapter.hpp"

#include "DriveFactory.hpp"
#include "common/exception/Exception.hpp"
#include "common/log/DummyLogger.hpp"
#include "mediachanger-client/LibrarySlotParser.hpp"
#include "mediachanger-client/MediaChangerFactory.hpp"
#include "taped/TapedConfig.hpp"
#include "taped/file/LabelSession.hpp"
#include "taped/file/Structures.hpp"
#include "tests/support/VirtualDriveFixture.hpp"

#include <chrono>
#include <fstream>
#include <gtest/gtest.h>
#include <limits>

namespace unitTests {

using namespace cta::tape::drive;
using VirtualDriveAdapterTest = VirtualDriveFixture;

TEST(VirtualDriveDeviceTest, RequiresAbsoluteLocalPaths) {
  cta::tape::daemon::DriveConfig config;
  config.name = "drive1";
  config.logical_library_name = "SIM_LIB_1";
  config.control_path = "smc0";
  for (const auto* device : {"virtual:/var/lib/cta/vtl", "virtual:///var/lib/cta/vtl", "/dev/nst0"}) {
    config.device = device;
    EXPECT_TRUE(config.validate().ok()) << device;
  }
  for (const auto* device : {"virtual:", "virtual://", "virtual:relative", "virtual://host/path"}) {
    config.device = device;
    const auto result = config.validate();
    EXPECT_FALSE(result.ok()) << device;
    EXPECT_NE(result.what().find(device), std::string::npos);
  }
}

TEST_F(VirtualDriveAdapterTest, FactoryCanSkipMountDelayAndRecoverInterruptedTransport) {
  std::ofstream(m_baseDir / "config" / m_lib / "library.toml")
    << "[library]\nmount_duration_min_ms = 5000\nmount_duration_max_ms = 5000\n";
  cta::log::DummyLogger log("test", "test");
  const cta::common::dataStructures::DriveInfo driveInfo(m_drive,
                                                         "localhost",
                                                         m_lib,
                                                         "virtual://" + m_baseDir.string(),
                                                         "smc0");
  auto changer =
    cta::mediachanger::createMediaChanger(driveInfo, "localhost", 0, 1, 1, log, /*simulateMountDelay=*/false);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  std::ofstream(layout.changerTapePath("ST0001"));

  const auto start = std::chrono::steady_clock::now();
  changer->mountTapeReadWrite("ST0001", slot);
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveLoadedPath(m_drive)));
  changer->dismountTape("ST0001", slot);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0001.tape"));
}

TEST_F(VirtualDriveAdapterTest, ChangerAndDrivePreserveTapeAcrossSessions) {
  cta::log::DummyLogger log("dummy", "dummy");
  const cta::common::dataStructures::DriveInfo driveInfo(m_drive,
                                                         "localhost",
                                                         m_lib,
                                                         "virtual://" + m_baseDir.string(),
                                                         "smc0");
  auto changer = cta::mediachanger::createMediaChanger(driveInfo, "localhost", 0, 1, 1, log);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  writeTapeMetadata("ST0001");
  std::ofstream(slotsDir() / "ST0001.tape");
  changer->mountTapeReadWrite("ST0001", slot);

  auto writer = createDrive(driveInfo);
  EXPECT_TRUE(writer->hasTapeInPlace());
  EXPECT_EQ(MediaState::Ready, writer->refreshDevice());
  writer->waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_TRUE(writer->isTapeBlank());
  EXPECT_EQ(0u, writer->getPositionInfo().currentPosition);
  writer->writeBlock("payload", 7);
  writer->unloadTape();
  EXPECT_FALSE(writer->hasTapeInPlace());
  changer->dismountTape("", slot);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0001.tape"));

  changer->mountTapeReadOnly("ST0001", slot);
  auto reader = createDrive(driveInfo);
  reader->waitUntilTapeLoaded(std::chrono::seconds(1), true);
  reader->positionToLogicalObject(0);
  char payload[7];
  reader->readExactBlock(payload, sizeof(payload), "payload");
  EXPECT_EQ(std::string(payload, sizeof(payload)), "payload");
  reader->unloadTape();
  changer->dismountTape("ST0001", slot);
  EXPECT_EQ(MediaState::Absent, reader->refreshDevice());
}

TEST_F(VirtualDriveAdapterTest, LoadedStateSurvivesDriveObjectsAndRemounts) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  mountBlankTape("ST0001");
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.unloadTape();

  VirtualDriveAdapter observer(m_drive, m_lib, m_baseDir);
  EXPECT_FALSE(observer.hasTapeInPlace());
  EXPECT_EQ(MediaState::NotReady, observer.refreshDevice());
  EXPECT_THROW(observer.waitUntilTapeLoaded(std::chrono::seconds(1), true), MediaNotReady);
  EXPECT_TRUE(fs::exists(driveDir() / "ST0001.tape"));
  EXPECT_FALSE(fs::exists(driveDir() / ".loaded"));

  changer.dismountTape("ST0001");
  writeTapeMetadata("ST0002");
  std::ofstream(slotsDir() / "ST0002.tape");
  changer.mountTape("ST0002");
  EXPECT_TRUE(drive.hasTapeInPlace());
  EXPECT_EQ(MediaState::Ready, observer.refreshDevice());
  EXPECT_NO_THROW(drive.waitUntilTapeLoaded(std::chrono::seconds(1), true));
  drive.unloadTape();
  EXPECT_FALSE(observer.hasTapeInPlace());
}

TEST_F(VirtualDriveAdapterTest, CleanupClearsOrphanedLoadedMarker) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  std::ofstream(driveDir() / ".loaded");
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  EXPECT_FALSE(drive.hasTapeInPlace());
  EXPECT_EQ(MediaState::NotReady, drive.refreshDevice());
  EXPECT_THROW(drive.waitUntilTapeLoaded(std::chrono::seconds(1), true), MediaNotReady);

  changer.dismountTape("");
  EXPECT_FALSE(fs::exists(driveDir() / ".loaded"));
  EXPECT_EQ(MediaState::Absent, drive.refreshDevice());
}

TEST_F(VirtualDriveAdapterTest, FailedSaveKeepsTapeLoadedForRetry) {
  mountBlankTape("ST0001");
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeBlock("payload", 7);
  drive.clearCompressionStats();

  // A directory at the temporary output path makes saving fail even when running as root.
  fs::create_directory(driveDir() / "ST0001.tape.tmp");
  EXPECT_THROW(drive.unloadTape(), cta::exception::Exception);
  EXPECT_TRUE(drive.hasTapeInPlace());
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_EQ(0u, drive.getCompression().toTape);

  fs::remove(driveDir() / "ST0001.tape.tmp");
  EXPECT_NO_THROW(drive.unloadTape());
  EXPECT_FALSE(drive.hasTapeInPlace());
  remountTape("ST0001");
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  char payload[7];
  drive.readExactBlock(payload, sizeof(payload), "payload");
  EXPECT_EQ("payload", std::string(payload, sizeof(payload)));
}

TEST_F(VirtualDriveAdapterTest, CleanupClearsInterruptedMountMarker) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  writeTapeMetadata("ST0001");
  std::ofstream(slotsDir() / "ST0001.tape");
  std::ofstream(layout.driveMountingPath(m_drive));
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  EXPECT_EQ(MediaState::NotReady, drive.refreshDevice());
  EXPECT_THROW(changer.dismountTape("ST0001"), cta::exception::Exception);
  changer.dismountTape("");
  EXPECT_FALSE(fs::exists(layout.driveMountingPath(m_drive)));
  EXPECT_EQ(MediaState::Absent, drive.refreshDevice());

  mountBlankTape("ST0002");
  EXPECT_THROW(changer.mountTape("ST0001"), cta::exception::Exception);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0001.tape"));
}

TEST_F(VirtualDriveAdapterTest, WaitUntilTapeLoaded_ThrowsIfNoTapeFile) {
  VirtualDriveAdapter drv(m_drive, m_lib, m_baseDir);
  EXPECT_FALSE(drv.hasTapeInPlace());
  EXPECT_THROW(drv.waitUntilTapeLoaded(std::chrono::milliseconds(0), true), MediaNotReady);
}

TEST_F(VirtualDriveAdapterTest, ExplicitLabelPersistsAcrossSessions) {
  mountBlankTape("ST0001");
  {
    VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
    drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
    ASSERT_TRUE(drive.isTapeBlank());
    cta::tape::tapeFile::LabelSession::label(&drive, "ST0001", false);
    drive.unloadTape();
  }
  remountTape("ST0001");

  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_FALSE(drive.isTapeBlank());
  cta::tape::tapeFile::VOL1 label;
  drive.readExactBlock(&label, sizeof(label), "VOL1");
  EXPECT_EQ("ST0001", label.getVSN());
  cta::tape::tapeFile::HDR1PRELABEL prelabel;
  drive.readExactBlock(&prelabel, sizeof(prelabel), "HDR1PRELABEL");
  EXPECT_NO_THROW(drive.readFileMark("label file mark"));
}

TEST_F(VirtualDriveAdapterTest, WaitUntilTapeLoaded_ReentryGuardIsNoop) {
  VirtualDriveAdapter drv(m_drive, m_lib, m_baseDir);
  mountBlankTape("ST0001");
  drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);

  drv.writeBlock("payload", 7);

  // Cleanup must retain unsaved data and the current position when it checks readiness again.
  EXPECT_NO_THROW(drv.waitUntilTapeLoaded(std::chrono::seconds(30), true));
  EXPECT_EQ(1u, drv.getPositionInfo().currentPosition);
  EXPECT_EQ(7u, drv.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));
  drv.rewind();
  char payload[7];
  drv.readExactBlock(payload, sizeof(payload), "payload");
  EXPECT_EQ("payload", std::string(payload, sizeof(payload)));
}

TEST_F(VirtualDriveAdapterTest, TapeOperationsRequireAnOpenSession) {
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  EXPECT_THROW(drive.writeBlock("data", 4), MediaNotReady);
  EXPECT_THROW(drive.rewind(), MediaNotReady);

  mountBlankTape("ST0001");
  // Physical readiness does not open this object's cartridge session.
  const auto status = drive.getDriveStatus();
  EXPECT_TRUE(status.ready);
  EXPECT_FALSE(status.bot);
  EXPECT_FALSE(status.eod);
  EXPECT_THROW(drive.writeSyncFileMarks(1), MediaNotReady);
  EXPECT_THROW(drive.flush(), MediaNotReady);

  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeBlock("data", 4);
  drive.unloadTape();
  char data[4];
  EXPECT_THROW(drive.readBlock(data, sizeof(data)), MediaNotReady);
  EXPECT_THROW(drive.getPositionInfo(), MediaNotReady);
  EXPECT_EQ(0u, drive.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));
}

TEST_F(VirtualDriveAdapterTest, FailedOpenLeavesNoSessionAndCanBeRetried) {
  mountBlankTape("ST0001");
  std::ofstream(driveDir() / "ST0001.tape") << "invalid cartridge";
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  EXPECT_THROW(drive.waitUntilTapeLoaded(std::chrono::seconds(1), true), cta::exception::Exception);
  EXPECT_THROW(drive.writeBlock("data", 4), MediaNotReady);
  EXPECT_THROW(drive.getCompression(), MediaNotReady);

  fs::resize_file(driveDir() / "ST0001.tape", 0);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_TRUE(drive.isTapeBlank());
  EXPECT_EQ(0u, drive.getPositionInfo().currentPosition);
  drive.writeBlock("data", 4);
  EXPECT_EQ(4u, drive.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));
}

TEST_F(VirtualDriveAdapterTest, PerMountByteCountersCoverTheCurrentCartridgeOnly) {
  const std::string vid = "ST0001";
  mountBlankTape(vid);

  const std::string hdr = "HDR1xxxx";
  const std::string dat = "file body";
  const uint64_t writtenBytes = 2 * (hdr.size() + dat.size());

  VirtualDriveAdapter drv(m_drive, m_lib, m_baseDir);
  drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);
  EXPECT_EQ(0u, drv.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));

  for (int i = 0; i < 2; ++i) {
    drv.writeBlock(hdr.data(), hdr.size());
    drv.writeBlock(dat.data(), dat.size());
    drv.writeSyncFileMarks(1);
  }
  // File marks take no space on the tape and are not payload, so they are not counted either.
  EXPECT_EQ(writtenBytes, drv.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));
  EXPECT_EQ(0u, drv.getTapeReadErrors().at("mountTotalReadBytesProcessed"));
  drv.unloadTape();
  remountTape(vid);

  // Reusing the drive opens a fresh session, including byte counters and position.
  drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);
  EXPECT_EQ(0u, drv.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));
  EXPECT_EQ(0u, drv.getTapeReadErrors().at("mountTotalReadBytesProcessed"));

  EXPECT_EQ(0u, drv.getPositionInfo().currentPosition);

  char hdrbuf[8] = {};
  drv.readExactBlock(hdrbuf, sizeof(hdrbuf), "HDR1");
  EXPECT_EQ(sizeof(hdrbuf), drv.getTapeReadErrors().at("mountTotalReadBytesProcessed"));
  EXPECT_EQ(0u, drv.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));
}

TEST_F(VirtualDriveAdapterTest, CompressionStatsCountTransfersSinceReset) {
  mountBlankTape("ST0001");
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeBlock("payload", 7);
  auto stats = drive.getCompression();
  EXPECT_EQ(7u, stats.fromHost);
  EXPECT_EQ(7u, stats.toTape);
  EXPECT_EQ(0u, stats.fromTape);
  EXPECT_EQ(0u, stats.toHost);
  drive.clearCompressionStats();
  drive.unloadTape();
  remountTape("ST0001");

  // Loading persisted blocks is not a tape transfer.
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  stats = drive.getCompression();
  EXPECT_EQ(0u, stats.toTape);
  EXPECT_EQ(0u, stats.fromTape);
  char buffer[7];
  drive.readExactBlock(buffer, sizeof(buffer), "payload");
  drive.writeBlock("new", 3);
  drive.clearCompressionStats();
  stats = drive.getCompression();
  EXPECT_EQ(0u, stats.fromHost);
  EXPECT_EQ(0u, stats.toTape);
  EXPECT_EQ(0u, stats.fromTape);
  EXPECT_EQ(0u, stats.toHost);
  EXPECT_EQ(7u, drive.getTapeReadErrors().at("mountTotalReadBytesProcessed"));
  EXPECT_EQ(3u, drive.getTapeWriteErrors().at("mountTotalWriteBytesProcessed"));

  drive.rewind();
  EXPECT_EQ(7, drive.readBlock(buffer, sizeof(buffer)));
  stats = drive.getCompression();
  EXPECT_EQ(0u, stats.toTape);
  EXPECT_EQ(7u, stats.fromTape);
  EXPECT_EQ(7u, stats.toHost);
}

TEST_F(VirtualDriveAdapterTest, SerialNumberIsStableAndMatchesDeviceInfo) {
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  const auto serial = drive.getSerialNumber();
  EXPECT_EQ("DFE40913AF8F", serial);
  EXPECT_EQ(serial, drive.getDeviceInfo().serialNumber);
  VirtualDriveAdapter reopened(m_drive, m_lib, m_baseDir);
  EXPECT_EQ(serial, reopened.getSerialNumber());
}

TEST_F(VirtualDriveAdapterTest, SingleWrapCoversAllLogicalPositions) {
  mountBlankTape("ST0001");
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::milliseconds(0), true);
  const auto wraps = drive.getEndOfWrapPositions();
  ASSERT_EQ(1u, wraps.size());
  EXPECT_EQ(std::numeric_limits<uint32_t>::max(), wraps.front().blockId);

  drive.writeSyncFileMarks(257);
  const auto position = drive.getPhysicalPositionInfo();
  EXPECT_EQ(0u, position.wrap);
  EXPECT_EQ(257u, position.lpos);
}

TEST_F(VirtualDriveAdapterTest, GetDriveStatusTracksReadinessAndPosition) {
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  auto status = drive.getDriveStatus();
  EXPECT_FALSE(status.ready);
  EXPECT_FALSE(status.hasTapeInPlace);
  EXPECT_FALSE(status.bot);
  EXPECT_FALSE(status.eod);

  mountBlankTape("ST0004");
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeBlock("first", 5);
  drive.writeBlock("second", 6);
  drive.rewind();
  status = drive.getDriveStatus();
  EXPECT_TRUE(status.ready);
  EXPECT_TRUE(status.hasTapeInPlace);
  EXPECT_FALSE(status.writeProtection);
  EXPECT_TRUE(status.bot);
  EXPECT_FALSE(status.eod);

  drive.fastSpaceToEOM();
  status = drive.getDriveStatus();
  EXPECT_FALSE(status.bot);
  EXPECT_TRUE(status.eod);

  drive.unloadTape();
  status = drive.getDriveStatus();
  EXPECT_FALSE(status.ready);
  EXPECT_FALSE(status.hasTapeInPlace);
  EXPECT_FALSE(status.bot);
  EXPECT_FALSE(status.eod);
}

TEST_F(VirtualDriveAdapterTest, ReportsInterruptedAppendInVolumeStatistics) {
  mountBlankTape("ST0001");
  VirtualDriveAdapter drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeBlock("a", 1);
  drive.unloadTape();

  std::ofstream(driveDir() / "ST0001.tape", std::ios::app) << "partial";
  remountTape("ST0001");
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_EQ(1u, drive.getVolumeStats().at("vtlIgnoredIncompleteBatch"));
  drive.fastSpaceToEOM();
  drive.writeBlock("b", 1);
  drive.unloadTape();

  remountTape("ST0001");
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_EQ(0u, drive.getVolumeStats().at("vtlIgnoredIncompleteBatch"));
}

}  // namespace unitTests
