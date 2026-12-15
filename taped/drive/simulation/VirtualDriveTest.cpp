/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "VirtualDrive.hpp"

#include "common/exception/Errnum.hpp"
#include "common/exception/Exception.hpp"
#include "common/exception/UserError.hpp"
#include "common/log/DummyLogger.hpp"
#include "common/simulation/VirtualLibraryConfig.hpp"
#include "mediachanger-client/LibrarySlotParser.hpp"
#include "mediachanger-client/MediaChangerFactory.hpp"
#include "mediachanger-client/simulation/VirtualMediaChanger.hpp"
#include "runtime/config/ConfigLoader.hpp"
#include "taped/file/LabelSession.hpp"
#include "taped/file/Structures.hpp"
#include "tests/support/TempFile.hpp"

#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <gtest/gtest.h>
#include <set>
#include <thread>

namespace unitTests {

namespace fs = std::filesystem;
using namespace cta::tape::drive;

namespace {

struct SimulationSettings {
  uint32_t mountDurationMinMs = 0;
  uint32_t mountDurationMaxMs = 0;
  uint32_t maxWriteRateHz = 0;
  uint32_t maxReadRateHz = 0;
  bool persistOnFlush = false;
};

void writeConfiguration(const fs::path& baseDir,
                        const std::string& lib,
                        uint64_t capacityBytes,
                        const SimulationSettings& settings = {}) {
  const auto confDir = baseDir / "config" / lib;
  fs::create_directories(confDir);
  std::ofstream f(confDir / "library.toml");
  f << "[library]\n"
    << "changer_timeout_ms = 0\n"
    << "mount_duration_min_ms = " << settings.mountDurationMinMs << "\n"
    << "mount_duration_max_ms = " << settings.mountDurationMaxMs << "\n";
  std::ofstream media(baseDir / "config" / "media-types.toml");
  media << "[[media_types]]\n"
        << "name = \"SIM_TEST\"\n"
        << "cartridge = \"GENERIC\"\n"
        << "capacity_bytes = " << capacityBytes << "\n"
        << "[media_types.simulation]\n"
        << "max_write_rate_hz = " << settings.maxWriteRateHz << "\n"
        << "max_read_rate_hz = " << settings.maxReadRateHz << "\n"
        << "persist_on_flush = " << (settings.persistOnFlush ? "true" : "false") << "\n";
}

}  // namespace

class VirtualDriveTest : public ::testing::Test {
protected:
  TempFile m_tempFile;
  fs::path m_baseDir;
  const std::string m_lib = "test-lib";
  const std::string m_drive = "STRESS0001";
  const std::string m_vidPrefix = "ST";
  // 1 MB is large enough that ENOSPC is not a concern unless explicitly tested.
  static constexpr uint64_t k_defaultCapacity = 1024 * 1024;

  void SetUp() override {
    m_baseDir = m_tempFile.path() + ".library";
    fs::create_directories(m_baseDir);
    writeConfiguration(m_baseDir, m_lib, k_defaultCapacity);
    fs::create_directories(slotsDir());
    fs::create_directories(changerDir());
    fs::create_directories(driveDir());
  }

  void TearDown() override { fs::remove_all(m_baseDir); }

  fs::path driveDir() const { return m_baseDir / "contents" / m_lib / "drives" / m_drive; }

  fs::path slotsDir() const { return m_baseDir / "contents" / m_lib / "slots"; }

  fs::path changerDir() const { return m_baseDir / "contents" / m_lib / "changer"; }

  void writeTapeMetadata(const std::string& vid, const std::string& mediaType = "SIM_TEST") const {
    const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
    fs::create_directories(layout.tapeConfigFile(vid).parent_path());
    std::ofstream(layout.tapeConfigFile(vid)) << "media_type = \"" << mediaType << "\"\n";
  }

  // Place an empty (blank) tape file in the drive directory, simulating a
  // completed virtual-changer mount.
  void mountBlankTape(const std::string& vid) const {
    writeTapeMetadata(vid);
    std::ofstream(driveDir() / (vid + ".tape"), std::ios::binary);
    std::ofstream(driveDir() / ".loaded");
  }

  void remountTape(const std::string& vid) const {
    cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
    const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
    changer.dismountTape(vid, slot);
    changer.mountTapeReadWrite(vid, slot);
  }
};

TEST_F(VirtualDriveTest, ChangerAndDrivePreserveTapeAcrossSessions) {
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

  VirtualDrive writer(m_drive, m_lib, m_baseDir);
  EXPECT_TRUE(writer.hasTapeInPlace());
  EXPECT_EQ(MediaState::Ready, writer.refreshDevice());
  writer.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_TRUE(writer.isTapeBlank());
  writer.writeBlock("payload", 7);
  writer.unloadTape();
  EXPECT_FALSE(writer.hasTapeInPlace());
  changer->dismountTape("", slot);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0001.tape"));

  changer->mountTapeReadOnly("ST0001", slot);
  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  reader.positionToLogicalObject(0);
  char payload[7];
  reader.readExactBlock(payload, sizeof(payload), "payload");
  EXPECT_EQ(std::string(payload, sizeof(payload)), "payload");
  reader.unloadTape();
  changer->dismountTape("ST0001", slot);
  EXPECT_EQ(MediaState::Absent, reader.refreshDevice());
}

TEST_F(VirtualDriveTest, LoadedStateSurvivesDriveObjectsAndRemounts) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  mountBlankTape("ST0001");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.unloadTape();

  VirtualDrive observer(m_drive, m_lib, m_baseDir);
  EXPECT_FALSE(observer.hasTapeInPlace());
  EXPECT_EQ(MediaState::NotReady, observer.refreshDevice());
  EXPECT_THROW(observer.waitUntilTapeLoaded(std::chrono::seconds(1), true), MediaNotReady);
  EXPECT_TRUE(fs::exists(driveDir() / "ST0001.tape"));
  EXPECT_FALSE(fs::exists(driveDir() / ".loaded"));

  changer.dismountTape("ST0001", slot);
  writeTapeMetadata("ST0002");
  std::ofstream(slotsDir() / "ST0002.tape");
  changer.mountTapeReadWrite("ST0002", slot);
  EXPECT_TRUE(drive.hasTapeInPlace());
  EXPECT_EQ(MediaState::Ready, observer.refreshDevice());
  EXPECT_NO_THROW(drive.waitUntilTapeLoaded(std::chrono::seconds(1), true));
  drive.unloadTape();
  EXPECT_FALSE(observer.hasTapeInPlace());
}

TEST_F(VirtualDriveTest, CleanupClearsOrphanedLoadedMarker) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  std::ofstream(driveDir() / ".loaded");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  EXPECT_FALSE(drive.hasTapeInPlace());
  EXPECT_EQ(MediaState::NotReady, drive.refreshDevice());
  EXPECT_THROW(drive.waitUntilTapeLoaded(std::chrono::seconds(1), true), MediaNotReady);

  changer.dismountTape("", slot);
  EXPECT_FALSE(fs::exists(driveDir() / ".loaded"));
  EXPECT_EQ(MediaState::Absent, drive.refreshDevice());
}

TEST_F(VirtualDriveTest, FailedSaveKeepsTapeLoadedForRetry) {
  mountBlankTape("ST0001");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeBlock("payload", 7);
  // A directory at the temporary output path makes saving fail even when running as root.
  fs::create_directory(driveDir() / "ST0001.tape.tmp");
  EXPECT_THROW(drive.unloadTape(), cta::exception::Exception);
  EXPECT_TRUE(drive.hasTapeInPlace());

  fs::remove(driveDir() / "ST0001.tape.tmp");
  EXPECT_NO_THROW(drive.unloadTape());
  EXPECT_FALSE(drive.hasTapeInPlace());
  remountTape("ST0001");
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  char payload[7];
  drive.readExactBlock(payload, sizeof(payload), "payload");
  EXPECT_EQ("payload", std::string(payload, sizeof(payload)));
}

TEST_F(VirtualDriveTest, ChangerRejectsOccupiedDriveAndCleanupReleasesIt) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  writeTapeMetadata("ST0001");
  std::ofstream(slotsDir() / "ST0001.tape");
  std::ofstream(slotsDir() / "ST0002.tape");
  changer.mountTapeReadWrite("ST0001", slot);
  EXPECT_TRUE(fs::exists(layout.driveLockPath(m_drive)));
  EXPECT_THROW(changer.mountTapeReadWrite("ST0002", slot), cta::exception::Exception);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0002.tape"));
  EXPECT_TRUE(fs::exists(driveDir() / "ST0001.tape"));

  changer.dismountTape("", slot);
  EXPECT_FALSE(fs::exists(driveDir() / ".loaded"));
  EXPECT_FALSE(fs::exists(layout.driveLockPath(m_drive)));
  changer.mountTapeReadWrite("ST0002", slot);
  EXPECT_TRUE(fs::exists(driveDir() / "ST0002.tape"));
}

TEST_F(VirtualDriveTest, ChangerRejectsOccupancyWithoutMatchingMarkerOrCartridge) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  writeTapeMetadata("ST0001");
  std::ofstream(slotsDir() / "ST0001.tape");
  std::ofstream(layout.driveLockPath(m_drive));
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  EXPECT_EQ(MediaState::NotReady, drive.refreshDevice());
  EXPECT_THROW(changer.dismountTape("ST0001", slot), cta::exception::Exception);
  EXPECT_THROW(changer.mountTapeReadWrite("ST0001", slot), cta::exception::Exception);
  changer.dismountTape("", slot);
  EXPECT_FALSE(fs::exists(layout.driveLockPath(m_drive)));
  EXPECT_EQ(MediaState::Absent, drive.refreshDevice());

  mountBlankTape("ST0002");
  EXPECT_THROW(changer.mountTapeReadWrite("ST0001", slot), cta::exception::Exception);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0001.tape"));
}

TEST_F(VirtualDriveTest, ChangerDistinguishesInUseAndMissingVolumes) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  const auto expectFailure = [&](const std::string& message) {
    try {
      changer.mountTapeReadOnly("ST0001", slot);
      FAIL() << "Expected mount to fail";
    } catch (const cta::exception::Exception& e) {
      EXPECT_NE(e.getMessageValue().find(message), std::string::npos);
    }
  };
  expectFailure("volume not in library");

  std::ofstream(layout.changerTapePath("ST0001"));
  expectFailure("volume in use");
  EXPECT_TRUE(fs::exists(layout.changerTapePath("ST0001")));

  fs::create_directories(layout.driveDirectory("other"));
  fs::rename(layout.changerTapePath("ST0001"), layout.driveTapePath("other", "ST0001"));
  expectFailure("volume in use");
  EXPECT_TRUE(fs::exists(layout.driveTapePath("other", "ST0001")));
}

TEST_F(VirtualDriveTest, ConstructionParsesMediaTypes) {
  EXPECT_NO_THROW(VirtualDrive(m_drive, m_lib, m_baseDir));
}

TEST_F(VirtualDriveTest, ConstructionThrowsIfConfMissing) {
  const fs::path badBase = m_baseDir / "nonexistent";
  fs::create_directories(badBase / "contents" / m_lib / "drives" / m_drive);
  EXPECT_THROW(VirtualDrive(m_drive, m_lib, badBase), cta::exception::UserError);
  EXPECT_THROW(cta::mediachanger::VirtualMediaChanger(m_drive, m_lib, badBase), cta::exception::UserError);
}

TEST_F(VirtualDriveTest, NoTapeInPlaceAfterConstruction) {
  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  EXPECT_FALSE(drv.hasTapeInPlace());
}

TEST_F(VirtualDriveTest, MissingDriveDirectoryIsAnError) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  fs::remove(driveDir());

  EXPECT_THROW(drive.refreshDevice(), fs::filesystem_error);
  EXPECT_THROW(drive.waitUntilTapeLoaded(std::chrono::milliseconds(0), true), fs::filesystem_error);
  EXPECT_THROW(changer.dismountTape("", slot), fs::filesystem_error);
  EXPECT_FALSE(fs::exists(driveDir()));
}

TEST_F(VirtualDriveTest, AmbiguousDriveContentsRequireRecovery) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  mountBlankTape("ST0001");
  mountBlankTape("ST0002");
  std::ofstream(layout.driveLockPath(m_drive));

  EXPECT_THROW(drive.refreshDevice(), cta::exception::Exception);
  EXPECT_THROW(changer.dismountTape("", slot), cta::exception::Exception);
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0002")));
  EXPECT_TRUE(fs::exists(layout.driveLockPath(m_drive)));
  EXPECT_FALSE(fs::exists(layout.changerLockPath()));
}

TEST_F(VirtualDriveTest, WaitUntilTapeLoaded_ThrowsIfNoTapeFile) {
  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  // drive directory is empty → no *.tape file
  EXPECT_THROW(drv.waitUntilTapeLoaded(std::chrono::seconds(30), true), cta::exception::Exception);
}

TEST_F(VirtualDriveTest, WaitUntilTapeLoaded_LeavesBlankTapeBlank) {
  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  mountBlankTape("ST0001");

  EXPECT_NO_THROW(drv.waitUntilTapeLoaded(std::chrono::seconds(30), true));
  EXPECT_TRUE(drv.hasTapeInPlace());

  EXPECT_TRUE(drv.isTapeBlank());
  EXPECT_EQ(0u, drv.getPositionInfo().currentPosition);
}

TEST_F(VirtualDriveTest, ExplicitLabelPersistsAcrossSessions) {
  mountBlankTape("ST0001");
  {
    VirtualDrive drive(m_drive, m_lib, m_baseDir);
    drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
    ASSERT_TRUE(drive.isTapeBlank());
    cta::tape::tapeFile::LabelSession::label(&drive, "ST0001", false);
    drive.unloadTape();
  }
  remountTape("ST0001");

  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_FALSE(drive.isTapeBlank());
  cta::tape::tapeFile::VOL1 label;
  drive.readExactBlock(&label, sizeof(label), "VOL1");
  EXPECT_EQ("ST0001", label.getVSN());
  cta::tape::tapeFile::HDR1PRELABEL prelabel;
  drive.readExactBlock(&prelabel, sizeof(prelabel), "HDR1PRELABEL");
  EXPECT_NO_THROW(drive.readFileMark("label file mark"));
}

TEST_F(VirtualDriveTest, WaitUntilTapeLoaded_ReentryGuardIsNoop) {
  VirtualDrive drv(m_drive, m_lib, m_baseDir);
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

TEST_F(VirtualDriveTest, TapeOperationsRequireAnOpenSession) {
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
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

TEST_F(VirtualDriveTest, FailedOpenLeavesNoSessionAndCanBeRetried) {
  mountBlankTape("ST0001");
  std::ofstream(driveDir() / "ST0001.tape") << "invalid cartridge";
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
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

TEST_F(VirtualDriveTest, UnloadTape_SkipsSaveIfNothingMounted) {
  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  // unloadTape() without a prior waitUntilTapeLoaded() must not throw.
  EXPECT_NO_THROW(drv.unloadTape());
  EXPECT_FALSE(drv.hasTapeInPlace());
}

TEST_F(VirtualDriveTest, DataPersistsAcrossMountCycle) {
  const std::string vid = "ST0002";
  mountBlankTape(vid);

  // Write a payload block, then save.
  {
    VirtualDrive drv(m_drive, m_lib, m_baseDir);
    drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);

    const std::string payload = "persistent data block";
    drv.writeBlock(payload.data(), payload.size());  // pos 0
    drv.unloadTape();
  }
  remountTape(vid);

  // The tape file must be non-empty after save.
  ASSERT_GT(fs::file_size(driveDir() / (vid + ".tape")), 0u);

  // Second session: reload and verify the payload survives.
  {
    VirtualDrive drv2(m_drive, m_lib, m_baseDir);
    drv2.waitUntilTapeLoaded(std::chrono::seconds(30), true);
    EXPECT_FALSE(drv2.isTapeBlank());

    char buf[64] = {};
    const ssize_t n = drv2.readBlock(buf, sizeof(buf));  // payload at pos 0
    EXPECT_EQ("persistent data block", std::string(buf, static_cast<size_t>(n)));
    // A retrieval-only session must unload even when creating a save file would fail.
    fs::create_directory(driveDir() / (vid + ".tape.tmp"));
    EXPECT_NO_THROW(drv2.unloadTape());
    EXPECT_FALSE(drv2.hasTapeInPlace());
  }
}

TEST_F(VirtualDriveTest, FlushDoesNotPersistByDefault) {
  const std::string vid = "ST0003";
  mountBlankTape(vid);  // on-disk file starts empty (blank tape)

  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);
  const std::string payload = "not yet on disk";
  drv.writeBlock(payload.data(), payload.size());
  drv.flush();

  // persistOnFlush defaults to false: flush() must not touch the on-disk file.
  EXPECT_EQ(0u, fs::file_size(driveDir() / (vid + ".tape")));
}

TEST_F(VirtualDriveTest, FlushPersistsWhenPersistOnFlushEnabled) {
  writeConfiguration(m_baseDir, m_lib, k_defaultCapacity, {.persistOnFlush = true});
  const std::string vid = "ST0004";
  mountBlankTape(vid);

  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);
  const std::string payload = "on disk immediately";
  drv.writeBlock(payload.data(), payload.size());
  drv.flush();

  // persistOnFlush=true: the write must already be durable before unloadTape() runs.
  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.waitUntilTapeLoaded(std::chrono::seconds(30), true);
  std::string persisted(payload.size(), '\0');
  reader.readExactBlock(persisted.data(), persisted.size(), "flushed payload");
  EXPECT_EQ(payload, persisted);

  // Successful flushes leave no pending changes, including after zero-count file mark writes.
  fs::create_directory(driveDir() / (vid + ".tape.tmp"));
  drv.writeSyncFileMarks(0);
  drv.writeImmediateFileMarks(0);
  EXPECT_NO_THROW(drv.flush());
  EXPECT_NO_THROW(drv.unloadTape());
}

TEST_F(VirtualDriveTest, FileMarkWritesPersistAfterSuccessfulFlush) {
  writeConfiguration(m_baseDir, m_lib, k_defaultCapacity, {.persistOnFlush = true});
  const std::string vid = "ST0004";
  mountBlankTape(vid);

  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeSyncFileMarks(1);
  drive.flush();
  drive.writeImmediateFileMarks(1);
  drive.unloadTape();

  remountTape(vid);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  EXPECT_NO_THROW(drive.readFileMark("synchronous file mark"));
  EXPECT_NO_THROW(drive.readFileMark("immediate file mark"));
}

TEST_F(VirtualDriveTest, MediaTypeCapacityIsApplied) {
  // Leave 20 bytes free, then attempt a write that exceeds the remaining capacity.
  writeConfiguration(m_baseDir, m_lib, 100);
  mountBlankTape("ST0003");

  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);

  drv.writeBlock(std::array<char, 80> {}.data(), 80);

  const std::string big(25, 'X');
  try {
    drv.writeBlock(big.data(), big.size());
    FAIL() << "Expected ENOSPC";
  } catch (const cta::exception::Errnum& e) {
    EXPECT_EQ(ENOSPC, e.errorNumber());
  }
}

TEST_F(VirtualDriveTest, FixedMountDurationKeepsCartridgeAndLockInChanger) {
  writeConfiguration(m_baseDir, m_lib, k_defaultCapacity, {.mountDurationMinMs = 1000, .mountDurationMaxMs = 1000});
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  cta::mediachanger::VirtualMediaChanger other("other", m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  writeTapeMetadata("ST0001");
  std::ofstream(layout.slotTapePath("ST0001"));
  std::ofstream(layout.slotTapePath("ST0002"));
  std::ofstream(layout.driveLoadedPath(m_drive));
  const auto start = std::chrono::steady_clock::now();
  auto mount = std::async(std::launch::async, [&] { changer.mountTapeReadWrite("ST0001", slot); });
  // Observe the intermediate state rather than relying on a fixed scheduling delay.
  const auto deadline = start + std::chrono::seconds(5);
  while (!fs::exists(layout.changerTapePath("ST0001"))
         && mount.wait_for(std::chrono::milliseconds(0)) != std::future_status::ready
         && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_TRUE(fs::exists(layout.changerTapePath("ST0001")));
  EXPECT_TRUE(fs::exists(layout.changerLockPath()));
  EXPECT_FALSE(fs::exists(layout.driveLoadedPath(m_drive)));
  EXPECT_FALSE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_THROW(other.mountTapeReadWrite("ST0002", slot), cta::exception::Exception);
  mount.get();
  EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(1000));
  EXPECT_FALSE(fs::exists(layout.changerLockPath()));
  EXPECT_FALSE(fs::exists(layout.changerTapePath("ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_TRUE(fs::exists(layout.slotTapePath("ST0002")));

  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  EXPECT_NO_THROW(drive.waitUntilTapeLoaded(std::chrono::milliseconds(0), true));
}

TEST_F(VirtualDriveTest, ChangerRejectsInvalidMountDuration) {
  std::ofstream conf(m_baseDir / "config" / m_lib / "library.toml");
  conf << "[library]\nmount_duration_min_ms = -1\n";
  conf.close();
  EXPECT_THROW(cta::mediachanger::VirtualMediaChanger(m_drive, m_lib, m_baseDir), cta::exception::UserError);
}

TEST_F(VirtualDriveTest, ChangerRejectsReversedMountDurationRange) {
  writeConfiguration(m_baseDir, m_lib, k_defaultCapacity, {.mountDurationMinMs = 20, .mountDurationMaxMs = 10});
  EXPECT_THROW(cta::mediachanger::VirtualMediaChanger(m_drive, m_lib, m_baseDir), cta::exception::UserError);
}

TEST_F(VirtualDriveTest, MountDurationRangeAllowsZeroMinimum) {
  writeConfiguration(m_baseDir, m_lib, k_defaultCapacity, {.mountDurationMaxMs = 10});
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  writeTapeMetadata("ST0001");
  std::ofstream(slotsDir() / "ST0001.tape");
  EXPECT_NO_THROW(changer.mountTapeReadWrite("ST0001", slot));
  EXPECT_TRUE(fs::exists(driveDir() / "ST0001.tape"));
}

TEST_F(VirtualDriveTest, ConfigurationDefaults) {
  const auto confPath = m_baseDir / "config" / m_lib / "library.toml";
  std::ofstream(confPath) << "[library]\n";
  const auto config = cta::runtime::loadFromToml<cta::common::simulation::VirtualLibraryFileConfig>(confPath.string());
  EXPECT_EQ(0, config.library.mount_duration_min_ms);
  EXPECT_EQ(0, config.library.mount_duration_max_ms);
  EXPECT_EQ(30'000, config.library.changer_timeout_ms);
  const auto mediaPath = m_baseDir / "config" / "media-types.toml";
  std::ofstream(mediaPath) << "[[media_types]]\nname = \"SIM_TEST\"\ncartridge = \"GENERIC\"\ncapacity_bytes = 1024\n";
  const auto media = cta::runtime::loadFromToml<cta::common::simulation::VirtualMediaTypesConfig>(mediaPath.string());
  ASSERT_EQ(1, media.media_types.size());
  EXPECT_EQ(0, media.media_types[0].simulation.max_write_rate_hz);
  EXPECT_EQ(0, media.media_types[0].simulation.max_read_rate_hz);
  EXPECT_FALSE(media.media_types[0].simulation.persist_on_flush);
}

TEST_F(VirtualDriveTest, DriveRejectsDuplicateMediaTypeNames) {
  std::ofstream conf(m_baseDir / "config" / "media-types.toml", std::ios::app);
  conf << R"(
[[media_types]]
name = "SIM_TEST"
cartridge = "GENERIC"
capacity_bytes = 1024
)";
  conf.close();
  EXPECT_THROW(VirtualDrive(m_drive, m_lib, m_baseDir), cta::exception::UserError);
}

TEST_F(VirtualDriveTest, MediaConfigReportsNestedValidationWithSourcePath) {
  const auto confPath = m_baseDir / "config" / "media-types.toml";
  std::ofstream(confPath) << "[[media_types]]\n";
  try {
    VirtualDrive drive(m_drive, m_lib, m_baseDir);
    FAIL() << "Expected invalid media type to be rejected";
  } catch (const cta::exception::UserError& e) {
    const auto message = e.getMessageValue();
    EXPECT_NE(message.find(confPath.string()), std::string::npos);
    for (const auto* field : {"name", "cartridge", "capacity_bytes"}) {
      EXPECT_NE(message.find(std::string("media_types[0].") + field), std::string::npos);
    }
  }
}

TEST_F(VirtualDriveTest, CartridgeMetadataSelectsTypeIndependentlyOfVid) {
  std::ofstream conf(m_baseDir / "config" / "media-types.toml", std::ios::app);
  conf << "\n[[media_types]]\nname = \"SMALL\"\ncartridge = \"GENERIC\"\ncapacity_bytes = 4\n";
  conf.close();
  mountBlankTape("ABC123");
  writeTapeMetadata("ABC123", "SMALL");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::milliseconds(0), true);
  EXPECT_THROW(drive.writeBlock("payload", 7), cta::exception::Errnum);
}

TEST_F(VirtualDriveTest, MissingOrUnknownCartridgeMetadataIsRejected) {
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  mountBlankTape("ABC123");
  fs::remove(layout.tapeConfigFile("ABC123"));
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  EXPECT_THROW(drive.waitUntilTapeLoaded(std::chrono::milliseconds(0), true), cta::exception::UserError);
  writeTapeMetadata("ABC123", "UNKNOWN");
  try {
    drive.waitUntilTapeLoaded(std::chrono::milliseconds(0), true);
    FAIL() << "Expected unknown media type to be rejected";
  } catch (const cta::exception::UserError& e) {
    EXPECT_NE(e.getMessageValue().find("UNKNOWN"), std::string::npos);
    EXPECT_NE(e.getMessageValue().find(layout.tapeConfigFile("ABC123").string()), std::string::npos);
  }
}

TEST_F(VirtualDriveTest, TransferRateCeilingsSleepOncePerFile) {
  // 50 files/s on both directions, i.e. 20 ms per file. The throttle sleeps before every HDR1
  // except the first one on a cartridge, so n files cost at least (n-1) intervals. Asserting only
  // the lower bound keeps this independent of how slow the machine running it is.
  constexpr uint32_t rateHz = 50;
  constexpr int files = 4;
  constexpr auto minInterval = std::chrono::milliseconds(1000 / rateHz);
  const auto expected = (files - 1) * minInterval;

  writeConfiguration(m_baseDir, m_lib, k_defaultCapacity, {.maxWriteRateHz = rateHz, .maxReadRateHz = rateHz});
  const std::string vid = m_vidPrefix + "00001";
  mountBlankTape(vid);

  const std::string hdr = "HDR1xxxx";
  const std::string dat = "file body";

  {
    VirtualDrive drv(m_drive, m_lib, m_baseDir);
    drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);

    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < files; ++i) {
      drv.writeBlock(hdr.data(), hdr.size());
      drv.writeBlock(dat.data(), dat.size());
      drv.writeSyncFileMarks(1);
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_GE(elapsed, expected) << "write throttle did not sleep once per file";
    drv.unloadTape();
  }
  remountTape(vid);

  {
    VirtualDrive drv(m_drive, m_lib, m_baseDir);
    drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);

    // The label blocks go through readExactBlock, which is where the read throttle lives.
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < files; ++i) {
      char hdrbuf[8] = {};
      drv.readExactBlock(hdrbuf, sizeof(hdrbuf), "HDR1");
      char datbuf[64] = {};
      drv.readBlock(datbuf, sizeof(datbuf));
      drv.readFileMark("FM");
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_GE(elapsed, expected) << "read throttle did not sleep once per file";
  }
}

TEST_F(VirtualDriveTest, PerMountByteCountersCoverTheCurrentCartridgeOnly) {
  const std::string vid = m_vidPrefix + "00001";
  mountBlankTape(vid);

  const std::string hdr = "HDR1xxxx";
  const std::string dat = "file body";
  const uint64_t writtenBytes = 2 * (hdr.size() + dat.size());

  VirtualDrive drv(m_drive, m_lib, m_baseDir);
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

TEST_F(VirtualDriveTest, CompressionStatsCountTransfersSinceReset) {
  mountBlankTape("ST0001");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.waitUntilTapeLoaded(std::chrono::seconds(1), true);
  drive.writeBlock("payload", 7);
  auto stats = drive.getCompression();
  EXPECT_EQ(7u, stats.fromHost);
  EXPECT_EQ(7u, stats.toTape);
  EXPECT_EQ(0u, stats.fromTape);
  EXPECT_EQ(0u, stats.toHost);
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

TEST_F(VirtualDriveTest, SerialNumberIsStableAndMatchesDeviceInfo) {
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  const auto serial = drive.getSerialNumber();
  EXPECT_EQ("DFE40913AF8F", serial);
  EXPECT_EQ(serial, drive.getDeviceInfo().serialNumber);
  VirtualDrive reopened(m_drive, m_lib, m_baseDir);
  EXPECT_EQ(serial, reopened.getSerialNumber());
}

TEST_F(VirtualDriveTest, ScaleDriveSerialNumbersRemainDistinctWithinHeaderWidth) {
  std::set<std::string> serials;
  for (unsigned int library = 1; library <= 4; ++library) {
    for (unsigned int index = 0; index < 25; ++index) {
      const auto libraryName = "SIM_LIB_" + std::to_string(library);
      const auto driveName = "virtual-" + libraryName + "-" + std::to_string(index);
      VirtualDrive drive(driveName, libraryName, m_baseDir);
      const auto serial = drive.getSerialNumber();
      EXPECT_EQ(12u, serial.size());
      EXPECT_TRUE(serials.insert(serial).second) << driveName;
    }
  }
}

TEST_F(VirtualDriveTest, GetDriveStatusTracksReadinessAndPosition) {
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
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

TEST_F(VirtualDriveTest, MultipleBlocksAndFilemarksRoundTrip) {
  const std::string vid = "ST0005";
  mountBlankTape(vid);

  // Write [HDR1 | data | FM | HDR1 | data | FM] and reload.
  {
    VirtualDrive drv(m_drive, m_lib, m_baseDir);
    drv.waitUntilTapeLoaded(std::chrono::seconds(30), true);

    const std::string hdr = "HDR1xxxx";
    const std::string dat = "file body";
    drv.writeBlock(hdr.data(), hdr.size());
    drv.writeBlock(dat.data(), dat.size());
    drv.writeSyncFileMarks(1);
    drv.writeBlock(hdr.data(), hdr.size());
    drv.writeBlock(dat.data(), dat.size());
    drv.writeSyncFileMarks(1);
    drv.unloadTape();
  }
  remountTape(vid);

  {
    VirtualDrive drv2(m_drive, m_lib, m_baseDir);
    drv2.waitUntilTapeLoaded(std::chrono::seconds(30), true);

    char buf[64] = {};
    drv2.readBlock(buf, sizeof(buf));                    // HDR1
    const ssize_t n = drv2.readBlock(buf, sizeof(buf));  // data
    EXPECT_EQ("file body", std::string(buf, static_cast<size_t>(n)));
    EXPECT_NO_THROW(drv2.readFileMark("test"));  // FM
  }
}

}  // namespace unitTests
