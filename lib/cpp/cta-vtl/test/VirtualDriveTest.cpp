/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "vtl/VirtualDrive.hpp"

#include "common/exception/Errnum.hpp"
#include "common/exception/UserError.hpp"
#include "runtime/config/ConfigLoader.hpp"
#include "tests/support/VirtualDriveFixture.hpp"

#include <chrono>
#include <fstream>
#include <gtest/gtest.h>
#include <limits>
#include <set>

namespace unitTests {

using cta::vtl::VirtualDrive;
using VirtualDriveTest = VirtualDriveFixture;

TEST_F(VirtualDriveTest, ConstructionThrowsIfConfMissing) {
  const fs::path badBase = m_baseDir / "nonexistent";
  fs::create_directories(badBase / "contents" / m_lib / "drives" / m_drive);
  EXPECT_THROW(VirtualDrive(m_drive, m_lib, badBase), cta::exception::UserError);
  EXPECT_THROW(cta::vtl::VirtualMediaChanger(m_drive, m_lib, badBase, std::chrono::seconds {0}),
               cta::exception::UserError);
}

TEST_F(VirtualDriveTest, MissingDriveDirectoryIsAnError) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  fs::remove(driveDir());

  EXPECT_THROW(drive.cartridgeState(), fs::filesystem_error);
  EXPECT_THROW(drive.openTape(), fs::filesystem_error);
  EXPECT_THROW(changer.dismountTape(""), fs::filesystem_error);
  EXPECT_FALSE(fs::exists(driveDir()));
}

TEST_F(VirtualDriveTest, AmbiguousDriveContentsRequireRecovery) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  mountBlankTape("ST0001");
  mountBlankTape("ST0002");
  std::ofstream(layout.driveMountingPath(m_drive));

  EXPECT_THROW(drive.cartridgeState(), cta::exception::Exception);
  EXPECT_THROW(changer.dismountTape(""), cta::exception::Exception);
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0002")));
  EXPECT_TRUE(fs::exists(layout.driveMountingPath(m_drive)));
}

TEST_F(VirtualDriveTest, UnloadTape_SkipsSaveIfNothingMounted) {
  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  EXPECT_NO_THROW(drv.unloadTape());
  EXPECT_FALSE(drv.hasTapeInPlace());
}

TEST_F(VirtualDriveTest, UnchangedCartridgeUnloadsWithoutSaving) {
  const std::string vid = "ST0002";
  mountBlankTape(vid);

  {
    VirtualDrive drv(m_drive, m_lib, m_baseDir);
    drv.openTape();

    const std::string payload = "persistent data block";
    drv.writeBlock(payload.data(), payload.size());  // pos 0
    drv.unloadTape();
  }
  remountTape(vid);

  {
    VirtualDrive drv2(m_drive, m_lib, m_baseDir);
    drv2.openTape();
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

TEST_F(VirtualDriveTest, RejectsBlockSizeBeyondCartridgeFileBeforeAllocating) {
  mountBlankTape("ST0001");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.openTape();
  drive.writeBlock("payload", 7);
  drive.unloadTape();
  remountTape("ST0001");

  const auto path = driveDir() / "ST0001.tape";
  {
    // Corrupt the first block size after the file and batch headers, leaving the payload intact.
    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    file.seekp(2 * sizeof(uint32_t) + 2 * sizeof(uint64_t));
    const uint64_t size = std::numeric_limits<uint64_t>::max();
    file.write(reinterpret_cast<const char*>(&size), sizeof(size));
    ASSERT_TRUE(file);
  }

  try {
    drive.openTape();
    FAIL() << "Expected corrupt block size to be rejected";
  } catch (const cta::exception::Exception& e) {
    EXPECT_NE(e.getMessageValue().find("block size exceeds remaining data"), std::string::npos);
    EXPECT_NE(e.getMessageValue().find(path.string()), std::string::npos);
  }
}

TEST_F(VirtualDriveTest, FlushDefersPersistenceUntilUnloadWhenDisabled) {
  writeConfiguration(k_defaultCapacity, {.saveTapeOnFlush = false});
  const std::string vid = "ST0003";
  mountBlankTape(vid);  // on-disk file starts empty (blank tape)

  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  drv.openTape();
  const std::string payload = "not yet on disk";
  drv.writeBlock(payload.data(), payload.size());
  drv.flush();

  const auto path = driveDir() / (vid + ".tape");
  EXPECT_EQ(0u, fs::file_size(path));
  drv.unloadTape();
  EXPECT_GT(fs::file_size(path), 0u);
}

TEST_F(VirtualDriveTest, FlushSavesTapeWhenEnabled) {
  writeConfiguration(k_defaultCapacity, {.saveTapeOnFlush = true});
  const std::string vid = "ST0004";
  mountBlankTape(vid);

  VirtualDrive drv(m_drive, m_lib, m_baseDir);
  drv.openTape();
  const std::string payload = "on disk immediately";
  drv.writeBlock(payload.data(), payload.size());
  drv.flush();

  // A second drive can read the saved data before unload.
  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.openTape();
  std::string persisted(payload.size(), '\0');
  reader.readExactBlock(persisted.data(), persisted.size(), "flushed payload");
  EXPECT_EQ(payload, persisted);

  // Successful flushes leave no pending changes, including after zero-count file mark writes.
  const auto path = driveDir() / (vid + ".tape");
  const auto savedSize = fs::file_size(path);
  drv.writeFileMarks(0);
  drv.flush();
  drv.unloadTape();
  EXPECT_EQ(savedSize, fs::file_size(path));
}

TEST_F(VirtualDriveTest, AppendsFileMarksAfterSuccessfulFlush) {
  writeConfiguration(k_defaultCapacity, {.saveTapeOnFlush = true});
  const std::string vid = "ST0004";
  mountBlankTape(vid);

  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.openTape();
  drive.writeFileMarks(1);
  drive.flush();

  // Appending must preserve the original file even when a full rewrite would produce the same tape.
  const auto path = driveDir() / (vid + ".tape");
  fs::create_hard_link(path, driveDir() / "original");
  drive.writeFileMarks(1);
  drive.unloadTape();
  EXPECT_TRUE(fs::equivalent(path, driveDir() / "original"));

  remountTape(vid);
  drive.openTape();
  EXPECT_NO_THROW(drive.readFileMark("flushed file mark"));
  EXPECT_NO_THROW(drive.readFileMark("file mark written after flush"));
}

TEST_F(VirtualDriveTest, OverwritesSavedBlockWithoutChangingBlockCount) {
  mountBlankTape("ST0001");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.openTape();
  drive.writeFileMarks(1);
  drive.writeBlock("a", 1);
  drive.flush();

  drive.positionToLogicalObject(1);
  drive.writeBlock("b", 1);
  drive.flush();

  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.openTape();
  reader.readFileMark("preserved file mark");
  char data;
  reader.readExactBlock(&data, 1, "replacement");
  EXPECT_EQ('b', data);
  EXPECT_TRUE(reader.isAtEOD());
}

TEST_F(VirtualDriveTest, FileMarkOverwriteSurvivesSubsequentAppend) {
  mountBlankTape("ST0001");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.openTape();
  drive.writeBlock("a", 1);
  drive.unloadTape();

  remountTape("ST0001");
  drive.openTape();
  drive.writeFileMarks(1);
  drive.writeBlock("b", 1);
  drive.flush();

  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.openTape();
  reader.readFileMark("replacement");
  char data;
  reader.readExactBlock(&data, 1, "appended block");
  EXPECT_EQ('b', data);
  EXPECT_TRUE(reader.isAtEOD());
}

TEST_F(VirtualDriveTest, RecoversOnlyCompleteBatchesAndReplacesInterruptedTailOnAppend) {
  mountBlankTape("ST0001");
  const auto path = driveDir() / "ST0001.tape";
  VirtualDrive writer(m_drive, m_lib, m_baseDir);
  writer.openTape();
  writer.writeBlock("a", 1);
  writer.flush();
  const auto committed = fs::file_size(path);
  const std::string payload(1024, 'x');
  writer.writeBlock(payload.data(), payload.size());
  writer.writeFileMarks(1);
  writer.flush();
  const auto end = fs::file_size(path);

  // Interrupt the commit marker, payload and batch header respectively.
  for (const auto length : {end - 1, committed + payload.size() / 2, committed + 1}) {
    fs::resize_file(path, length);
    VirtualDrive reader(m_drive, m_lib, m_baseDir);
    reader.openTape();
    char data;
    reader.readExactBlock(&data, 1, "committed block");
    EXPECT_EQ('a', data);
    EXPECT_TRUE(reader.isAtEOD());
    EXPECT_EQ(length, fs::file_size(path));
  }

  VirtualDrive recovered(m_drive, m_lib, m_baseDir);
  recovered.openTape();
  recovered.spaceToEOM();
  recovered.writeFileMarks(1);
  recovered.flush();
  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.openTape();
  reader.positionToLogicalObject(1);
  reader.readFileMark("new batch");
  EXPECT_TRUE(reader.isAtEOD());
}

TEST_F(VirtualDriveTest, RejectsCorruptFinalBatch) {
  mountBlankTape("ST0001");
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.openTape();
  drive.writeFileMarks(1);
  drive.flush();
  const auto path = driveDir() / "ST0001.tape";
  const auto start = fs::file_size(path);
  drive.writeBlock("data", 4);
  drive.flush();

  const auto expectCorruption = [&](std::streamoff offset, const char* diagnostic) {
    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    char original;
    file.seekg(offset).get(original);
    ASSERT_TRUE(file);
    file.seekp(offset).put(original ^ 0x40).flush();
    ASSERT_TRUE(file);

    VirtualDrive reader(m_drive, m_lib, m_baseDir);
    try {
      reader.openTape();
      ADD_FAILURE() << "Expected " << diagnostic;
    } catch (const cta::exception::Exception& e) {
      EXPECT_NE(e.getMessageValue().find(diagnostic), std::string::npos) << e.getMessageValue();
    }
    file.seekp(offset).put(original).flush();
    ASSERT_TRUE(file);
  };

  expectCorruption(static_cast<std::streamoff>(fs::file_size(path) - 1), "invalid batch commit marker");
  // Increasing the length must not disguise a corrupt batch as an interrupted append.
  expectCorruption(static_cast<std::streamoff>(start), "invalid batch header");
}

TEST_F(VirtualDriveTest, FailedAppendKeepsPendingBlocksForRetry) {
  mountBlankTape("ST0001");
  const auto path = driveDir() / "ST0001.tape";
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  drive.openTape();
  drive.writeFileMarks(1);
  drive.flush();
  drive.writeBlock("b", 1);

  fs::rename(path, driveDir() / "saved");
  EXPECT_THROW(drive.flush(), cta::exception::Exception);
  fs::rename(driveDir() / "saved", path);
  drive.flush();
  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.openTape();
  reader.readFileMark("first batch");
  char data;
  reader.readExactBlock(&data, 1, "retried batch");
  EXPECT_EQ('b', data);
  EXPECT_TRUE(reader.isAtEOD());
}

TEST_F(VirtualDriveTest, RemountUsesCurrentMediaCapacity) {
  mountBlankTape("ST0001");
  VirtualDrive writer(m_drive, m_lib, m_baseDir);
  writer.openTape();
  writer.writeBlock("abc", 3);
  writer.writeFileMarks(1);
  writer.writeBlock("de", 2);
  writer.unloadTape();
  remountTape("ST0001");

  writeConfiguration(2, {});
  VirtualDrive tooSmall(m_drive, m_lib, m_baseDir);
  try {
    tooSmall.openTape();
    FAIL() << "Expected the tape to exceed the configured capacity";
  } catch (const cta::exception::UserError& e) {
    const auto message = e.getMessageValue();
    EXPECT_NE(message.find("ST0001"), std::string::npos);
    EXPECT_NE(message.find("contains 5 bytes"), std::string::npos);
    EXPECT_NE(message.find("capacity of 2 bytes"), std::string::npos);
    EXPECT_NE(message.find("capacity_bytes"), std::string::npos);
  }

  writeConfiguration(6, {});
  VirtualDrive reader(m_drive, m_lib, m_baseDir);
  reader.openTape();
  reader.spaceToEOM();
  reader.writeBlock("f", 1);
  EXPECT_THROW(reader.writeBlock("g", 1), cta::exception::Errnum);
}

TEST_F(VirtualDriveTest, MediaTypeConfigurationDefaults) {
  const auto mediaPath = m_baseDir / "config" / "media-types.toml";
  std::ofstream(mediaPath) << "[[media_types]]\nname = \"SIM_TEST\"\ncartridge = \"GENERIC\"\ncapacity_bytes = 1024\n";
  const auto media = cta::runtime::loadFromToml<cta::vtl::VirtualMediaTypesConfig>(mediaPath.string());
  ASSERT_EQ(1, media.media_types.size());
  EXPECT_EQ(0, media.media_types[0].simulation.max_write_rate_hz);
  EXPECT_EQ(0, media.media_types[0].simulation.max_read_rate_hz);
  EXPECT_TRUE(media.media_types[0].simulation.save_tape_on_flush);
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
  drive.openTape();
  EXPECT_THROW(drive.writeBlock("payload", 7), cta::exception::Errnum);
}

TEST_F(VirtualDriveTest, MissingOrUnknownCartridgeMetadataIsRejected) {
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  mountBlankTape("ABC123");
  fs::remove(layout.tapeConfigFile("ABC123"));
  VirtualDrive drive(m_drive, m_lib, m_baseDir);
  EXPECT_THROW(drive.openTape(), cta::exception::UserError);
  writeTapeMetadata("ABC123", "UNKNOWN");
  try {
    drive.openTape();
    FAIL() << "Expected unknown media type to be rejected";
  } catch (const cta::exception::UserError& e) {
    EXPECT_NE(e.getMessageValue().find("UNKNOWN"), std::string::npos);
    EXPECT_NE(e.getMessageValue().find(layout.tapeConfigFile("ABC123").string()), std::string::npos);
  }
}

TEST_F(VirtualDriveTest, TransferRateCeilingsSleepOncePerFile) {
  // The first file has no delay. Check only the lower bound because the test runner can add delays.
  constexpr uint32_t rateHz = 50;
  constexpr int files = 4;
  constexpr auto minInterval = std::chrono::milliseconds(1000 / rateHz);
  const auto expected = (files - 1) * minInterval;

  writeConfiguration(k_defaultCapacity, {.maxWriteRateHz = rateHz, .maxReadRateHz = rateHz});
  const std::string vid = "ST0001";
  mountBlankTape(vid);

  constexpr size_t kAnsiLabelSize = 80;
  std::string hdr = "HDR1";
  hdr.resize(kAnsiLabelSize, ' ');
  const std::string dat = "file body";

  {
    VirtualDrive drv(m_drive, m_lib, m_baseDir);
    drv.openTape();

    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < files; ++i) {
      drv.writeBlock(hdr.data(), hdr.size());
      drv.writeBlock(dat.data(), dat.size());
      drv.writeFileMarks(1);
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_GE(elapsed, expected) << "write throttle did not sleep once per file";
    drv.unloadTape();
  }
  remountTape(vid);

  {
    VirtualDrive drv(m_drive, m_lib, m_baseDir);
    drv.openTape();

    // The label blocks go through readExactBlock, which is where the read throttle lives.
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < files; ++i) {
      char hdrbuf[kAnsiLabelSize] = {};
      drv.readExactBlock(hdrbuf, sizeof(hdrbuf), "HDR1");
      char datbuf[64] = {};
      drv.readBlock(datbuf, sizeof(datbuf));
      drv.readFileMark("FM");
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_GE(elapsed, expected) << "read throttle did not sleep once per file";
  }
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

}  // namespace unitTests
