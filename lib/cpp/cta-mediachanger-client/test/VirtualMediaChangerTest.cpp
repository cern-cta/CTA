/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger-client/simulation/VirtualMediaChanger.hpp"

#include "common/exception/Exception.hpp"
#include "common/exception/UserError.hpp"
#include "common/log/StringLogger.hpp"
#include "common/simulation/VirtualLibraryConfig.hpp"
#include "mediachanger-client/LibrarySlotParser.hpp"
#include "mediachanger-client/MediaChangerFactory.hpp"
#include "runtime/config/ConfigLoader.hpp"
#include "tests/support/TempFile.hpp"

#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <future>
#include <gtest/gtest.h>

namespace unitTests {

namespace fs = std::filesystem;

class VirtualMediaChangerTest : public ::testing::Test {
protected:
  TempFile m_tempFile;
  fs::path m_baseDir;
  const std::string m_lib = "test-lib";
  const std::string m_drive = "STRESS0001";

  void SetUp() override {
    m_baseDir = m_tempFile.path() + ".library";
    fs::create_directories(m_baseDir / "config" / m_lib);
    fs::create_directories(slotsDir());
    writeConfiguration();
  }

  void TearDown() override { fs::remove_all(m_baseDir); }

  fs::path driveDir() const { return m_baseDir / "contents" / m_lib / "drives" / m_drive; }

  fs::path slotsDir() const { return m_baseDir / "contents" / m_lib / "slots"; }

  static bool waitForTransport(const fs::path& tape, std::future<void>& mount) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
      if (fs::exists(tape)) {
        return true;
      }
      if (mount.wait_for(std::chrono::milliseconds(1)) == std::future_status::ready) {
        break;
      }
    }
    return false;
  }

  void writeConfiguration(uint32_t mountMinMs = 0, uint32_t mountMaxMs = 0) const {
    std::ofstream(m_baseDir / "config" / m_lib / "library.toml") << "[library]\nchanger_timeout_ms = 0\n"
                                                                 << "mount_duration_min_ms = " << mountMinMs << "\n"
                                                                 << "mount_duration_max_ms = " << mountMaxMs << "\n";
  }
};

TEST_F(VirtualMediaChangerTest, RejectsOccupiedDriveAndCleanupReleasesIt) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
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

TEST_F(VirtualMediaChangerTest, DistinguishesInUseAndMissingVolumes) {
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

  fs::create_directories(layout.driveDirectory("other"));
  std::ofstream(layout.driveTapePath("other", "ST0001"));
  expectFailure("volume in use");
  EXPECT_TRUE(fs::exists(layout.driveTapePath("other", "ST0001")));
}

TEST_F(VirtualMediaChangerTest, CleanupReturnsInterruptedTransportWithoutOverwritingOccupiedSlot) {
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  std::ofstream(layout.driveLockPath(m_drive));
  std::ofstream(layout.changerTapePath("ST0001")) << "data";
  std::ofstream(layout.slotTapePath("ST0001"));

  EXPECT_THROW(changer.dismountTape("", slot), cta::exception::Exception);
  EXPECT_EQ(fs::file_size(layout.slotTapePath("ST0001")), 0u);
  fs::remove(layout.slotTapePath("ST0001"));

  changer.dismountTape("", slot);
  EXPECT_FALSE(fs::exists(layout.changerTapePath("ST0001")));
  EXPECT_EQ(fs::file_size(layout.slotTapePath("ST0001")), 4u);
  EXPECT_FALSE(fs::exists(layout.driveLockPath(m_drive)));
}

#ifndef CTA_VIRTUAL_CHANGER_MARKER_LOCK
TEST_F(VirtualMediaChangerTest, CleanerCanRecoverAfterMountProcessIsKilled) {
  writeConfiguration(10000, 10000);
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  std::ofstream(layout.slotTapePath("ST0001"));

  // Fork without re-exec so the child uses the same temporary library as the cleaner.
  ::testing::GTEST_FLAG(death_test_style) = "fast";
  ASSERT_EXIT(
    {
      cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
      auto mount = std::async(std::launch::async, [&] { changer.mountTapeReadWrite("ST0001", slot); });
      if (waitForTransport(layout.changerTapePath("ST0001"), mount)) {
        std::raise(SIGKILL);
      }
    },
    ::testing::KilledBySignal(SIGKILL),
    "");

  ASSERT_TRUE(fs::exists(layout.changerTapePath("ST0001")));
  cta::mediachanger::VirtualMediaChanger cleaner(m_drive, m_lib, m_baseDir);
  cleaner.dismountTape("", slot);
  EXPECT_TRUE(fs::exists(layout.slotTapePath("ST0001")));
  EXPECT_FALSE(fs::exists(layout.driveLockPath(m_drive)));
}
#endif

TEST_F(VirtualMediaChangerTest, FixedMountDurationKeepsCartridgeAndLockInChanger) {
  writeConfiguration(1000, 1000);
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  cta::mediachanger::VirtualMediaChanger other("other", m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  std::ofstream(layout.slotTapePath("ST0001"));
  std::ofstream(layout.slotTapePath("ST0002"));
  std::ofstream(layout.driveLoadedPath(m_drive));
  const auto start = std::chrono::steady_clock::now();
  auto mount = std::async(std::launch::async, [&] { changer.mountTapeReadWrite("ST0001", slot); });
  ASSERT_TRUE(waitForTransport(layout.changerTapePath("ST0001"), mount));
  EXPECT_FALSE(fs::exists(layout.driveLoadedPath(m_drive)));
  EXPECT_FALSE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_THROW(other.mountTapeReadWrite("ST0002", slot), cta::exception::Exception);
  mount.get();
  EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(1000));
  EXPECT_FALSE(fs::exists(layout.changerTapePath("ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_TRUE(fs::exists(layout.slotTapePath("ST0002")));

  EXPECT_TRUE(fs::exists(layout.driveLoadedPath(m_drive)));
}

TEST_F(VirtualMediaChangerTest, FactoryCanSkipMountDelayAndRecoverInterruptedTransport) {
  writeConfiguration(5000, 5000);
  cta::log::StringLogger log("test", "test", cta::log::DEBUG);
  const cta::common::dataStructures::DriveInfo driveInfo(m_drive,
                                                         "localhost",
                                                         m_lib,
                                                         "virtual://" + m_baseDir.string(),
                                                         "smc0");
  auto changer =
    cta::mediachanger::createMediaChanger(driveInfo, "localhost", 0, 1, 1, log, /*simulateMountDelay=*/false);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  const cta::common::simulation::VirtualLibraryLayout layout(m_baseDir, m_lib);
  std::ofstream(layout.changerTapePath("ST0001"));

  const auto start = std::chrono::steady_clock::now();
  changer->mountTapeReadWrite("ST0001", slot);
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveLoadedPath(m_drive)));
  changer->dismountTape("ST0001", slot);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0001.tape"));
}

TEST_F(VirtualMediaChangerTest, RejectsInvalidMountDuration) {
  std::ofstream conf(m_baseDir / "config" / m_lib / "library.toml");
  conf << "[library]\nmount_duration_min_ms = -1\n";
  conf.close();
  EXPECT_THROW(cta::mediachanger::VirtualMediaChanger(m_drive, m_lib, m_baseDir), cta::exception::UserError);
}

TEST_F(VirtualMediaChangerTest, RejectsReversedMountDurationRange) {
  writeConfiguration(20, 10);
  EXPECT_THROW(cta::mediachanger::VirtualMediaChanger(m_drive, m_lib, m_baseDir), cta::exception::UserError);
}

TEST_F(VirtualMediaChangerTest, MountDurationRangeAllowsZeroMinimum) {
  writeConfiguration(0, 10);
  cta::mediachanger::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("smc0");
  std::ofstream(slotsDir() / "ST0001.tape");
  EXPECT_NO_THROW(changer.mountTapeReadWrite("ST0001", slot));
  EXPECT_TRUE(fs::exists(driveDir() / "ST0001.tape"));
}

TEST_F(VirtualMediaChangerTest, ConfigurationDefaults) {
  const auto confPath = m_baseDir / "config" / m_lib / "library.toml";
  std::ofstream(confPath) << "[library]\n";
  const auto config = cta::runtime::loadFromToml<cta::common::simulation::VirtualLibraryFileConfig>(confPath.string());
  EXPECT_EQ(0, config.library.mount_duration_min_ms);
  EXPECT_EQ(0, config.library.mount_duration_max_ms);
  EXPECT_EQ(30'000, config.library.changer_timeout_ms);
}

}  // namespace unitTests
