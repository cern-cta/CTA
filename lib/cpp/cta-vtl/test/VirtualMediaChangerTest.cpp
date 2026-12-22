/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "vtl/VirtualMediaChanger.hpp"

#include "common/exception/Exception.hpp"
#include "common/exception/UserError.hpp"
#include "runtime/config/ConfigLoader.hpp"
#include "tests/support/TempFile.hpp"
#include "vtl/VirtualLibraryConfig.hpp"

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
    std::ofstream(m_baseDir / "config" / m_lib / "library.toml") << "[library]\n"
                                                                 << "mount_duration_min_ms = " << mountMinMs << "\n"
                                                                 << "mount_duration_max_ms = " << mountMaxMs << "\n";
  }
};

TEST_F(VirtualMediaChangerTest, RejectsOccupiedDriveAndCleanupReleasesIt) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  std::ofstream(slotsDir() / "ST0001.tape");
  std::ofstream(slotsDir() / "ST0002.tape");
  changer.mountTape("ST0001");
  EXPECT_FALSE(fs::exists(layout.driveMountingPath(m_drive)));
  EXPECT_THROW(changer.dismountTape("ST0002"), cta::exception::Exception);
  EXPECT_THROW(changer.mountTape("ST0002"), cta::exception::Exception);
  EXPECT_TRUE(fs::exists(slotsDir() / "ST0002.tape"));
  EXPECT_TRUE(fs::exists(driveDir() / "ST0001.tape"));

  changer.dismountTape("");
  EXPECT_FALSE(fs::exists(driveDir() / ".loaded"));
  changer.mountTape("ST0002");
  EXPECT_TRUE(fs::exists(driveDir() / "ST0002.tape"));
}

TEST_F(VirtualMediaChangerTest, DistinguishesInUseAndMissingVolumes) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  const auto expectFailure = [&](const std::string& message) {
    try {
      changer.mountTape("ST0001");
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

TEST_F(VirtualMediaChangerTest, DismountPreservesBothCartridgesWhenSlotIsOccupied) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  std::ofstream(layout.slotTapePath("ST0001")) << "data";
  changer.mountTape("ST0001");
  std::ofstream(layout.slotTapePath("ST0001"));

  EXPECT_THROW(changer.dismountTape("ST0001"), cta::exception::Exception);
  EXPECT_EQ(fs::file_size(layout.slotTapePath("ST0001")), 0u);
  EXPECT_EQ(fs::file_size(layout.driveTapePath(m_drive, "ST0001")), 4u);
  EXPECT_TRUE(fs::exists(layout.driveLoadedPath(m_drive)));
}

TEST_F(VirtualMediaChangerTest, CleanupReturnsInterruptedTransportWithoutOverwritingOccupiedSlot) {
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  std::ofstream(layout.driveMountingPath(m_drive));
  std::ofstream(layout.changerTapePath("ST0001")) << "data";
  std::ofstream(layout.slotTapePath("ST0001"));

  EXPECT_THROW(changer.dismountTape(""), cta::exception::Exception);
  EXPECT_EQ(fs::file_size(layout.slotTapePath("ST0001")), 0u);
  fs::remove(layout.slotTapePath("ST0001"));

  changer.dismountTape("");
  EXPECT_FALSE(fs::exists(layout.changerTapePath("ST0001")));
  EXPECT_EQ(fs::file_size(layout.slotTapePath("ST0001")), 4u);
  EXPECT_FALSE(fs::exists(layout.driveMountingPath(m_drive)));
}

TEST_F(VirtualMediaChangerTest, NextMountRecoversAfterMountProcessIsKilled) {
  writeConfiguration(10000, 10000);
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  std::ofstream(layout.slotTapePath("ST0001"));

  // Fork without re-exec so the child uses the same temporary library as the next mount.
  ::testing::GTEST_FLAG(death_test_style) = "fast";
  ASSERT_EXIT(
    {
      cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
      auto mount = std::async(std::launch::async, [&] { changer.mountTape("ST0001"); });
      if (waitForTransport(layout.changerTapePath("ST0001"), mount)) {
        std::raise(SIGKILL);
      }
    },
    ::testing::KilledBySignal(SIGKILL),
    "");

  ASSERT_TRUE(fs::exists(layout.changerTapePath("ST0001")));
  ASSERT_TRUE(fs::exists(layout.driveMountingPath(m_drive)));
  std::ofstream(layout.slotTapePath("ST0002"));
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0}, false);
  changer.mountTape("ST0002");

  EXPECT_TRUE(fs::exists(layout.slotTapePath("ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0002")));
  EXPECT_FALSE(fs::exists(layout.driveMountingPath(m_drive)));
  EXPECT_TRUE(fs::exists(layout.driveLoadedPath(m_drive)));
}

TEST_F(VirtualMediaChangerTest, FixedMountDurationKeepsCartridgeAndLockInChanger) {
  writeConfiguration(1000, 1000);
  const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  cta::vtl::VirtualMediaChanger other("other", m_lib, m_baseDir, std::chrono::seconds {0});
  std::ofstream(layout.slotTapePath("ST0001"));
  std::ofstream(layout.slotTapePath("ST0002"));
  std::ofstream(layout.driveLoadedPath(m_drive));
  const auto start = std::chrono::steady_clock::now();
  auto mount = std::async(std::launch::async, [&] { changer.mountTape("ST0001"); });
  ASSERT_TRUE(waitForTransport(layout.changerTapePath("ST0001"), mount));
  EXPECT_FALSE(fs::exists(layout.driveLoadedPath(m_drive)));
  EXPECT_FALSE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_THROW(other.mountTape("ST0002"), cta::exception::Exception);
  cta::vtl::VirtualMediaChanger waiting("waiting", m_lib, m_baseDir, std::chrono::seconds {5}, false);
  EXPECT_NO_THROW(waiting.dismountTape(""));
  mount.get();
  EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(1000));
  EXPECT_FALSE(fs::exists(layout.changerTapePath("ST0001")));
  EXPECT_TRUE(fs::exists(layout.driveTapePath(m_drive, "ST0001")));
  EXPECT_TRUE(fs::exists(layout.slotTapePath("ST0002")));

  EXPECT_TRUE(fs::exists(layout.driveLoadedPath(m_drive)));
}

TEST_F(VirtualMediaChangerTest, RejectsInvalidMountDuration) {
  std::ofstream conf(m_baseDir / "config" / m_lib / "library.toml");
  conf << "[library]\nmount_duration_min_ms = -1\n";
  conf.close();
  EXPECT_THROW(cta::vtl::VirtualMediaChanger(m_drive, m_lib, m_baseDir, std::chrono::seconds {0}),
               cta::exception::UserError);
}

TEST_F(VirtualMediaChangerTest, RejectsReversedMountDurationRange) {
  writeConfiguration(20, 10);
  EXPECT_THROW(cta::vtl::VirtualMediaChanger(m_drive, m_lib, m_baseDir, std::chrono::seconds {0}),
               cta::exception::UserError);
}

TEST_F(VirtualMediaChangerTest, MountDurationRangeAllowsZeroMinimum) {
  writeConfiguration(0, 10);
  cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
  std::ofstream(slotsDir() / "ST0001.tape");
  EXPECT_NO_THROW(changer.mountTape("ST0001"));
  EXPECT_TRUE(fs::exists(driveDir() / "ST0001.tape"));
}

TEST_F(VirtualMediaChangerTest, ConfigurationDefaults) {
  const auto confPath = m_baseDir / "config" / m_lib / "library.toml";
  std::ofstream(confPath) << "[library]\n";
  const auto config = cta::runtime::loadFromToml<cta::vtl::VirtualLibraryFileConfig>(confPath.string());
  EXPECT_EQ(0, config.library.mount_duration_min_ms);
  EXPECT_EQ(0, config.library.mount_duration_max_ms);
}

}  // namespace unitTests
