/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "tests/support/TempFile.hpp"
#include "vtl/VirtualMediaChanger.hpp"

#include <chrono>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <iomanip>

namespace unitTests {

namespace fs = std::filesystem;

class VirtualDriveFixture : public ::testing::Test {
protected:
  struct SimulationSettings {
    uint32_t maxWriteRateHz = 0;
    uint32_t maxReadRateHz = 0;
    bool persistOnFlush = true;
    double transferFailureRate = 0.0;
    double retrieveFailureRate = 0.0;
  };

  void writeConfiguration(uint64_t capacityBytes, const SimulationSettings& settings) {
    const auto confDir = m_baseDir / "config" / m_lib;
    fs::create_directories(confDir);
    std::ofstream f(confDir / "library.toml");
    f << "[library]\n";
    std::ofstream media(m_baseDir / "config" / "media-types.toml");
    media << "[[media_types]]\n"
          << "name = \"SIM_TEST\"\n"
          << "cartridge = \"GENERIC\"\n"
          << "capacity_bytes = " << capacityBytes << "\n"
          << "[media_types.simulation]\n"
          << "max_write_rate_hz = " << settings.maxWriteRateHz << "\n"
          << "max_read_rate_hz = " << settings.maxReadRateHz << "\n"
          << "persist_on_flush = " << (settings.persistOnFlush ? "true" : "false")
          << "\n"
          // The parser requires TOML float literals for these, so always print a decimal point.
          << "transfer_failure_rate = " << std::fixed << std::setprecision(6) << settings.transferFailureRate << "\n"
          << "retrieve_failure_rate = " << std::fixed << std::setprecision(6) << settings.retrieveFailureRate << "\n";
  }

  TempFile m_tempFile;
  fs::path m_baseDir;
  const std::string m_lib = "test-lib";
  const std::string m_drive = "STRESS0001";
  // 1 MB is large enough that ENOSPC is not a concern unless explicitly tested.
  static constexpr uint64_t k_defaultCapacity = 1024 * 1024;

  void SetUp() override {
    m_baseDir = m_tempFile.path() + ".library";
    fs::create_directories(m_baseDir);
    writeConfiguration(k_defaultCapacity, {});
    fs::create_directories(slotsDir());
    fs::create_directories(changerDir());
    fs::create_directories(driveDir());
  }

  void TearDown() override { fs::remove_all(m_baseDir); }

  fs::path driveDir() const { return m_baseDir / "contents" / m_lib / "drives" / m_drive; }

  fs::path slotsDir() const { return m_baseDir / "contents" / m_lib / "slots"; }

  fs::path changerDir() const { return m_baseDir / "contents" / m_lib / "changer"; }

  void writeTapeMetadata(const std::string& vid, const std::string& mediaType = "SIM_TEST") const {
    const cta::vtl::VirtualLibraryLayout layout(m_baseDir, m_lib);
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
    cta::vtl::VirtualMediaChanger changer(m_drive, m_lib, m_baseDir, std::chrono::seconds {0});
    changer.dismountTape(vid);
    changer.mountTape(vid);
  }
};

}  // namespace unitTests
