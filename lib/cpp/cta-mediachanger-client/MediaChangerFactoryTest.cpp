/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "lib/cpp/cta-mediachanger-client/MediaChangerFactory.hpp"

#include "common/exception/Exception.hpp"
#include "common/log/StringLogger.hpp"
#include "lib/cpp/cta-mediachanger-client/LibrarySlotParser.hpp"

#include <gtest/gtest.h>

namespace unitTests {

TEST(MediaChangerFactory, DummySlotLogsOperatorRequests) {
  cta::log::StringLogger log("test", "test", cta::log::DEBUG);
  const cta::common::dataStructures::DriveInfo driveInfo("drive", "localhost", "library", "/dev/nst0", "dummy");
  auto changer = cta::mediachanger::createMediaChanger(driveInfo, "localhost", 0, 1, 1, log);
  const auto slot = cta::mediachanger::LibrarySlotParser::parse("dummy");

  changer->mountTapeReadOnly("VID001", slot);
  changer->mountTapeReadWrite("VID001", slot);
  changer->dismountTape("VID001", slot);

  const auto messages = log.getLog();
  EXPECT_NE(std::string::npos, messages.find("Dummy mount for read-only access"));
  EXPECT_NE(std::string::npos, messages.find("Dummy mount for read/write access"));
  EXPECT_NE(std::string::npos, messages.find("Dummy dismount"));
}

TEST(MediaChangerFactory, RejectsInvalidSlot) {
  cta::log::StringLogger log("test", "test", cta::log::DEBUG);
  const cta::common::dataStructures::DriveInfo driveInfo("drive", "localhost", "library", "/dev/nst0", "invalid");
  EXPECT_THROW(cta::mediachanger::createMediaChanger(driveInfo, "localhost", 0, 1, 1, log), cta::exception::Exception);
}

}  // namespace unitTests
