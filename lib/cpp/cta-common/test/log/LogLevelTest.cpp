/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/LogLevel.hpp"

#include "common/exception/Exception.hpp"

#include <gtest/gtest.h>

namespace unitTests {

TEST(cta_log_LogLevelTest, ConfiguredNamesMatchOutput) {
  using namespace cta::log;

  const struct {
    int priority;
    std::string_view name;
  } cases[] = {
    {CRITICAL, "CRITICAL"},
    {ERROR,    "ERROR"   },
    {WARNING,  "WARNING" },
    {INFO,     "INFO"    },
    {DEBUG,    "DEBUG"   },
  };

  for (const auto& [priority, name] : cases) {
    EXPECT_EQ(priority, toLogLevel(name));
    EXPECT_EQ(name, logLevelName(priority));
  }
}

TEST(cta_log_LogLevelTest, UnknownLevel) {
  EXPECT_FALSE(cta::log::isValidLogLevel("INVALID"));
  EXPECT_THROW(cta::log::toLogLevel("INVALID"), cta::exception::Exception);
  EXPECT_TRUE(cta::log::logLevelName(5).empty());
}

}  // namespace unitTests
