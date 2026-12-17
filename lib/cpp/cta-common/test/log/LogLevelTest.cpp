/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/LogLevel.hpp"

#include "common/exception/Exception.hpp"

#include <gtest/gtest.h>

namespace unitTests {

class cta_log_LogLevelTest : public ::testing::Test {
protected:
  virtual void SetUp() {}

  virtual void TearDown() {}
};  // class cta_log_LogLevelTest

TEST_F(cta_log_LogLevelTest, toLogLevel_CRITICAL) {
  using namespace cta::log;

  ASSERT_EQ(CRITICAL, toLogLevel("CRITICAL"));
}

TEST_F(cta_log_LogLevelTest, toLogLevel_ERROR) {
  using namespace cta::log;

  ASSERT_EQ(ERROR, toLogLevel("ERROR"));
}

TEST_F(cta_log_LogLevelTest, toLogLevel_WARNING) {
  using namespace cta::log;

  ASSERT_EQ(WARNING, toLogLevel("WARNING"));
}

TEST_F(cta_log_LogLevelTest, toLogLevel_INFO) {
  using namespace cta::log;

  ASSERT_EQ(INFO, toLogLevel("INFO"));
}

TEST_F(cta_log_LogLevelTest, toLogLevel_DEBUG) {
  using namespace cta::log;

  ASSERT_EQ(DEBUG, toLogLevel("DEBUG"));
}

TEST_F(cta_log_LogLevelTest, toLogLevel_INVALID_LOG_LEVEL) {
  using namespace cta;
  using namespace cta::log;

  ASSERT_THROW(toLogLevel("toLogLevel_INVALID_LOG_LEVEL"), exception::Exception);
}

}  // namespace unitTests
