/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/LogContext.hpp"
#include "common/log/Param.hpp"
#include "common/log/StringLogger.hpp"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <sstream>
#include <vector>

namespace unitTests {

TEST(cta_log_JsonTest, testJsonPrinting) {
  using namespace cta::log;

  StringLogger logger("dummy", "cta_log_JsonTest", cta::log::DEBUG);
  LogContext logContext(logger);
  logger.setLogFormat("json");

  {
    cta::log::ScopedParamContainer paramsA(logContext);
    paramsA.add("ParamsA_string", "test_value_A");
    paramsA.add("ParamsA_double", 1234.5678);
    paramsA.add("ParamsA_integer", -777);
    paramsA.add("ParamsA_bool", true);
    paramsA.add("ParamsA_null", std::optional<int>());
    logContext.log(INFO, "ParamsA message");
  }

  {
    cta::log::ScopedParamContainer paramsB(logContext);
    paramsB.add("ParamsB_string", "test_value_B");
    paramsB.add("ParamsB_double", 0.0);
    paramsB.add("ParamsB_integer", 999);
    paramsB.add("ParamsB_bool", false);
    paramsB.add("ParamsB_null", std::optional<double>());
    logContext.log(INFO, "ParamsB message");
  }

  std::istringstream logs(logger.getLog());
  std::vector<std::string> logLines;
  for (std::string line; std::getline(logs, line);) {
    logLines.push_back(line);
  }

  ASSERT_EQ(2, logLines.size());

  const auto a = nlohmann::json::parse(logLines[0]);
  const auto b = nlohmann::json::parse(logLines[1]);
  for (const auto* line : {&a, &b}) {
    EXPECT_TRUE(line->at("epoch_time").is_number_float());
    EXPECT_EQ("dummy", line->at("hostname"));
    EXPECT_EQ("cta_log_JsonTest", line->at("program"));
    EXPECT_EQ("INFO", line->at("log_level"));
  }

  EXPECT_EQ("test_value_A", a.at("ParamsA_string"));
  EXPECT_EQ("test_value_B", b.at("ParamsB_string"));
  EXPECT_TRUE(a.at("ParamsA_double").is_number_float());
  EXPECT_TRUE(b.at("ParamsB_double").is_number_float());
  EXPECT_DOUBLE_EQ(1234.5678, a.at("ParamsA_double").get<double>());
  EXPECT_DOUBLE_EQ(0.0, b.at("ParamsB_double").get<double>());
  EXPECT_TRUE(a.at("ParamsA_integer").is_number_integer());
  EXPECT_TRUE(b.at("ParamsB_integer").is_number_integer());
  EXPECT_EQ(-777, a.at("ParamsA_integer"));
  EXPECT_EQ(999, b.at("ParamsB_integer"));
  EXPECT_TRUE(a.at("ParamsA_bool").get<bool>());
  EXPECT_FALSE(b.at("ParamsB_bool").get<bool>());
  EXPECT_TRUE(a.at("ParamsA_null").is_null());
  EXPECT_TRUE(b.at("ParamsB_null").is_null());
}

TEST(cta_log_JsonTest, testJsonStringEscape) {
  using namespace cta::log;

  StringLogger logger("dummy", "cta_log_JsonTest", cta::log::DEBUG);
  LogContext logContext(logger);
  logger.setLogFormat("json");

  {
    cta::log::ScopedParamContainer paramsA(logContext);
    paramsA.add("key_\"", "value_\"");
    paramsA.add("key_\\", "value_\\");
    paramsA.add("key_\b", "value_\b");
    paramsA.add("key_\n", "value_\n");
    paramsA.add("key_\f", "value_\f");
    paramsA.add("key_\r", "value_\r");
    paramsA.add("key_\t", "value_\t");
    paramsA.add("key_\x00", "value_\x00");
    paramsA.add("key_\x1f", "value_\x1f");
    paramsA.add("key_\x20", "value_\x20");  //This is a whitespace character
    logContext.log(INFO, "Testing escaped values");
  }

  const auto line = nlohmann::json::parse(logger.getLog());

  ASSERT_EQ("value_\"", line.at("key_\""));
  ASSERT_EQ("value_\\", line.at("key_\\"));
  ASSERT_EQ("value_\b", line.at("key_\b"));
  ASSERT_EQ("value_\n", line.at("key_\n"));
  ASSERT_EQ("value_\f", line.at("key_\f"));
  ASSERT_EQ("value_\r", line.at("key_\r"));
  ASSERT_EQ("value_\t", line.at("key_\t"));
  ASSERT_EQ("value_\x00", line.at("key_\x00"));
  ASSERT_EQ("value_\x1f", line.at("key_\x1f"));
  ASSERT_EQ("value_ ", line.at("key_ "));
}

}  // namespace unitTests
