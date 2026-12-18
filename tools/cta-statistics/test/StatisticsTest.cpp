/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "tools/cta-statistics/src/Statistics.hpp"

#include <gtest/gtest.h>
#include <iomanip>
#include <limits>
#include <nlohmann/json.hpp>
#include <sstream>

namespace unitTests {

TEST(StatisticsJsonTest, EmptyStatisticsHaveNoVoRows) {
  std::ostringstream output;
  output << cta::statistics::Statistics {};
  const auto result = nlohmann::json::parse(output.str());
  EXPECT_EQ(nlohmann::json::array(), result.at("statisticsPerVo"));
  EXPECT_EQ(0, result.at("totalFiles"));
  EXPECT_EQ(0, result.at("totalBytes"));
}

TEST(StatisticsJsonTest, StreamWidthDoesNotChangeCompactOutput) {
  const cta::statistics::Statistics stats;
  std::ostringstream expected;
  expected << stats;
  for (const int width : {4, 256}) {
    std::ostringstream output;
    output << std::setw(width) << stats;
    EXPECT_EQ(expected.str(), output.str());
    EXPECT_EQ(0, output.width());
  }
}

TEST(StatisticsJsonTest, EscapesVoNamesAndPreservesUnsignedCounts) {
  cta::statistics::Statistics stats;
  cta::statistics::FileStatistics row;
  row.nbMasterFiles = 23;
  row.masterDataInBytes = std::numeric_limits<uint64_t>::max();
  const std::string name = "vo\"\\\n";
  stats.insertPerVOStatistics(name, row);
  std::ostringstream output;
  output << stats;
  const auto result = nlohmann::json::parse(output.str());
  const auto& vo = result.at("statisticsPerVo").at(0);
  EXPECT_EQ(name, vo.at("vo").get<std::string>());
  EXPECT_EQ(row.nbMasterFiles, vo.at("nbMasterFiles"));
  EXPECT_EQ(row.masterDataInBytes, vo.at("masterDataInBytes"));
  EXPECT_EQ(row.nbMasterFiles, result.at("totalFiles"));
  EXPECT_TRUE(result.at("totalBytes").is_number_unsigned());
  EXPECT_EQ(row.masterDataInBytes, result.at("totalBytes"));
}

}  // namespace unitTests
