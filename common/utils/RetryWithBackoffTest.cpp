/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/utils/RetryWithBackoff.hpp"

#include "common/log/DummyLogger.hpp"
#include "common/log/LogContext.hpp"
#include "common/log/StringLogger.hpp"

#include <chrono>
#include <gtest/gtest.h>

namespace cta::utils {
namespace {

class RetryWithBackoffTest : public ::testing::Test {
protected:
  cta::log::DummyLogger m_logger {"dummy", "retryWithBackoffTest"};
  cta::log::LogContext m_lc {m_logger};
  // Real but negligible sleeps: the retry count is what the retry logic keys on.
  const BackoffPolicy m_twoRetries {.maxRetries = 2, .initialDelay = std::chrono::milliseconds(1)};
};

TEST_F(RetryWithBackoffTest, SucceedsFirstAttemptWithoutRetrying) {
  int attempts = 0;
  retryWithBackoff([&] { ++attempts; }, m_twoRetries, m_lc, "test");
  ASSERT_EQ(1, attempts);
}

TEST_F(RetryWithBackoffTest, RetriesAfterEachFailureThenSucceeds) {
  int attempts = 0;
  retryWithBackoff(
    [&] {
      if (++attempts < 3) {
        throw cta::exception::Exception("transient failure");
      }
    },
    m_twoRetries,
    m_lc,
    "test");
  // The initial attempt plus one per retry: the third attempt succeeds.
  ASSERT_EQ(3, attempts);
}

TEST_F(RetryWithBackoffTest, RethrowsTheLastExceptionOnceAttemptsAreExhausted) {
  int attempts = 0;
  ASSERT_THROW(retryWithBackoff(
                 [&] {
                   ++attempts;
                   throw cta::exception::Exception("persistent failure " + std::to_string(attempts));
                 },
                 m_twoRetries,
                 m_lc,
                 "test"),
               cta::exception::Exception);
  // The initial attempt + maxRetries, then the LAST exception propagates.
  ASSERT_EQ(3, attempts);
  // Zero retries means a single attempt whose exception propagates untouched.
  try {
    retryWithBackoff([&] { throw cta::exception::Exception("persistent failure again"); },
                     {.maxRetries = 0, .initialDelay = std::chrono::milliseconds(1)},
                     m_lc,
                     "test");
    FAIL() << "expected cta::exception::Exception";
  } catch (const cta::exception::Exception& ex) {
    ASSERT_EQ("persistent failure again", ex.getMessageValue());
  }
}

TEST_F(RetryWithBackoffTest, NonCtaExceptionPropagatesWithoutRetrying) {
  // Only cta::exception::Exception marks an attempt as retryable: anything else is a programming
  // error and must surface immediately, not after the full backoff schedule.
  int attempts = 0;
  ASSERT_THROW(retryWithBackoff(
                 [&] {
                   ++attempts;
                   throw std::runtime_error("not a CTA exception");
                 },
                 m_twoRetries,
                 m_lc,
                 "test"),
               std::runtime_error);
  ASSERT_EQ(1, attempts);
}

TEST_F(RetryWithBackoffTest, DelaysGrowByTheMultiplier) {
  // The schedule is observable from the retry warnings: with initialDelay 4 ms and multiplier 3, the
  // three retries must announce 4, 12 and 36 ms. Asserting the log rather than measuring sleeps
  // keeps the test independent of scheduling jitter.
  cta::log::StringLogger sl("dummy", "retryWithBackoffTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);
  int attempts = 0;
  ASSERT_THROW(retryWithBackoff(
                 [&] {
                   ++attempts;
                   throw cta::exception::Exception("persistent failure");
                 },
                 {.maxRetries = 3, .initialDelay = std::chrono::milliseconds(4), .delayMultiplier = 3.0},
                 lc,
                 "test"),
               cta::exception::Exception);
  ASSERT_EQ(4, attempts);
  const std::string log = sl.getLog();
  EXPECT_NE(std::string::npos, log.find("nextRetryInMs=\"4\""));
  EXPECT_NE(std::string::npos, log.find("nextRetryInMs=\"12\""));
  EXPECT_NE(std::string::npos, log.find("nextRetryInMs=\"36\""));
  EXPECT_NE(std::string::npos, log.find("attempts=\"4\""));
}

TEST_F(RetryWithBackoffTest, MaxDelayCapsTheGrowingDelay) {
  cta::log::StringLogger sl("dummy", "retryWithBackoffTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);
  ASSERT_THROW(retryWithBackoff([] { throw cta::exception::Exception("persistent failure"); },
                                {.maxRetries = 3,
                                 .initialDelay = std::chrono::milliseconds(2),
                                 .delayMultiplier = 10.0,
                                 .maxDelay = std::chrono::milliseconds(5)},
                                lc,
                                "test"),
               cta::exception::Exception);
  const std::string log = sl.getLog();
  // 2 ms, then 20 ms clamped to 5 ms, where the schedule stays; the unclamped value never appears.
  EXPECT_NE(std::string::npos, log.find("nextRetryInMs=\"2\""));
  EXPECT_NE(std::string::npos, log.find("nextRetryInMs=\"5\""));
  EXPECT_EQ(std::string::npos, log.find("nextRetryInMs=\"20\""));
}

TEST_F(RetryWithBackoffTest, MaxDelayBelowInitialDelayCapsTheFirstRetryToo) {
  cta::log::StringLogger sl("dummy", "retryWithBackoffTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);
  ASSERT_THROW(
    retryWithBackoff(
      [] { throw cta::exception::Exception("persistent failure"); },
      {.maxRetries = 1, .initialDelay = std::chrono::milliseconds(8), .maxDelay = std::chrono::milliseconds(3)},
      lc,
      "test"),
    cta::exception::Exception);
  const std::string log = sl.getLog();
  EXPECT_NE(std::string::npos, log.find("nextRetryInMs=\"3\""));
  EXPECT_EQ(std::string::npos, log.find("nextRetryInMs=\"8\""));
}

TEST_F(RetryWithBackoffTest, UnitMultiplierKeepsTheDelayConstant) {
  cta::log::StringLogger sl("dummy", "retryWithBackoffTest", cta::log::DEBUG);
  cta::log::LogContext lc(sl);
  ASSERT_THROW(retryWithBackoff([] { throw cta::exception::Exception("persistent failure"); },
                                {.maxRetries = 2, .initialDelay = std::chrono::milliseconds(2), .delayMultiplier = 1.0},
                                lc,
                                "test"),
               cta::exception::Exception);
  const std::string log = sl.getLog();
  // Both retries announce the same delay and nothing ever announces a grown one.
  EXPECT_NE(std::string::npos, log.find("nextRetryInMs=\"2\""));
  EXPECT_EQ(std::string::npos, log.find("nextRetryInMs=\"4\""));
}

}  // namespace
}  // namespace cta::utils
