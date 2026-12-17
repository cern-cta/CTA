/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/exception/Exception.hpp"
#include "common/log/LogContext.hpp"
#include "common/semconv/Logging.hpp"

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>

namespace cta::utils {

/**
 * Retry schedule for retryWithBackoff(). The delay before retry N is
 * initialDelay * delayMultiplier^(N-1), clamped to maxDelay. The caller blocks for up to the sum of
 * the whole schedule, so keep it short enough for the path that runs it.
 */
struct BackoffPolicy {
  /// Retries after the initial attempt; total attempts = maxRetries + 1.
  size_t maxRetries;
  /// Delay before the first retry.
  std::chrono::milliseconds initialDelay;
  /// Factor applied to the delay after each retry; values below 1.0 are treated as 1.0.
  double delayMultiplier = 2.0;
  /// Upper bound the growing delay never exceeds; defaults to no bound.
  std::chrono::milliseconds maxDelay = std::chrono::milliseconds::max();
};

/**
 * Runs fn(), retrying a cta::exception::Exception per the policy and re-throwing the last one once
 * the attempts are exhausted. It sleeps the CALLING thread, so use it only on a background or
 * recovery path that can block for the whole schedule, never where a client is waiting on the
 * response: there a long retry only delays the failure.
 */
template<typename F>
void retryWithBackoff(F&& fn, const BackoffPolicy& policy, cta::log::LogContext& lc, const std::string& description) {
  // Enforce the documented >= 1.0 precondition: a shrinking multiplier would turn the backoff into
  // a hot retry loop against the failing dependency.
  const double delayMultiplier = std::max(policy.delayMultiplier, 1.0);
  std::chrono::milliseconds delay = std::min(policy.initialDelay, policy.maxDelay);
  for (size_t attempt = 0;; ++attempt) {
    try {
      fn();
      return;
    } catch (const cta::exception::Exception& ex) {
      if (attempt >= policy.maxRetries) {
        cta::log::ScopedParamContainer(lc)
          .add(cta::semconv::log::exceptionMessage, ex.getMessageValue())
          .add("attempts", attempt + 1)
          .log(cta::log::ERROR, description + ": all retry attempts exhausted, giving up.");
        throw;
      }
      cta::log::ScopedParamContainer(lc)
        .add(cta::semconv::log::exceptionMessage, ex.getMessageValue())
        .add("attempt", attempt + 1)
        .add("nextRetryInMs", delay.count())
        .log(cta::log::WARNING, description + ": attempt failed, retrying after backoff.");
      std::this_thread::sleep_for(delay);
      // Grow in double so an unbounded schedule cannot overflow the integer count before the clamp.
      const double grown = static_cast<double>(delay.count()) * delayMultiplier;
      delay = grown >= static_cast<double>(policy.maxDelay.count()) ?
                policy.maxDelay :
                std::chrono::milliseconds(static_cast<int64_t>(grown));
    }
  }
}

}  // namespace cta::utils
