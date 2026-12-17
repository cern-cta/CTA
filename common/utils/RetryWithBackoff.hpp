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
 * Retry schedule for retryWithBackoff(): how many retries, and how the delay between them grows.
 * The delay before retry N is initialDelay * delayMultiplier^(N-1), clamped to maxDelay, so 1.0
 * retries at a constant interval and the conventional exponential backoff is 2.0 or more. The
 * caller blocks for up to the sum of the whole schedule, so keep it short enough for the path
 * that runs it.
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
 * Runs fn() and, if it throws a cta::exception::Exception, retries it per the policy (sleeping the
 * CALLING thread between attempts), re-throwing the last exception once every attempt has been
 * exhausted. Logs a WARNING before each retry and an ERR if all attempts fail.
 *
 * Only ever call this from a background/recovery path that can tolerate blocking for the policy's
 * whole schedule, never from a latency-sensitive synchronous path such as a frontend RPC, where a
 * caller is already waiting on a response and a long retry would only delay an eventual
 * client-side failure rather than help it.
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
          .log(cta::log::ERR, description + ": all retry attempts exhausted, giving up.");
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
