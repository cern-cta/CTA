/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "IRoutine.hpp"
#include "MaintdConfig.hpp"
#include "common/log/LogContext.hpp"

#include <atomic>
#include <stop_token>
#include <vector>

namespace cta::maintd {

/**
 * Runs the enabled routines in cycles: each routine once, in declaration order, then sleeps
 * cycle_sleep_interval_secs. How much work one execution does is the routine's own business (see
 * IRoutine::execute()), so the runner is told nothing and the liveness ceiling
 * (max_cycle_duration_secs) must exceed the sum of the routines' own budgets. stop() is honoured
 * between executions and interrupts the sleep.
 *
 * See docs maintenance-daemon.md.
 */
class RoutineRunner final {
public:
  RoutineRunner(const RoutinesConfig& routinesConfig, std::vector<std::unique_ptr<IRoutine>> routines);

  ~RoutineRunner() = default;

  /// Requests shutdown. Honoured even if it arrives before run(), which then does nothing.
  void stop();

  /**
   * Periodically executes all registered routines.
   */
  void run(cta::log::LogContext& lc);

  bool isLive() const;

  bool isReady() const;

private:
  void safeRunRoutine(IRoutine& routine, cta::log::LogContext& lc) const;

  const RoutinesConfig& m_config;
  const std::vector<std::unique_ptr<IRoutine>> m_routines;

  /// stop() requests stop on this source; the request is latched, so a stop arriving before run()
  /// cannot be lost. The cycle loop and the inter-cycle sleep observe its token; m_running is only
  /// the health state.
  std::stop_source m_stopSource;

  /// True while run() is executing, for isReady()/isLive() only.
  std::atomic<bool> m_running = false;

  std::atomic<int64_t> m_executionStartTime {0};
  std::atomic<int64_t> m_sleepStartTime {0};
};

}  // namespace cta::maintd
