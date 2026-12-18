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
 * Responsible for running routines. It does so as follows:
 * 1. for all registered routines, execute the routine (synchronously)
 * 2. sleep
 * 3. Go to 1.
 *
 * A routine with a time budget of its own may work for as long as that budget allows, so
 * max_cycle_duration_secs has to be larger than the enabled routines' budgets added together.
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
