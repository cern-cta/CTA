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
 * Runs the enabled routines in cycles: every cycle gives each routine one runBatch(), synchronously
 * and in declaration order, then sleeps cycle_sleep_interval_secs - unless a routine reported
 * committed progress on a full batch (RunOutcome::shouldDrainAgain()), in which case the sleep is skipped
 * and the next cycle starts immediately, so a backlog is worked off at back-to-back cycles instead
 * of batch_size rows per sleep interval. A routine that never reports backlog (every objectstore
 * routine: see IRoutine::runBatch) can never shorten the sleep.
 *
 * Every cycle stays bounded by one batch per routine, so the liveness ceiling
 * (max_cycle_duration_secs) keeps its plain per-cycle meaning. stop() is honoured between batches
 * and interrupts the inter-cycle sleep (cta::utils::interruptibleSleep).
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
  RunOutcome safeRunRoutine(IRoutine& routine, uint64_t cycleSeq, cta::log::LogContext& lc) const;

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
