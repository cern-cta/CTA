/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "IRoutine.hpp"
#include "MaintdConfig.hpp"
#include "common/log/LogContext.hpp"

#include <vector>

namespace cta::maintd {

/**
 * Responsible for running routines. Each cycle it drains: it runs rounds, and in every round each
 * still-eligible routine gets exactly one runBatch() (synchronously, in a fixed order). A routine
 * stays eligible only while its last batch reported committed progress on a full batch; once no
 * routine has backlog left - immediately, for routines that never report one - or a time budget
 * derived from max_cycle_duration_secs is reached, the runner sleeps cycle_sleep_interval_secs and
 * starts the next cycle. A stop() is honoured between batches.
 */
class RoutineRunner final {
public:
  RoutineRunner(const RoutinesConfig& routinesConfig, std::vector<std::unique_ptr<IRoutine>> routines);

  ~RoutineRunner() = default;

  void stop();

  /**
   * Periodically executes all registered routines.
   */
  void run(cta::log::LogContext& lc);

  bool isLive() const;

  bool isReady() const;

private:
  RoutineOutcome safeRunRoutine(IRoutine& routine, uint64_t roundSeq, cta::log::LogContext& lc) const;

  const RoutinesConfig& m_config;
  const std::vector<std::unique_ptr<IRoutine>> m_routines;

  std::atomic<bool> m_running = false;

  std::atomic<int64_t> m_executionStartTime {0};
  std::atomic<int64_t> m_sleepStartTime {0};
};

}  // namespace cta::maintd
