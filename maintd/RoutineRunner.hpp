/*
 * SPDX-FileCopyrightText: 2025 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "IRoutine.hpp"
#include "MaintdConfig.hpp"
#include "common/log/LogContext.hpp"

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <vector>

namespace cta::maintd {

/**
 * Responsible for running routines. Each cycle it drains: it runs rounds, and in every round each
 * still-eligible routine gets exactly one runBatch() (synchronously, in a fixed order). A routine
 * stays eligible only while its last batch reported committed progress on a full batch; once no
 * routine has backlog left - immediately, for routines that never report one - or a time budget
 * derived from max_cycle_duration_secs is reached, the runner sleeps cycle_sleep_interval_secs and
 * starts the next cycle. The cycle's first round always runs every routine, so each one keeps the
 * single batch per cycle it had before the drain existed.
 *
 * The budget limits only the STARTING of further batches. It cannot interrupt one in flight, so a
 * batch that blocks (an advisory lock held by another maintenance process, a row lock, a slow
 * catalogue call) can still carry a cycle past the liveness ceiling; bounding that would take a
 * statement or lock timeout on the scheduler connections, which is not set here.
 *
 * A stop() is honoured between batches and interrupts the inter-cycle sleep.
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
  BatchOutcome
  safeRunRoutine(IRoutine& routine, uint64_t roundSeq, bool firstRoundOfCycle, cta::log::LogContext& lc) const;

  /// Sleep between cycles, returning early if stop() is called. Without this a shutdown waits out
  /// the whole interval, which for the daily maintenance cadence means never shutting down cleanly.
  void sleepBetweenCycles();

  const RoutinesConfig& m_config;
  const std::vector<std::unique_ptr<IRoutine>> m_routines;

  std::atomic<bool> m_running = false;

  std::atomic<int64_t> m_executionStartTime {0};
  std::atomic<int64_t> m_sleepStartTime {0};

  /// Guards the inter-cycle sleep's wait, so stop() can wake it immediately.
  std::mutex m_sleepMutex;
  std::condition_variable m_sleepCondition;
};

}  // namespace cta::maintd
