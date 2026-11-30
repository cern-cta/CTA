/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/BatchOutcome.hpp"
#include "common/log/LogContext.hpp"

#include <cstdint>

namespace cta::maintd {

class IRoutine {
public:
  virtual ~IRoutine() = default;

  virtual std::string getName() const = 0;

  /**
   * Execute the main logic of a routine.
   *
   * Different routines can freely implement the work logic and looping (if necessary).
   * The only compromise from this interface is that the total amount of work
   * carried out by an execution of the routine should be completed within a fixed
   * amount of time dictated by the contents of the cta-maintd service file.
   * This allows for a graceful termination when SIGTERM is received.
   *
   * If a new timeout is put in place that is bigger than any other routine's
   * timeout, the service file should be updated with the new value.
   */
  virtual void execute() = 0;

  /**
   * Run one batch and report what it did, so the runner's drain loop can decide whether to run this
   * routine again in the same cycle.
   *
   * The default below is what leaves the objectstore path unchanged, structurally rather than by a
   * backend check. Neither objectstore routine overrides it, and a default BatchOutcome has
   * committed == 0, so BatchOutcome::drainAgain() is false and the runner strikes the routine off
   * after its first batch: one execute() per cycle, in the same order, as before draining existed.
   * Opting in therefore takes an override that returns committed > 0 with fullBatch; a routine that
   * does neither has no code path to a second batch. RoutineRunnerTest's
   * DefaultRunBatchRunsExecuteOncePerCycle pins this, and compiles in both backend builds.
   *
   * @param roundSeq  Monotonic drain-round number, never 0 while draining. Routines sharing
   *                  per-round state (dead-mount discovery) key on it; others ignore it.
   */
  virtual BatchOutcome runBatch([[maybe_unused]] uint64_t roundSeq) {
    execute();
    return {};
  }
};

}  // namespace cta::maintd
