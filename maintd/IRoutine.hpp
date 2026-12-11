/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/LogContext.hpp"
#include "scheduler/rdbms/RunOutcome.hpp"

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
   * Run one batch and report what it did, so the runner can decide whether to skip the inter-cycle
   * sleep and start the next cycle immediately.
   *
   * The default below is what leaves every existing routine unchanged, structurally rather than by
   * a backend check: it runs execute() once, and a default RunOutcome has committed == 0, so
   * RunOutcome::shouldDrainAgain() is false and the routine never shortens the sleep - one execute() per
   * cycle, at the configured cadence.
   * Opting in therefore takes an override that returns committed > 0 with moreToDo; a routine that
   * does neither has no code path to a faster cadence. RoutineRunnerTest's
   * DefaultRunBatchRunsExecuteOncePerCycle pins this, and compiles in both backend builds.
   *
   * @param cycleSeq  Number of the runner cycle this batch belongs to; starts at 1 and only ever
   *                  grows, and is never 0 when called by the runner (0 means a direct call
   *                  outside the runner). A routine that computes something once per cycle and
   *                  shares it with sibling routines uses it to detect a new cycle and recompute;
   *                  routines without such shared state ignore it.
   */
  virtual RunOutcome runBatch([[maybe_unused]] uint64_t cycleSeq) {
    execute();
    return {};
  }
};

}  // namespace cta::maintd
