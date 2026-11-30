/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/LogContext.hpp"

#include <cstdint>

namespace cta::maintd {

/**
 * Result of running one batch of a routine, so the runner's drain loop can decide whether to
 * give the routine another turn this cycle.
 *  - madeProgress: the batch committed durable work.
 *  - backlogLikely: the batch filled (it processed a full batch_size), so more work may remain.
 *  - deferred: a failure or rollback left work behind for a later cycle (telemetry only - the
 *    drain decision already follows from the two flags above; routines that cannot tell leave it
 *    false and such a batch is reported as idle).
 * The runner runs the routine again this cycle only when BOTH of the first two are true: a full
 * batch with committed progress. A failed, empty, short or fully-locked batch ends the drain for
 * that routine until the next regular cycle, so a failing batch is never hammered in a tight loop.
 */
struct RoutineOutcome {
  bool madeProgress = false;
  bool backlogLikely = false;
  bool deferred = false;
};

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
   * Run a single batch of the routine's work and report whether the runner's drain loop should
   * run it again this cycle (see RoutineOutcome). The default runs execute() once and reports no
   * backlog, so a routine that does not opt in keeps running exactly once per cycle.
   *
   * @param roundSeq  Monotonic drain-round number for the current pass (never 0 while draining).
   *                  Routines that share per-round state (e.g. dead-mount discovery) key it on
   *                  this; others ignore it.
   */
  virtual RoutineOutcome runBatch([[maybe_unused]] uint64_t roundSeq) {
    execute();
    return {};
  }
};

}  // namespace cta::maintd
