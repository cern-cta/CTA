/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <string>

namespace cta::maintd {

class IRoutine {
public:
  /// What one execution achieved, as far as the runner cares. The runner consumes it for exactly
  /// one decision: whether to sleep before the next cycle.
  enum class Outcome {
    kIdle,      ///< Found nothing to do.
    kDone,      ///< Did the work there was; nothing known to be waiting.
    kMoreWork,  ///< Made progress and knows more work is waiting: the runner may start the next
                ///< cycle without the inter-cycle sleep.
  };

  virtual ~IRoutine() = default;

  virtual std::string getName() const = 0;

  /**
   * Execute the main logic of a routine, and report the outcome.
   *
   * Different routines can freely implement the work logic and looping (if necessary). How a
   * routine bounds one execution (a full pass, or one page of a larger backlog) is its own
   * business; the runner consumes only the returned Outcome. A routine that does not measure its
   * work returns kDone, which keeps one execution per cycle at the configured cadence.
   *
   * The total amount of work carried out by one execution should complete within the time budget
   * dictated by the cta-maintd service file, to allow graceful termination on SIGTERM. If a new
   * timeout is put in place that is bigger than any other routine's timeout, the service file
   * should be updated with the new value.
   */
  virtual Outcome execute() = 0;
};

}  // namespace cta::maintd
