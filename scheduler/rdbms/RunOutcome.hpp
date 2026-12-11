/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

namespace cta {

/**
 * Result of one run of a maintenance routine, or of the scheduler method behind it. Only the
 * PostgreSQL cleanup paths work in bounded batches; an objectstore routine's run is one unbounded
 * pass and reports the defaults below. Independent work (such as several tables) gets a routine
 * each instead of being aggregated here, so one failing unit cannot throttle the healthy ones.
 *
 * `selected` and `committed` differ because a run can select a full page and commit nothing
 * (rows locked elsewhere are skipped). `deferred` is not derivable from the counts: a clean
 * empty check and a failed read both report zero, but only the first may retire a mount's
 * heartbeat, which is what isCleanAndEmpty() guards.
 *
 * The defaults say "did nothing, claims no more work", which is what a routine that does not
 * measure its run returns, giving it one run per cycle.
 */
struct RunOutcome {
  /// Rows this run's bounded SELECT returned, 0 if it does not work in bounded pages.
  uint64_t selected = 0;
  /// Rows durably written and committed by this run.
  uint64_t committed = 0;
  /// More of the same work remains; set by whoever ran the work (for a bounded batch: the page
  /// came back full).
  bool moreToDo = false;
  /// A failed read, an outage or a rollback left work behind for a later cycle.
  bool deferred = false;

  /// This run committed durable work.
  bool madeProgress() const { return committed > 0; }

  /// Worth running again right away: committed progress, more to do, nothing deferred. The maintd
  /// runner skips the inter-cycle sleep while any routine reports this.
  bool shouldDrainAgain() const { return !deferred && committed > 0 && moreToDo; }

  /// A clean check that genuinely found nothing: the only state in which a mount heartbeat
  /// discovery record may be retired.
  bool isCleanAndEmpty() const { return !deferred && selected == 0; }
};

}  // namespace cta
