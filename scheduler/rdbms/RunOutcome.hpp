/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

namespace cta {

/**
 * Result of ONE run of a maintenance routine, or of the scheduler method behind it: what it
 * achieved, and whether running it again right now is worthwhile. Deliberately not named for
 * batches, because only the PostgreSQL cleanup paths work in bounded batches; an objectstore
 * routine's run is a whole unbounded pass and reports the defaults below.
 *
 * A run is ONE unit of work in ONE transaction, so all four fields describe the same thing.
 * Independent work (several tables, say) gets a routine each rather than being aggregated here, or
 * one failing unit's `deferred` would throttle the healthy ones. See maintenance-daemon.md.
 *
 * `selected` and `committed` are separate because a page can be fully selected and commit nothing
 * (a cleanup may read candidates without locks, then skip rows another transaction holds), so
 * repeating on `selected` would re-read the same page every cycle. `deferred` is not derivable
 * from the counts either: a clean empty check and a failed read both report zero, yet only the
 * first may retire a mount's heartbeat.
 *
 * The defaults say "did nothing, claims no more work", which is what a routine that does not
 * measure its run returns, giving it one run per cycle.
 */
struct RunOutcome {
  /// Rows this run's bounded SELECT returned, 0 if it does not work in bounded pages.
  uint64_t selected = 0;
  /// Rows durably written and committed by this run.
  uint64_t committed = 0;
  /// More of the same work remains, so running again now would make progress. Set by whoever ran
  /// the work, the only one that knows its bound: for a bounded batch, that the page came back
  /// full.
  bool moreToDo = false;
  /// A failed read, an outage or a rollback left work behind for a later cycle.
  bool deferred = false;

  /// This run committed durable work.
  bool madeProgress() const { return committed > 0; }

  /// Worth running again right away: committed progress, more to do, nothing deferred. The maintd
  /// runner skips the inter-cycle sleep while any routine reports this.
  bool drainAgain() const { return !deferred && committed > 0 && moreToDo; }

  /// A clean check that genuinely found nothing: the only state in which a mount heartbeat
  /// discovery record may be retired.
  bool cleanAndEmpty() const { return !deferred && selected == 0; }
};

}  // namespace cta
