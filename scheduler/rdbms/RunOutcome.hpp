/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

namespace cta {

/**
 * Result of ONE run of a PostgreSQL scheduler cleanup or recovery method: what it achieved, and
 * whether running it again right now would be worthwhile. Every such run is one bounded batch in
 * one transaction, so all four fields describe the same unit of work. Independent work (several
 * tables, say) gets a routine each rather than being aggregated here, or one failing unit's
 * `deferred` would throttle the healthy ones. See garbage-collection.md.
 *
 * `selected` and `committed` are separate because a page can be fully selected and commit nothing
 * (the archive rescue reads candidates without locks, then skips rows another transaction holds),
 * so a caller repeating on `selected` would re-read the same page every time. `deferred` is not
 * derivable from the counts either: a clean empty check and a failed read both report zero, yet
 * only the first may retire a mount's heartbeat - this distinction is what cleanAndEmpty() guards.
 *
 * Today the maintenance routines run one batch per cycle and consume only cleanAndEmpty();
 * `moreToDo` and drainAgain() are reported for the maintd runner of branch 1816, which skips the
 * inter-cycle sleep while any routine reports backlog, and are pinned by the GC unit tests
 * meanwhile.
 */
struct RunOutcome {
  /// Rows this run's bounded SELECT returned.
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

  /// Worth running again immediately: committed progress, more to do, nothing deferred.
  bool drainAgain() const { return !deferred && committed > 0 && moreToDo; }

  /// A clean check that genuinely found nothing: the only state in which a mount heartbeat
  /// discovery record may be retired.
  bool cleanAndEmpty() const { return !deferred && selected == 0; }
};

}  // namespace cta
