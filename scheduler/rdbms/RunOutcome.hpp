/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

namespace cta {

/**
 * Result of one bounded, single-transaction run of a PostgreSQL scheduler cleanup or recovery
 * method. Independent work (such as several tables) gets a routine each instead of being
 * aggregated here, so one failing unit cannot throttle the healthy ones.
 *
 * `selected` and `committed` differ because a run can select a full page and commit nothing
 * (rows locked elsewhere are skipped). `deferred` is not derivable from the counts: a clean
 * empty check and a failed read both report zero, but only the first may retire a mount's
 * heartbeat, which is what isCleanAndEmpty() guards.
 *
 * This never leaves the PostgreSQL scheduler: it is produced here and consumed by the maintenance
 * routine that called the method, which uses it for two decisions of its own. hasBacklog() says
 * whether to run another batch within the same execute(); isCleanAndEmpty() is the only state in
 * which a mount's heartbeat may be retired. At most one of the two holds. The maintenance daemon's
 * runner is told none of it: IRoutine::execute() returns void, and how much work one execution
 * does is the routine's own business.
 */
struct RunOutcome {
  /// Rows this run's bounded SELECT returned.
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

  /// Committed progress with more of the same work waiting, and nothing deferred: the runner may
  /// start the next cycle without its inter-cycle sleep.
  bool hasBacklog() const { return !deferred && committed > 0 && moreToDo; }

  /// A clean check that genuinely found nothing: the only state in which a mount heartbeat
  /// discovery record may be retired.
  bool isCleanAndEmpty() const { return !deferred && selected == 0; }
};

}  // namespace cta
