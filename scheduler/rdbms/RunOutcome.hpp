/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

namespace cta {

/**
 * Result of one bounded, single-transaction run of a PostgreSQL scheduler cleanup method, read by
 * the maintenance routine that called it to decide whether to run another batch (hasBacklog()) and
 * whether a mount's heartbeat may be retired (isCleanAndEmpty()). It goes no further: the daemon's
 * runner is told nothing.
 *
 * The fields exist because row counts alone cannot answer either question. A run can select a full
 * page and commit nothing, rows locked elsewhere being skipped, and a clean empty check and a
 * failed read both report zero, yet only the first may retire a heartbeat.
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
