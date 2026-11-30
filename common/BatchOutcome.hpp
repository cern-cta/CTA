/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

namespace cta {

/**
 * Result of one bounded batch of maintenance work: produced by the scheduler method that ran the
 * batch, consumed unchanged by the maintenance daemon's drain loop. One batch is ONE unit of work
 * in ONE transaction, so all four fields describe the same thing; independent work (several
 * tables, say) gets a routine each rather than being aggregated here, or one failing unit's
 * `deferred` would throttle the healthy ones. See maintenance-daemon.md and garbage-collection.md.
 *
 * `selected` and `committed` are separate because a page can be fully selected and commit nothing
 * (the archive rescue reads candidates without locks, then skips rows another transaction holds),
 * so draining on `selected` would re-read the same page every round. `deferred` is not derivable
 * from the counts either: a clean empty check and a failed read both report zero, yet only the
 * first may retire a mount's heartbeat.
 *
 * The defaults say "did nothing, no backlog", which is what a routine that does not report batch
 * results returns, giving it one batch per cycle.
 */
struct BatchOutcome {
  /// Rows the batch's bounded SELECT returned.
  uint64_t selected = 0;
  /// Rows durably written and committed by this batch.
  uint64_t committed = 0;
  /// The bounded SELECT came back full, so more work probably remains. Set by the method that ran
  /// the batch, the only one that knows the batch size.
  bool fullBatch = false;
  /// A failed read, an outage or a rollback left work behind for a later cycle.
  bool deferred = false;

  /// This batch committed durable work.
  bool madeProgress() const { return committed > 0; }

  /// Worth running again in this cycle: committed progress on a full batch, nothing deferred.
  bool drainAgain() const { return !deferred && committed > 0 && fullBatch; }

  /// A clean check that genuinely found nothing: the only state in which a mount heartbeat
  /// discovery record may be retired.
  bool cleanAndEmpty() const { return !deferred && selected == 0; }
};

}  // namespace cta
