/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <cstdint>

namespace cta {

/**
 * Result of one bounded batch of maintenance work: produced by the scheduler methods that run such
 * a batch, consumed by the maintenance daemon's drain loop that decides whether to run another one.
 *
 *  - selected:  rows the batch's bounded SELECT returned.
 *  - committed: rows durably written and committed by this batch.
 *  - fullBatch: the bounded SELECT came back full, so more work probably remains. Set by the
 *               method that ran the batch, which is the one that knows the batch size.
 *  - deferred:  a failed read, an outage or a rolled-back transaction left work behind for a later
 *               cycle. Suppresses both another drain round and any heartbeat retirement, so a
 *               failing batch is retried on the next regular cycle instead of being hammered.
 *
 * One batch means ONE unit of work in ONE transaction, so these four fields always describe the
 * same thing. Work that is independent (several tables, say) is driven by a separate routine per
 * unit rather than aggregated here: aggregating would make one failing unit's `deferred` throttle
 * the drain of the healthy ones, which on a slow maintenance cadence lets their backlog grow.
 *
 * selected and committed are deliberately separate. A page can be fully selected and commit
 * nothing (the archive rescue reads its candidates without locks, then skips any row another
 * transaction holds), so draining on selected alone would re-read the same page every round.
 * deferred is likewise not derivable from the counts: a clean empty check and a failed read both
 * report zero, yet only the first may retire a mount's heartbeat.
 *
 * The defaults describe a batch that did nothing and claims no backlog, which is what a routine
 * that does not report batch results returns: it then runs exactly once per cycle, as it did
 * before the drain existed.
 */
struct BatchOutcome {
  uint64_t selected = 0;
  uint64_t committed = 0;
  bool fullBatch = false;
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
