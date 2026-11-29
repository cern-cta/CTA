/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/dataStructures/DeadMountCandidates.hpp"
#include "common/log/LogContext.hpp"
#include "scheduler/rdbms/RelationalDB.hpp"

#include <cstdint>
#include <map>

namespace cta::maintd {

/**
 * @brief Per-round memo of dead-mount discovery, shared by the inactive-mount cleanup routines.
 *
 * getDeadMounts() runs a MOUNT_QUEUE_LAST_FETCH scan and a catalogue drive-state query. In a drain
 * pass each cleanup routine would otherwise repeat that on every batch. This cache computes it at
 * most once per (drain round, inactivity limit): the routines in one process that share the same
 * age threshold - e.g. the archive and retrieve active-queue cleanups of one group - reuse a single
 * discovery per round. A new round clears the memo, so a mount that revived between rounds is
 * re-evaluated and the staleness is bounded to one round, not the whole (now longer) cycle.
 *
 * Round 0 is reserved for a direct, non-drain call (e.g. execute()) and is never cached: it always
 * recomputes, preserving the old once-per-pass behaviour.
 *
 * Single-threaded: one maintd runner thread drives the routines, so no locking is needed. A failed
 * discovery throws out (nothing is cached) and is retried on the next round.
 */
class DeadMountCache {
public:
  explicit DeadMountCache(cta::RelationalDB& db) : m_db(&db) {}

  virtual ~DeadMountCache() = default;

  cta::common::dataStructures::DeadMountCandidateIDs
  getDeadMounts(uint64_t inactiveTimeLimit, uint64_t roundSeq, log::LogContext& lc) {
    if (roundSeq == 0) {
      // No drain-round context: never cache, always recompute.
      return fetchDeadMounts(inactiveTimeLimit, lc);
    }
    if (roundSeq != m_roundSeq) {
      m_byLimit.clear();
      m_roundSeq = roundSeq;
    }
    auto it = m_byLimit.find(inactiveTimeLimit);
    if (it == m_byLimit.end()) {
      it = m_byLimit.emplace(inactiveTimeLimit, fetchDeadMounts(inactiveTimeLimit, lc)).first;
    }
    return it->second;
  }

protected:
  // Seam for unit tests: a subclass can count calls and return canned data without a database.
  DeadMountCache() = default;

  virtual cta::common::dataStructures::DeadMountCandidateIDs fetchDeadMounts(uint64_t inactiveTimeLimit,
                                                                             log::LogContext& lc) {
    return m_db->getDeadMounts(inactiveTimeLimit, lc);
  }

private:
  cta::RelationalDB* m_db = nullptr;
  uint64_t m_roundSeq = 0;  // 0 == no round seen yet
  std::map<uint64_t, cta::common::dataStructures::DeadMountCandidateIDs> m_byLimit;
};

}  // namespace cta::maintd
