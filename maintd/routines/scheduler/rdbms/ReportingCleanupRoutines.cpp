/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "ReportingCleanupRoutines.hpp"

namespace cta::maintd {

ResubmitInactiveReportingRoutine::ResubmitInactiveReportingRoutine(log::LogContext& lc,
                                                                   RelationalDB& pgs,
                                                                   size_t batchSize,
                                                                   uint64_t inactiveTimeLimit)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_batchSize(batchSize),
      m_inactiveTimeLimit(inactiveTimeLimit) {
  log::ScopedParamContainer params(m_lc);
  params.add("batchSize", m_batchSize);
  params.add("inactiveTimeLimit", m_inactiveTimeLimit);
  m_lc.log(cta::log::INFO, "Created " + std::string(m_routineName));
};

RoutineOutcome ResubmitInactiveReportingRoutine::runBatch([[maybe_unused]] uint64_t roundSeq) {
  // Reset IS_REPORTING back to false so rows abandoned by a dead reporting process are picked up for
  // reporting again. This routine has no dead-mount discovery, so it ignores roundSeq.
  auto result = m_RelationalDB.resubmitInactiveReporting(m_inactiveTimeLimit, m_batchSize, m_lc);
  RoutineOutcome outcome;
  outcome.madeProgress = result.committed > 0;
  outcome.deferred = result.deferred;
  outcome.backlogLikely = !result.deferred && result.selected == m_batchSize;
  return outcome;
};

}  // namespace cta::maintd
