/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "ReportingCleanupRoutines.hpp"

#include "common/utils/Timer.hpp"

namespace cta::maintd {

ResubmitInactiveReportingRoutine::ResubmitInactiveReportingRoutine(log::LogContext& lc,
                                                                   RelationalDB& pgs,
                                                                   size_t batchSize,
                                                                   uint64_t inactiveTimeLimit,
                                                                   uint32_t softTimeoutSecs,
                                                                   schedulerdb::QueueUseCase useCase)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_batchSize(batchSize),
      m_useCase(useCase),
      m_routineName(std::string("ResubmitInactiveReportingRoutine:")
                    + schedulerdb::queueTable(useCase, schedulerdb::QueueStage::Active)),
      m_inactiveTimeLimit(inactiveTimeLimit),
      m_softTimeoutSecs(softTimeoutSecs) {
  log::ScopedParamContainer params(m_lc);
  params.add("batchSize", m_batchSize);
  params.add("inactiveTimeLimit", m_inactiveTimeLimit);
  m_lc.log(cta::log::INFO, "Created " + std::string(m_routineName));
};

void ResubmitInactiveReportingRoutine::execute() {
  // Reset IS_REPORTING back to false so rows abandoned by a dead reporting process are picked up for
  // reporting again, in this routine's table alone. Keep going while the table says there is more:
  // every row still stuck here is a client waiting for its report. hasBacklog() is false the moment
  // a batch commits nothing, comes back short or is deferred, so neither an idle table nor a
  // failing one can spin this loop.
  cta::utils::Timer totalTime;
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.resubmitInactiveReporting(m_inactiveTimeLimit, m_batchSize, m_useCase, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
};

}  // namespace cta::maintd
