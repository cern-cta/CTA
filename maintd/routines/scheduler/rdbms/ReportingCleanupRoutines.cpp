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
  // Every row left here is a client still waiting for its report, so keep going while the database
  // reports more instead of stopping after one batch.
  // hasBacklog() is false on a short, empty or deferred batch, so the loop cannot spin.
  cta::utils::Timer totalTime;
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.resubmitInactiveReporting(m_inactiveTimeLimit, m_batchSize, m_useCase, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
};

}  // namespace cta::maintd
