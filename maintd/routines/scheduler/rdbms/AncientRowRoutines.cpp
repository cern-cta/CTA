/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "AncientRowRoutines.hpp"

#include "common/utils/Timer.hpp"

namespace cta::maintd {

DeleteOldFailedQueuesRoutine::DeleteOldFailedQueuesRoutine(log::LogContext& lc,
                                                           RelationalDB& pgs,
                                                           size_t batchSize,
                                                           uint64_t inactiveTimeLimit,
                                                           uint32_t softTimeoutSecs,
                                                           schedulerdb::QueueUseCase useCase)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_batchSize(batchSize),
      m_useCase(useCase),
      m_routineName(std::string("DeleteOldFailedQueuesRoutine:")
                    + schedulerdb::queueTable(useCase, schedulerdb::QueueStage::Failed)),
      m_inactiveTimeLimit(inactiveTimeLimit),
      m_softTimeoutSecs(softTimeoutSecs) {
  log::ScopedParamContainer params(m_lc);
  params.add("batchSize", m_batchSize);
  params.add("inactiveTimeLimit", m_inactiveTimeLimit);
  m_lc.log(cta::log::INFO, "Created " + std::string(m_routineName));
};

CleanMountLastFetchTimeRoutine::CleanMountLastFetchTimeRoutine(log::LogContext& lc,
                                                               RelationalDB& pgs,
                                                               size_t batchSize,
                                                               uint64_t inactiveTimeLimit,
                                                               uint32_t softTimeoutSecs)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_batchSize(batchSize),
      m_inactiveTimeLimit(inactiveTimeLimit),
      m_softTimeoutSecs(softTimeoutSecs) {
  log::ScopedParamContainer params(m_lc);
  params.add("batchSize", m_batchSize);
  params.add("inactiveTimeLimit", m_inactiveTimeLimit);
  m_lc.log(cta::log::INFO, "Created " + std::string(m_routineName));
};

void DeleteOldFailedQueuesRoutine::execute() {
  // Failed jobs can pile up faster than one batch per cycle deletes them, so keep deleting while
  // the database reports more, within this routine's time budget.
  // hasBacklog() goes false on a short, empty or deferred batch, so this cannot spin.
  cta::utils::Timer totalTime;
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.deleteOldFailedQueues(m_inactiveTimeLimit, m_batchSize, m_useCase, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
};

void CleanMountLastFetchTimeRoutine::execute() {
  // Retires heartbeats of long-inactive mounts that own no jobs. Same loop contract as above.
  cta::utils::Timer totalTime;
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.cleanOldMountLastFetchTimes(m_inactiveTimeLimit, m_batchSize, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
};

}  // namespace cta::maintd
