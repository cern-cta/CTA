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
  // Only rows older than the configured retention are deleted, from this routine's table alone.
  // Keep deleting while the table says there is more: retention has to keep up with the failure
  // rate, so a backlog is worked off here rather than one batch per cycle. hasBacklog() is false
  // the moment a batch commits nothing, comes back short or is deferred, so neither an empty table
  // nor a failing one can spin this loop.
  cta::utils::Timer totalTime;
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.deleteOldFailedQueues(m_inactiveTimeLimit, m_batchSize, m_useCase, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
};

void CleanMountLastFetchTimeRoutine::execute() {
  // Cleaning MOUNT_QUEUE_LAST_FETCH of mount IDs inactive for more than m_inactiveTimeLimit that own
  // no jobs any more. Drained within this execution, under the same contract as above.
  cta::utils::Timer totalTime;
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.cleanOldMountLastFetchTimes(m_inactiveTimeLimit, m_batchSize, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
};

}  // namespace cta::maintd
