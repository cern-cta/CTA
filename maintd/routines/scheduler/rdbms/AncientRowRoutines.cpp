/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "AncientRowRoutines.hpp"

namespace cta::maintd {

DeleteOldFailedQueuesRoutine::DeleteOldFailedQueuesRoutine(log::LogContext& lc,
                                                           RelationalDB& pgs,
                                                           size_t batchSize,
                                                           uint64_t inactiveTimeLimit,
                                                           RelationalDB::FailedQueueTable table)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_batchSize(batchSize),
      m_table(table),
      m_routineName(std::string("DeleteOldFailedQueuesRoutine:") + RelationalDB::tableName(table)),
      m_inactiveTimeLimit(inactiveTimeLimit) {
  log::ScopedParamContainer params(m_lc);
  params.add("batchSize", m_batchSize);
  params.add("inactiveTimeLimit", m_inactiveTimeLimit);
  m_lc.log(cta::log::INFO, "Created " + std::string(m_routineName));
};

CleanMountLastFetchTimeRoutine::CleanMountLastFetchTimeRoutine(log::LogContext& lc,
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

BatchOutcome DeleteOldFailedQueuesRoutine::runBatch([[maybe_unused]] uint64_t roundSeq) {
  // Only rows older than the configured retention are deleted, from this routine's table alone. No
  // dead-mount discovery here, so roundSeq is ignored.
  return m_RelationalDB.deleteOldFailedQueues(m_inactiveTimeLimit, m_batchSize, m_table, m_lc);
};

BatchOutcome CleanMountLastFetchTimeRoutine::runBatch([[maybe_unused]] uint64_t roundSeq) {
  // Cleaning MOUNT_QUEUE_LAST_FETCH of mount IDs inactive for more than m_inactiveTimeLimit that own
  // no jobs any more.
  return m_RelationalDB.cleanOldMountLastFetchTimes(m_inactiveTimeLimit, m_batchSize, m_lc);
};

}  // namespace cta::maintd
