/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "ReportingCleanupRoutines.hpp"

namespace cta::maintd {

ResubmitInactiveReportingRoutine::ResubmitInactiveReportingRoutine(log::LogContext& lc,
                                                                   RelationalDB& pgs,
                                                                   size_t batchSize,
                                                                   uint64_t inactiveTimeLimit,
                                                                   RelationalDB::ReportingQueueTable table)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_batchSize(batchSize),
      m_table(table),
      m_routineName(std::string("ResubmitInactiveReportingRoutine:") + RelationalDB::tableName(table)),
      m_inactiveTimeLimit(inactiveTimeLimit) {
  log::ScopedParamContainer params(m_lc);
  params.add("batchSize", m_batchSize);
  params.add("inactiveTimeLimit", m_inactiveTimeLimit);
  m_lc.log(cta::log::INFO, "Created " + std::string(m_routineName));
};

BatchOutcome ResubmitInactiveReportingRoutine::runBatch([[maybe_unused]] uint64_t roundSeq) {
  // Reset IS_REPORTING back to false so rows abandoned by a dead reporting process are picked up for
  // reporting again, in this routine's table alone. No dead-mount discovery, so roundSeq is ignored.
  return m_RelationalDB.resubmitInactiveReporting(m_inactiveTimeLimit, m_batchSize, m_table, m_lc);
};

}  // namespace cta::maintd
