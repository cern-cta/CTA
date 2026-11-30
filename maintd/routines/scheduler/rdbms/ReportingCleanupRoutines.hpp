/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/LogContext.hpp"
#include "maintd/IRoutine.hpp"
#include "scheduler/rdbms/RelationalDB.hpp"

namespace cta::maintd {

/**
 * @brief Periodic routine that reactivates stale reporting rows of ONE active queue table.
 *
 * Sets IS_REPORTING back to false so rows abandoned by a dead reporting process become eligible for
 * reporting again. One instance per active queue table (archive, retrieve), each with its own
 * drain, so a failure on one table does not throttle the other - the same reasoning as
 * DeleteOldFailedQueuesRoutine.
 */
class ResubmitInactiveReportingRoutine : public IRoutine {
public:
  std::string getName() const final { return m_routineName; };

  void execute() final { runBatch(0); }

  // Reactivate one batch of stale reporting rows and report backlog for the runner's drain loop.
  BatchOutcome runBatch(uint64_t roundSeq) final;

  virtual ~ResubmitInactiveReportingRoutine() = default;

  ResubmitInactiveReportingRoutine(log::LogContext& lc,
                                   RelationalDB& pgs,
                                   size_t batchSize,
                                   uint64_t inactiveTimeLimit,
                                   RelationalDB::ReportingQueueTable table);

private:
  cta::log::LogContext& m_lc;
  cta::RelationalDB& m_RelationalDB;
  const size_t m_batchSize;
  const RelationalDB::ReportingQueueTable m_table;
  // The table is part of the name, so logs and the batch telemetry attribute it per table.
  const std::string m_routineName;
  const uint64_t m_inactiveTimeLimit;
};

}  // namespace cta::maintd
