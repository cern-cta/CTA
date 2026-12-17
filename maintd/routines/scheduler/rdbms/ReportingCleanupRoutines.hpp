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
 * Clears IS_REPORTING on rows a dead reporting process claimed but never reported, so reporting
 * picks them up again. One instance per queue, drained in bounded batches like the retention
 * routine.
 */
class ResubmitInactiveReportingRoutine : public IRoutine {
public:
  std::string getName() const final { return m_routineName; };

  void execute() final;

  virtual ~ResubmitInactiveReportingRoutine() = default;

  ResubmitInactiveReportingRoutine(log::LogContext& lc,
                                   RelationalDB& pgs,
                                   size_t batchSize,
                                   uint64_t inactiveTimeLimit,
                                   uint32_t softTimeoutSecs,
                                   schedulerdb::QueueUseCase useCase);

private:
  cta::log::LogContext& m_lc;
  cta::RelationalDB& m_RelationalDB;
  const size_t m_batchSize;
  const schedulerdb::QueueUseCase m_useCase;
  // The table is part of the name, so logs and the batch telemetry attribute it per table.
  const std::string m_routineName;
  const uint64_t m_inactiveTimeLimit;
  const uint32_t m_softTimeoutSecs;
};

}  // namespace cta::maintd
