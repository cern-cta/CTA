/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/LogContext.hpp"
#include "disk/DiskReporterFactory.hpp"
#include "maintd/IRoutine.hpp"
#include "scheduler/Scheduler.hpp"

#include <cstdint>

namespace cta::maintd {

class DiskReportArchiveRoutine final : public IRoutine {
public:
  DiskReportArchiveRoutine(cta::log::LogContext& lc,
                           cta::Scheduler& scheduler,
                           int batchSize,
                           int softTimeout,
                           int iterSleepMs = 0);
  void execute() final;
#ifdef CTA_PGSCHED
  // pgsched drains cooperatively: one batch per round so this cannot starve the queue-cleanup or
  // retrieve-reporting routines sharing the process. The objectstore build keeps the internal
  // soft-timeout drain in execute() (default runBatch()) unchanged.
  RoutineOutcome runBatch(uint64_t roundSeq) final;
#endif
  std::string getName() const final;

private:
  // Report a single batch of archive jobs; returns how many were reported (0 when none remain).
  uint64_t reportOneBatch();

  cta::log::LogContext& m_lc;
  cta::Scheduler& m_scheduler;
  cta::disk::DiskReporterFactory m_reporterFactory;

  int m_batchSize = 500;
  int m_softTimeout = 30;
  int m_iterSleepMs = 0;
};

}  // namespace cta::maintd
