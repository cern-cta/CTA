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
 * @brief Periodic routine that deletes stale jobs from ONE failed queue table.
 *
 * Removes jobs that have remained in the table longer than the configured retention. One instance
 * per failed queue table (the daemon registers them all), so each table has its own drain: the
 * retention is batch bounded, and a table whose delete fails must not throttle the others to one
 * batch per cycle, which on a slow maintenance cadence would let their backlog grow without bound.
 */
class DeleteOldFailedQueuesRoutine final : public IRoutine {
public:
  std::string getName() const final { return m_routineName; };

  // A direct call runs a single batch, as before the drain existed.
  void execute() final { runBatch(0); }

  BatchOutcome runBatch(uint64_t roundSeq) final;

  virtual ~DeleteOldFailedQueuesRoutine() = default;

  DeleteOldFailedQueuesRoutine(log::LogContext& lc,
                               RelationalDB& pgs,
                               size_t batchSize,
                               uint64_t inactiveTimeLimit,
                               RelationalDB::FailedQueueTable table);

private:
  cta::log::LogContext& m_lc;
  cta::RelationalDB& m_RelationalDB;
  size_t m_batchSize;
  const RelationalDB::FailedQueueTable m_table;
  // The table is part of the name, so logs and the batch telemetry attribute it per table.
  const std::string m_routineName;
  uint64_t m_inactiveTimeLimit;
};

/**
 * @brief Periodic routine that cleans stale mount last-fetch tracking entries.
 *
 * Deletes entries from the MOUNT_QUEUE_LAST_FETCH table for mounts that
 * have been inactive for a very long time (e.g. several weeks), exceeding
 * the inactivity limits used by inactive mount cleanup routines.
 */
class CleanMountLastFetchTimeRoutine : public IRoutine {
public:
  std::string getName() const final { return m_routineName; };

  // A direct call runs a single batch, as before the drain existed.
  void execute() final { runBatch(0); }

  // Also batch bounded, so it drains for the same reason as the retention routine above. It owns a
  // single table, so no per-table split is needed here.
  BatchOutcome runBatch(uint64_t roundSeq) final;

  virtual ~CleanMountLastFetchTimeRoutine() = default;

  CleanMountLastFetchTimeRoutine(log::LogContext& lc, RelationalDB& pgs, size_t batchSize, uint64_t inactiveTimeLimit);

private:
  cta::log::LogContext& m_lc;
  cta::RelationalDB& m_RelationalDB;
  size_t m_batchSize;
  const std::string m_routineName = "CleanMountLastFetchTimeRoutine";
  uint64_t m_inactiveTimeLimit;
};

}  // namespace cta::maintd
