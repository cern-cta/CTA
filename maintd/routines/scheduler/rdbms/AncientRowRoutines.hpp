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
 * Deletes jobs past their retention from ONE failed queue, draining it in bounded batches until
 * soft_timeout_secs runs out. One instance per queue, so a queue whose delete fails holds up only
 * itself.
 */
class DeleteOldFailedQueuesRoutine final : public IRoutine {
public:
  std::string getName() const final { return m_routineName; };

  void execute() final;

  virtual ~DeleteOldFailedQueuesRoutine() = default;

  DeleteOldFailedQueuesRoutine(log::LogContext& lc,
                               RelationalDB& pgs,
                               size_t batchSize,
                               uint64_t inactiveTimeLimit,
                               uint32_t softTimeoutSecs,
                               schedulerdb::QueueUseCase useCase);

private:
  cta::log::LogContext& m_lc;
  cta::RelationalDB& m_RelationalDB;
  size_t m_batchSize;
  const schedulerdb::QueueUseCase m_useCase;
  // The table is part of the name, so logs and the batch telemetry attribute it per table.
  const std::string m_routineName;
  uint64_t m_inactiveTimeLimit;
  const uint32_t m_softTimeoutSecs;
};

/**
 * Deletes heartbeats of mounts inactive far longer than the cleanup routines' own limits, as a last
 * sweep for rows those routines never retired.
 */
class CleanMountLastFetchTimeRoutine : public IRoutine {
public:
  std::string getName() const final { return m_routineName; };

  void execute() final;

  virtual ~CleanMountLastFetchTimeRoutine() = default;

  CleanMountLastFetchTimeRoutine(log::LogContext& lc,
                                 RelationalDB& pgs,
                                 size_t batchSize,
                                 uint64_t inactiveTimeLimit,
                                 uint32_t softTimeoutSecs);

private:
  cta::log::LogContext& m_lc;
  cta::RelationalDB& m_RelationalDB;
  size_t m_batchSize;
  const std::string m_routineName = "CleanMountLastFetchTimeRoutine";
  uint64_t m_inactiveTimeLimit;
  const uint32_t m_softTimeoutSecs;
};

}  // namespace cta::maintd
