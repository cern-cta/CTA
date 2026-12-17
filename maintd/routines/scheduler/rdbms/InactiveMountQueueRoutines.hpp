/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/LogContext.hpp"
#include "maintd/IRoutine.hpp"
#include "scheduler/rdbms/RelationalDB.hpp"

namespace cta::maintd {

/**
 * Reclaims the queues of mounts that have gone silent for longer than their configured limit, one
 * derived class per queue. Each execution finds the dead mounts once, then drains that queue in
 * bounded batches until it comes back empty or soft_timeout_secs runs out, and only retires the
 * mount's heartbeat once a batch came back clean and empty: that heartbeat is the only record the
 * remaining jobs would be found by.
 */
class InactiveMountQueueRoutineBase : public IRoutine {
public:
  std::string getName() const final { return m_routineName; };

  /// Picks this queue's slice out of the dead mount IDs, which arrive grouped by queue.
  std::vector<uint64_t>& getDeadMountVector(cta::common::dataStructures::DeadMountCandidateIDs& deadMounts,
                                            schedulerdb::QueueUseCase useCase,
                                            schedulerdb::QueueStage stage);

  /// Requeues a dead mount's unfinished transfers to the pending queue. Jobs already being
  /// reported are left to the reporting cleanup.
  void handleInactiveMountActiveQueueRoutine(schedulerdb::QueueUseCase useCase);

  /// Clears a dead mount's claim on pending jobs, so they stop waiting on a mount that is gone.
  void handleInactiveMountPendingQueueRoutine(schedulerdb::QueueUseCase useCase);

  virtual ~InactiveMountQueueRoutineBase() = default;

protected:
  /**
   * @brief Constructs a base inactive-mount queue cleanup routine.
   *
   * @param lc                 Logging context.
   * @param pgs                Scheduler relational database interface (also serves the catalogue
   *                           reads of the dead-mount discovery and reconciliation).
   * @param batchSize          Maximum number of jobs processed per iteration.
   * @param routineName        Name of the routine.
   * @param inactiveTimeLimit  Inactivity threshold in seconds.
   */
  InactiveMountQueueRoutineBase(log::LogContext& lc,
                                RelationalDB& pgs,
                                size_t batchSize,
                                const std::string& routineName,
                                uint64_t inactiveTimeLimit,
                                uint32_t softTimeoutSecs);

  cta::log::LogContext& m_lc;
  cta::RelationalDB& m_RelationalDB;
  size_t m_batchSize;
  std::string m_routineName;
  uint64_t m_inactiveTimeLimit;
  const uint32_t m_softTimeoutSecs;
};

class ArchiveInactiveMountActiveQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  ArchiveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                         RelationalDB& pgs,
                                         size_t batchSize,
                                         uint64_t inactiveTimeLimit,
                                         uint32_t softTimeoutSecs);

  void execute() final;
};

class RetrieveInactiveMountActiveQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  RetrieveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                          RelationalDB& pgs,
                                          size_t batchSize,
                                          uint64_t inactiveTimeLimit,
                                          uint32_t softTimeoutSecs);

  void execute() final;
};

class RepackRetrieveInactiveMountActiveQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  RepackRetrieveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                RelationalDB& pgs,
                                                size_t batchSize,
                                                uint64_t inactiveTimeLimit,
                                                uint32_t softTimeoutSecs);

  void execute() final;
};

class RepackArchiveInactiveMountActiveQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  RepackArchiveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                               RelationalDB& pgs,
                                               size_t batchSize,
                                               uint64_t inactiveTimeLimit,
                                               uint32_t softTimeoutSecs);

  void execute() final;
};

class ArchiveInactiveMountPendingQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  ArchiveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                          RelationalDB& pgs,
                                          size_t batchSize,
                                          uint64_t inactiveTimeLimit,
                                          uint32_t softTimeoutSecs);

  void execute() final;
};

class RetrieveInactiveMountPendingQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  RetrieveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                           RelationalDB& pgs,
                                           size_t batchSize,
                                           uint64_t inactiveTimeLimit,
                                           uint32_t softTimeoutSecs);

  void execute() final;
};

class RepackRetrieveInactiveMountPendingQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  RepackRetrieveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                 RelationalDB& pgs,
                                                 size_t batchSize,
                                                 uint64_t inactiveTimeLimit,
                                                 uint32_t softTimeoutSecs);

  void execute() final;
};

class RepackArchiveInactiveMountPendingQueueRoutine : public InactiveMountQueueRoutineBase {
public:
  RepackArchiveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                RelationalDB& pgs,
                                                size_t batchSize,
                                                uint64_t inactiveTimeLimit,
                                                uint32_t softTimeoutSecs);

  void execute() final;
};

}  // namespace cta::maintd
