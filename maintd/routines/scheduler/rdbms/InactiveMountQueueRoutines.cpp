/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "InactiveMountQueueRoutines.hpp"

#include "common/exception/Exception.hpp"
#include "common/utils/Timer.hpp"

namespace cta::maintd {

InactiveMountQueueRoutineBase::InactiveMountQueueRoutineBase(log::LogContext& lc,
                                                             RelationalDB& pgs,
                                                             size_t batchSize,
                                                             const std::string& routineName,
                                                             uint64_t inactiveTimeLimit,
                                                             uint32_t softTimeoutSecs)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_batchSize(batchSize),
      m_routineName(routineName),
      m_inactiveTimeLimit(inactiveTimeLimit),
      m_softTimeoutSecs(softTimeoutSecs) {
  log::ScopedParamContainer params(m_lc);
  params.add("batchSize", m_batchSize);
  params.add("inactiveTimeLimit", m_inactiveTimeLimit);
  m_lc.log(cta::log::INFO, "Created " + std::string(m_routineName));
};

std::vector<uint64_t>&
InactiveMountQueueRoutineBase::getDeadMountVector(cta::common::dataStructures::DeadMountCandidateIDs& deadMounts,
                                                  schedulerdb::QueueUseCase useCase,
                                                  schedulerdb::QueueStage stage) {
  const bool isPending = stage == schedulerdb::QueueStage::Pending;
  switch (useCase) {
    case schedulerdb::QueueUseCase::Archive:
      return isPending ? deadMounts.archivePending : deadMounts.archiveActive;
    case schedulerdb::QueueUseCase::Retrieve:
      return isPending ? deadMounts.retrievePending : deadMounts.retrieveActive;
    case schedulerdb::QueueUseCase::RepackArchive:
      return isPending ? deadMounts.archiveRepackPending : deadMounts.archiveRepackActive;
    case schedulerdb::QueueUseCase::RepackRetrieve:
      return isPending ? deadMounts.retrieveRepackPending : deadMounts.retrieveRepackActive;
  }
  throw cta::exception::Exception("In InactiveMountQueueRoutineBase::getDeadMountVector(): unknown QueueUseCase.");
}

void InactiveMountQueueRoutineBase::handleInactiveMountActiveQueueRoutine(schedulerdb::QueueUseCase useCase) {
  cta::utils::Timer totalTime;
  // Once per execution rather than once per batch: it is the expensive query, and a mount that
  // dies while this runs is picked up by the next cycle anyway.
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_RelationalDB.getDeadMounts(m_inactiveTimeLimit, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, useCase, schedulerdb::QueueStage::Active);
  if (deadMountIds.empty()) {
    return;
  }
  // A dead mount abandons its whole queue at once, so keep running batches here instead of leaving
  // all but the first to later cycles.
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.handleInactiveMountActiveQueues(deadMountIds, m_batchSize, useCase, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
  // Only a batch that both succeeded and came back empty proves the queue is drained: a failed
  // batch also reports no rows, and one cut short by the budget leaves a full page behind.
  if (outcome.isCleanAndEmpty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, useCase, schedulerdb::QueueStage::Active, m_lc);
  }
}

void InactiveMountQueueRoutineBase::handleInactiveMountPendingQueueRoutine(schedulerdb::QueueUseCase useCase) {
  cta::utils::Timer totalTime;
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_RelationalDB.getDeadMounts(m_inactiveTimeLimit, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, useCase, schedulerdb::QueueStage::Pending);
  if (deadMountIds.empty()) {
    return;
  }
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.handleInactiveMountPendingQueues(deadMountIds, m_batchSize, useCase, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
  // See the active-queue handler for why only a clean, empty batch may retire the heartbeat.
  if (outcome.isCleanAndEmpty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, useCase, schedulerdb::QueueStage::Pending, m_lc);
  }
}

ArchiveInactiveMountActiveQueueRoutine::ArchiveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                               RelationalDB& pgs,
                                                                               size_t batchSize,
                                                                               uint64_t inactiveTimeLimit,
                                                                               uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "ArchiveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void ArchiveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(schedulerdb::QueueUseCase::Archive);
}

RetrieveInactiveMountActiveQueueRoutine::RetrieveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                                 RelationalDB& pgs,
                                                                                 size_t batchSize,
                                                                                 uint64_t inactiveTimeLimit,
                                                                                 uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RetrieveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void RetrieveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(schedulerdb::QueueUseCase::Retrieve);
}

RepackRetrieveInactiveMountActiveQueueRoutine::RepackRetrieveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                                             RelationalDB& pgs,
                                                                                             size_t batchSize,
                                                                                             uint64_t inactiveTimeLimit,
                                                                                             uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackRetrieveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void RepackRetrieveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(schedulerdb::QueueUseCase::RepackRetrieve);
}

RepackArchiveInactiveMountActiveQueueRoutine::RepackArchiveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                                           RelationalDB& pgs,
                                                                                           size_t batchSize,
                                                                                           uint64_t inactiveTimeLimit,
                                                                                           uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackArchiveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void RepackArchiveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(schedulerdb::QueueUseCase::RepackArchive);
}

ArchiveInactiveMountPendingQueueRoutine::ArchiveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                                                 RelationalDB& pgs,
                                                                                 size_t batchSize,
                                                                                 uint64_t inactiveTimeLimit,
                                                                                 uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "ArchiveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void ArchiveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(schedulerdb::QueueUseCase::Archive);
}

RetrieveInactiveMountPendingQueueRoutine::RetrieveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                                                   RelationalDB& pgs,
                                                                                   size_t batchSize,
                                                                                   uint64_t inactiveTimeLimit,
                                                                                   uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RetrieveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void RetrieveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(schedulerdb::QueueUseCase::Retrieve);
}

RepackRetrieveInactiveMountPendingQueueRoutine::RepackRetrieveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  size_t batchSize,
  uint64_t inactiveTimeLimit,
  uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackRetrieveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void RepackRetrieveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(schedulerdb::QueueUseCase::RepackRetrieve);
}

RepackArchiveInactiveMountPendingQueueRoutine::RepackArchiveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                                                             RelationalDB& pgs,
                                                                                             size_t batchSize,
                                                                                             uint64_t inactiveTimeLimit,
                                                                                             uint32_t softTimeoutSecs)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackArchiveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit,
                                    softTimeoutSecs) {}

void RepackArchiveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(schedulerdb::QueueUseCase::RepackArchive);
}

}  // namespace cta::maintd
