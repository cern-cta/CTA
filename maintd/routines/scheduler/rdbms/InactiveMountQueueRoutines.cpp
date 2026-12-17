/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "InactiveMountQueueRoutines.hpp"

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
                                                  bool isArchive,
                                                  bool isRepack,
                                                  bool isPending) {
  if (isArchive) {
    if (isRepack) {
      return isPending ? deadMounts.archiveRepackPending : deadMounts.archiveRepackActive;
    } else {
      return isPending ? deadMounts.archivePending : deadMounts.archiveActive;
    }
  } else {  // Retrieve queue
    if (isRepack) {
      return isPending ? deadMounts.retrieveRepackPending : deadMounts.retrieveRepackActive;
    } else {
      return isPending ? deadMounts.retrievePending : deadMounts.retrieveActive;
    }
  }
}

void InactiveMountQueueRoutineBase::handleInactiveMountActiveQueueRoutine(bool isArchive, bool isRepack) {
  cta::utils::Timer totalTime;
  // Discovery is the expensive query, and the dead set cannot grow while we drain it, so it runs
  // once per execution rather than once per batch.
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_RelationalDB.getDeadMounts(m_inactiveTimeLimit, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, false /* isPending */);
  if (deadMountIds.empty()) {
    return;
  }
  // A dead mount abandons its whole queue at once, so one batch per cycle would recover it at a
  // fixed trickle. Keep going while the queue reports more, within this execution's budget.
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.handleInactiveMountActiveQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
  // Retire the heartbeat only on a clean, genuinely empty check. Never on a deferred/failed batch,
  // where selected==0 would otherwise look like "nothing left", and never merely because the loop
  // ended: a budget cutoff leaves a full page behind, and isCleanAndEmpty() is false there.
  if (outcome.isCleanAndEmpty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, false /* isPending */, m_lc);
  }
}

void InactiveMountQueueRoutineBase::handleInactiveMountPendingQueueRoutine(bool isArchive, bool isRepack) {
  cta::utils::Timer totalTime;
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_RelationalDB.getDeadMounts(m_inactiveTimeLimit, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, true /* isPending */);
  if (deadMountIds.empty()) {
    return;
  }
  RunOutcome outcome;
  do {
    outcome = m_RelationalDB.handleInactiveMountPendingQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  } while (outcome.hasBacklog() && totalTime.secs() < m_softTimeoutSecs);
  // See the active-queue handler above for why only isCleanAndEmpty() may retire the heartbeat.
  if (outcome.isCleanAndEmpty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, true /* isPending */, m_lc);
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
  handleInactiveMountActiveQueueRoutine(true /* isArchive */, false /* isRepack */);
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
  handleInactiveMountActiveQueueRoutine(false /* isArchive */, false /* isRepack */);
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
  handleInactiveMountActiveQueueRoutine(false /* isArchive */, true /* isRepack */);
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
  handleInactiveMountActiveQueueRoutine(true /* isArchive */, true /* isRepack */);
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
  handleInactiveMountPendingQueueRoutine(true /* isArchive */, false /* isRepack */);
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
  handleInactiveMountPendingQueueRoutine(false /* isArchive */, false /* isRepack */);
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
  handleInactiveMountPendingQueueRoutine(false /* isArchive */, true /* isRepack */);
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
  handleInactiveMountPendingQueueRoutine(true /* isArchive */, true /* isRepack */);
}

}  // namespace cta::maintd
