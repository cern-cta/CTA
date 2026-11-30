/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "InactiveMountQueueRoutines.hpp"

#include <utility>

namespace cta::maintd {

InactiveMountQueueRoutineBase::InactiveMountQueueRoutineBase(log::LogContext& lc,
                                                             RelationalDB& pgs,
                                                             std::shared_ptr<DeadMountCache> deadMountCache,
                                                             size_t batchSize,
                                                             const std::string& routineName,
                                                             uint64_t inactiveTimeLimit)
    : m_lc(lc),
      m_RelationalDB(pgs),
      m_deadMountCache(std::move(deadMountCache)),
      m_batchSize(batchSize),
      m_routineName(routineName),
      m_inactiveTimeLimit(inactiveTimeLimit) {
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

BatchOutcome
InactiveMountQueueRoutineBase::handleInactiveMountActiveQueueRoutine(bool isArchive, bool isRepack, uint64_t roundSeq) {
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_deadMountCache->getDeadMounts(m_inactiveTimeLimit, roundSeq, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, false /* isPending */);
  auto outcome = m_RelationalDB.handleInactiveMountActiveQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  // Retire the heartbeat only on a clean, genuinely empty check - never on a deferred/failed batch,
  // where selected==0 would otherwise look like "nothing left".
  if (outcome.cleanAndEmpty() && !deadMountIds.empty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, false /* isPending */, m_lc);
  }
  // The outcome goes to the runner's drain loop unchanged: another round only on committed progress
  // over a full batch, so a short, empty, deferred or fully-locked batch ends this routine's drain
  // until the next regular cycle.
  return outcome;
}

BatchOutcome InactiveMountQueueRoutineBase::handleInactiveMountPendingQueueRoutine(bool isArchive,
                                                                                   bool isRepack,
                                                                                   uint64_t roundSeq) {
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_deadMountCache->getDeadMounts(m_inactiveTimeLimit, roundSeq, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, true /* isPending */);
  auto outcome = m_RelationalDB.handleInactiveMountPendingQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  if (outcome.cleanAndEmpty() && !deadMountIds.empty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, true /* isPending */, m_lc);
  }
  return outcome;
}

ArchiveInactiveMountActiveQueueRoutine::ArchiveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "ArchiveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome ArchiveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(true /* isArchive */, false /* isRepack */, roundSeq);
}

RetrieveInactiveMountActiveQueueRoutine::RetrieveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RetrieveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome RetrieveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(false /* isArchive */, false /* isRepack */, roundSeq);
}

RepackRetrieveInactiveMountActiveQueueRoutine::RepackRetrieveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackRetrieveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome RepackRetrieveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(false /* isArchive */, true /* isRepack */, roundSeq);
}

RepackArchiveInactiveMountActiveQueueRoutine::RepackArchiveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackArchiveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome RepackArchiveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(true /* isArchive */, true /* isRepack */, roundSeq);
}

ArchiveInactiveMountPendingQueueRoutine::ArchiveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "ArchiveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome ArchiveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(true /* isArchive */, false /* isRepack */, roundSeq);
}

RetrieveInactiveMountPendingQueueRoutine::RetrieveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RetrieveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome RetrieveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(false /* isArchive */, false /* isRepack */, roundSeq);
}

RepackRetrieveInactiveMountPendingQueueRoutine::RepackRetrieveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackRetrieveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome RepackRetrieveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(false /* isArchive */, true /* isRepack */, roundSeq);
}

RepackArchiveInactiveMountPendingQueueRoutine::RepackArchiveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackArchiveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

BatchOutcome RepackArchiveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(true /* isArchive */, true /* isRepack */, roundSeq);
}

}  // namespace cta::maintd
