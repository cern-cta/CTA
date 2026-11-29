/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "InactiveMountQueueRoutines.hpp"

#include <utility>

namespace cta::maintd {

InactiveMountQueueRoutineBase::InactiveMountQueueRoutineBase(log::LogContext& lc,
                                                             catalogue::Catalogue& catalogue,
                                                             RelationalDB& pgs,
                                                             std::shared_ptr<DeadMountCache> deadMountCache,
                                                             size_t batchSize,
                                                             const std::string& routineName,
                                                             uint64_t inactiveTimeLimit)
    : m_lc(lc),
      m_catalogue(catalogue),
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

RoutineOutcome
InactiveMountQueueRoutineBase::handleInactiveMountActiveQueueRoutine(bool isArchive, bool isRepack, uint64_t roundSeq) {
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_deadMountCache->getDeadMounts(m_inactiveTimeLimit, roundSeq, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, false /* isPending */);
  auto result = m_RelationalDB.handleInactiveMountActiveQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  // Retire the heartbeat only on a clean, genuinely empty check - never on a deferred/failed batch,
  // where selected==0 would otherwise look like "nothing left".
  if (!result.deferred && result.selected == 0 && !deadMountIds.empty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, false /* isPending */, m_lc);
  }
  RoutineOutcome outcome;
  outcome.madeProgress = result.committed > 0;
  // A full batch with committed progress is worth another round; a short, empty, deferred or
  // fully-locked batch ends the drain for this routine until the next regular cycle.
  outcome.backlogLikely = !result.deferred && result.selected == m_batchSize;
  return outcome;
}

RoutineOutcome InactiveMountQueueRoutineBase::handleInactiveMountPendingQueueRoutine(bool isArchive,
                                                                                     bool isRepack,
                                                                                     uint64_t roundSeq) {
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_deadMountCache->getDeadMounts(m_inactiveTimeLimit, roundSeq, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, true /* isPending */);
  auto result = m_RelationalDB.handleInactiveMountPendingQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  if (!result.deferred && result.selected == 0 && !deadMountIds.empty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, true /* isPending */, m_lc);
  }
  RoutineOutcome outcome;
  outcome.madeProgress = result.committed > 0;
  outcome.backlogLikely = !result.deferred && result.selected == m_batchSize;
  return outcome;
}

ArchiveInactiveMountActiveQueueRoutine::ArchiveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "ArchiveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome ArchiveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(true /* isArchive */, false /* isRepack */, roundSeq);
}

RetrieveInactiveMountActiveQueueRoutine::RetrieveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RetrieveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome RetrieveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(false /* isArchive */, false /* isRepack */, roundSeq);
}

RepackRetrieveInactiveMountActiveQueueRoutine::RepackRetrieveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackRetrieveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome RepackRetrieveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(false /* isArchive */, true /* isRepack */, roundSeq);
}

RepackArchiveInactiveMountActiveQueueRoutine::RepackArchiveInactiveMountActiveQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackArchiveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome RepackArchiveInactiveMountActiveQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountActiveQueueRoutine(true /* isArchive */, true /* isRepack */, roundSeq);
}

ArchiveInactiveMountPendingQueueRoutine::ArchiveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "ArchiveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome ArchiveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(true /* isArchive */, false /* isRepack */, roundSeq);
}

RetrieveInactiveMountPendingQueueRoutine::RetrieveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RetrieveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome RetrieveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(false /* isArchive */, false /* isRepack */, roundSeq);
}

RepackRetrieveInactiveMountPendingQueueRoutine::RepackRetrieveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackRetrieveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome RepackRetrieveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(false /* isArchive */, true /* isRepack */, roundSeq);
}

RepackArchiveInactiveMountPendingQueueRoutine::RepackArchiveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  catalogue::Catalogue& catalogue,
  RelationalDB& pgs,
  std::shared_ptr<DeadMountCache> deadMountCache,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    catalogue,
                                    pgs,
                                    std::move(deadMountCache),
                                    batchSize,
                                    "RepackArchiveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

RoutineOutcome RepackArchiveInactiveMountPendingQueueRoutine::runBatch(uint64_t roundSeq) {
  return handleInactiveMountPendingQueueRoutine(true /* isArchive */, true /* isRepack */, roundSeq);
}

}  // namespace cta::maintd
