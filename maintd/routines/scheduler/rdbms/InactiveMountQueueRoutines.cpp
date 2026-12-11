/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "InactiveMountQueueRoutines.hpp"

namespace cta::maintd {

InactiveMountQueueRoutineBase::InactiveMountQueueRoutineBase(log::LogContext& lc,
                                                             RelationalDB& pgs,
                                                             size_t batchSize,
                                                             const std::string& routineName,
                                                             uint64_t inactiveTimeLimit)
    : m_lc(lc),
      m_RelationalDB(pgs),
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

void InactiveMountQueueRoutineBase::handleInactiveMountActiveQueueRoutine(bool isArchive, bool isRepack) {
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_RelationalDB.getDeadMounts(m_inactiveTimeLimit, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, false /* isPending */);
  auto outcome = m_RelationalDB.handleInactiveMountActiveQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  // Retire the heartbeat only on a clean, genuinely empty check - never on a deferred/failed batch,
  // where selected==0 would otherwise look like "nothing left".
  if (outcome.isCleanAndEmpty() && !deadMountIds.empty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, false /* isPending */, m_lc);
  }
}

void InactiveMountQueueRoutineBase::handleInactiveMountPendingQueueRoutine(bool isArchive, bool isRepack) {
  cta::common::dataStructures::DeadMountCandidateIDs deadCandidates =
    m_RelationalDB.getDeadMounts(m_inactiveTimeLimit, m_lc);
  std::vector<uint64_t> deadMountIds = getDeadMountVector(deadCandidates, isArchive, isRepack, true /* isPending */);
  auto outcome = m_RelationalDB.handleInactiveMountPendingQueues(deadMountIds, m_batchSize, isArchive, isRepack, m_lc);
  if (outcome.isCleanAndEmpty() && !deadMountIds.empty()) {
    m_RelationalDB.cleanMountLastFetchTimes(deadMountIds, isArchive, isRepack, true /* isPending */, m_lc);
  }
}

ArchiveInactiveMountActiveQueueRoutine::ArchiveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                               RelationalDB& pgs,
                                                                               size_t batchSize,
                                                                               uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc, pgs, batchSize, "ArchiveInactiveMountActiveQueueRoutine", inactiveTimeLimit) {}

void ArchiveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(true /* isArchive */, false /* isRepack */);
}

RetrieveInactiveMountActiveQueueRoutine::RetrieveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                                 RelationalDB& pgs,
                                                                                 size_t batchSize,
                                                                                 uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc, pgs, batchSize, "RetrieveInactiveMountActiveQueueRoutine", inactiveTimeLimit) {}

void RetrieveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(false /* isArchive */, false /* isRepack */);
}

RepackRetrieveInactiveMountActiveQueueRoutine::RepackRetrieveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                                             RelationalDB& pgs,
                                                                                             size_t batchSize,
                                                                                             uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackRetrieveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

void RepackRetrieveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(false /* isArchive */, true /* isRepack */);
}

RepackArchiveInactiveMountActiveQueueRoutine::RepackArchiveInactiveMountActiveQueueRoutine(log::LogContext& lc,
                                                                                           RelationalDB& pgs,
                                                                                           size_t batchSize,
                                                                                           uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackArchiveInactiveMountActiveQueueRoutine",
                                    inactiveTimeLimit) {}

void RepackArchiveInactiveMountActiveQueueRoutine::execute() {
  handleInactiveMountActiveQueueRoutine(true /* isArchive */, true /* isRepack */);
}

ArchiveInactiveMountPendingQueueRoutine::ArchiveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                                                 RelationalDB& pgs,
                                                                                 size_t batchSize,
                                                                                 uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc, pgs, batchSize, "ArchiveInactiveMountPendingQueueRoutine", inactiveTimeLimit) {}

void ArchiveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(true /* isArchive */, false /* isRepack */);
}

RetrieveInactiveMountPendingQueueRoutine::RetrieveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                                                   RelationalDB& pgs,
                                                                                   size_t batchSize,
                                                                                   uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc, pgs, batchSize, "RetrieveInactiveMountPendingQueueRoutine", inactiveTimeLimit) {
}

void RetrieveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(false /* isArchive */, false /* isRepack */);
}

RepackRetrieveInactiveMountPendingQueueRoutine::RepackRetrieveInactiveMountPendingQueueRoutine(
  log::LogContext& lc,
  RelationalDB& pgs,
  size_t batchSize,
  uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackRetrieveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

void RepackRetrieveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(false /* isArchive */, true /* isRepack */);
}

RepackArchiveInactiveMountPendingQueueRoutine::RepackArchiveInactiveMountPendingQueueRoutine(log::LogContext& lc,
                                                                                             RelationalDB& pgs,
                                                                                             size_t batchSize,
                                                                                             uint64_t inactiveTimeLimit)
    : InactiveMountQueueRoutineBase(lc,
                                    pgs,
                                    batchSize,
                                    "RepackArchiveInactiveMountPendingQueueRoutine",
                                    inactiveTimeLimit) {}

void RepackArchiveInactiveMountPendingQueueRoutine::execute() {
  handleInactiveMountPendingQueueRoutine(true /* isArchive */, true /* isRepack */);
}

}  // namespace cta::maintd
