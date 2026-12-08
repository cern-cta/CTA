/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "common/log/LogContext.hpp"
#include "scheduler/rdbms/RelationalDB.hpp"
#include "scheduler/rdbms/RunOutcome.hpp"
#include "scheduler/rdbms/postgres/Enums.hpp"
#include "scheduler/rdbms/postgres/Transaction.hpp"

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace cta::schedulerdb {

/**
 * The transactional half of the dead-mount archive rescue, behind
 * RelationalDB::rescueOrphanedArchiveJobs(), whose declaration carries the caller-facing contract.
 * One instance performs one rescue: construct it with the page the caller fetched and reconciled,
 * call run() once, discard it. The constructor reference parameters must outlive run().
 *
 * The structure enforces the rescue's central invariant: every phase works off the member state
 * built from the candidates passed in, so nothing here can scan in rows the catalogue was never
 * asked about. run() holds the phases in one transaction; a throw anywhere rolls the whole rescue
 * back and the page is re-found on a later pass.
 */
class DeadMountArchiveRescue {
public:
  DeadMountArchiveRescue(rdbms::ConnPool& connPool,
                         const std::vector<uint64_t>& deadMountIds,
                         std::string mountIdsArray,
                         const std::vector<RelationalDB::OrphanedArchiveJobIdentity>& candidates,
                         const std::set<uint64_t>& confirmedJobIds,
                         const std::map<uint64_t, std::string>& vidCorrections,
                         bool isRepack,
                         std::string queueTypePrefix);

  RunOutcome run(log::LogContext& lc);

private:
  /// Split the candidates into the confirmed bucket (with their reconciled VIDs) and the requeue
  /// id list, and collect the multi-copy jobs whose groups need the canonical pre-lock.
  void partitionCandidates();

  /// Row-lock every touched group in the canonical order before either bucket takes its own locks.
  void preLockTouchedGroups(Transaction& txn);

  /// Re-check each confirmed job under FOR UPDATE: same dead mount, VID, transfer status, not
  /// reporting. Anything else is a live new attempt and is left alone.
  void revalidateConfirmedUnderLock(Transaction& txn);

  /// Sort the revalidated confirmations into single-copy, user multi-copy and repack replays.
  void buildConfirmedBuckets();

  /// Point a revalidated row at the tape the catalogue really holds the copy on, before the replay
  /// settles it, so the success sweep credits the right destination.
  void applyVidCorrections(Transaction& txn);

  /// Requeue the unconfirmed bucket, re-selected by id and revalidated under FOR UPDATE SKIP
  /// LOCKED. Returns the rows requeued.
  uint64_t requeueUnconfirmed(Transaction& txn);

  /// Replay the completion transition for each confirmed bucket. Returns the rows completed.
  uint64_t replayCompletions(Transaction& txn);

  static void appendId(std::string& list, uint64_t jobId);

  rdbms::ConnPool& m_connPool;
  const std::vector<uint64_t>& m_deadMountIds;
  const std::string m_mountIdsArray;  ///< m_deadMountIds joined for SQL ANY(ARRAY[...]) clauses.
  const std::vector<RelationalDB::OrphanedArchiveJobIdentity>& m_candidates;
  const std::set<uint64_t>& m_confirmedJobIds;
  const std::map<uint64_t, std::string>& m_vidCorrections;
  const bool m_isRepack;
  const std::string m_queueTypePrefix;
  const ArchiveJobStatus m_transferStatus;

  // Built by partitionCandidates().
  std::string m_requeueCandidateIdList;
  std::vector<std::pair<uint64_t, std::string>> m_confirmedJobVids;
  std::vector<std::string> m_groupLockJobIds;
  // Built by revalidateConfirmedUnderLock(), consumed by the bucket build and the VID fixes.
  std::set<uint64_t> m_revalidatedConfirmed;
  // Built by buildConfirmedBuckets(), consumed by replayCompletions().
  std::string m_confirmedSingleCopyIdList;
  std::vector<std::string> m_confirmedMultiCopy;
  std::vector<std::string> m_confirmedRepack;
};

}  // namespace cta::schedulerdb
