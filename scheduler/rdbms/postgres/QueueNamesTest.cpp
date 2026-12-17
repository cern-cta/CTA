/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/postgres/QueueNames.hpp"

#include "common/exception/Exception.hpp"
#include "scheduler/rdbms/postgres/CommonQueueUtils.hpp"

#include <gtest/gtest.h>
#include <string>

namespace unitTests {

using cta::schedulerdb::QueueStage;
using cta::schedulerdb::QueueUseCase;

namespace {

constexpr QueueUseCase kAllUseCases[] = {QueueUseCase::Archive,
                                         QueueUseCase::Retrieve,
                                         QueueUseCase::RepackArchive,
                                         QueueUseCase::RepackRetrieve};

bool isArchiveUseCase(QueueUseCase useCase) {
  return useCase == QueueUseCase::Archive || useCase == QueueUseCase::RepackArchive;
}

bool isRepackUseCase(QueueUseCase useCase) {
  return useCase == QueueUseCase::RepackArchive || useCase == QueueUseCase::RepackRetrieve;
}

}  // namespace

// The regression this file exists for. MOUNT_QUEUE_LAST_FETCH.QUEUE_TYPE used to be assembled
// separately by the writer (postgres::getQueueType()) and by the reader that retires a heartbeat
// (RelationalDB::cleanMountLastFetchTimes()). The two disagreed on the separator, the writer
// storing "ARCHIVE_ACTIVE" while the reader matched "ARCHIVE__ACTIVE", so the retirement DELETE
// never matched a row for any of the eight combinations. Both now go through queueType().
TEST(QueueNames, WrittenAndMatchedQueueTypeAgree) {
  for (const auto useCase : kAllUseCases) {
    for (const auto stage : {QueueStage::Active, QueueStage::Pending}) {
      const std::string written = cta::schedulerdb::postgres::getQueueType(stage == QueueStage::Active,
                                                                           isRepackUseCase(useCase),
                                                                           isArchiveUseCase(useCase));
      EXPECT_EQ(written, cta::schedulerdb::queueType(useCase, stage));
      // A doubled separator is the specific shape of the old bug.
      EXPECT_EQ(std::string::npos, written.find("__")) << "written=" << written;
    }
  }
}

// The exact strings the schema and the heartbeat SQL use, pinned so a refactor of the enums cannot
// silently rename a value that is stored in a live database.
TEST(QueueNames, QueueTypeValuesAreTheStoredOnes) {
  EXPECT_EQ("ARCHIVE_ACTIVE", cta::schedulerdb::queueType(QueueUseCase::Archive, QueueStage::Active));
  EXPECT_EQ("ARCHIVE_PENDING", cta::schedulerdb::queueType(QueueUseCase::Archive, QueueStage::Pending));
  EXPECT_EQ("RETRIEVE_ACTIVE", cta::schedulerdb::queueType(QueueUseCase::Retrieve, QueueStage::Active));
  EXPECT_EQ("RETRIEVE_PENDING", cta::schedulerdb::queueType(QueueUseCase::Retrieve, QueueStage::Pending));
  EXPECT_EQ("REPACK_ARCHIVE_ACTIVE", cta::schedulerdb::queueType(QueueUseCase::RepackArchive, QueueStage::Active));
  EXPECT_EQ("REPACK_ARCHIVE_PENDING", cta::schedulerdb::queueType(QueueUseCase::RepackArchive, QueueStage::Pending));
  EXPECT_EQ("REPACK_RETRIEVE_ACTIVE", cta::schedulerdb::queueType(QueueUseCase::RepackRetrieve, QueueStage::Active));
  EXPECT_EQ("REPACK_RETRIEVE_PENDING", cta::schedulerdb::queueType(QueueUseCase::RepackRetrieve, QueueStage::Pending));
}

// Table names, pinned against the schema for the same reason.
TEST(QueueNames, TableNamesMatchTheSchema) {
  EXPECT_EQ("ARCHIVE_ACTIVE_QUEUE", cta::schedulerdb::queueTable(QueueUseCase::Archive, QueueStage::Active));
  EXPECT_EQ("ARCHIVE_PENDING_QUEUE", cta::schedulerdb::queueTable(QueueUseCase::Archive, QueueStage::Pending));
  EXPECT_EQ("ARCHIVE_FAILED_QUEUE", cta::schedulerdb::queueTable(QueueUseCase::Archive, QueueStage::Failed));
  EXPECT_EQ("RETRIEVE_FAILED_QUEUE", cta::schedulerdb::queueTable(QueueUseCase::Retrieve, QueueStage::Failed));
  EXPECT_EQ("REPACK_ARCHIVE_FAILED_QUEUE",
            cta::schedulerdb::queueTable(QueueUseCase::RepackArchive, QueueStage::Failed));
  EXPECT_EQ("REPACK_RETRIEVE_PENDING_QUEUE",
            cta::schedulerdb::queueTable(QueueUseCase::RepackRetrieve, QueueStage::Pending));
}

// A failed queue is not something a mount owns, so it has no heartbeat and asking for one is a
// programming error rather than a silently wrong string.
TEST(QueueNames, FailedStageHasNoQueueType) {
  EXPECT_THROW(cta::schedulerdb::queueType(QueueUseCase::Archive, QueueStage::Failed), cta::exception::Exception);
}

// The daemon registers one routine per queue from these lists, so their contents are the contract.
TEST(QueueNames, RoutineSubsetsCoverTheRightQueues) {
  // The heartbeat retention guard iterates this, so a queue missing here would let a heartbeat be
  // retired while that queue still holds the mount's rows.
  EXPECT_EQ(4u, cta::schedulerdb::allQueueUseCases().size());
  EXPECT_EQ(cta::schedulerdb::allQueueUseCases(), cta::schedulerdb::failedQueues());
  // Only the user queues: repack reports are driven by the repack report routines, not IS_REPORTING.
  const auto reporting = cta::schedulerdb::reportingQueues();
  ASSERT_EQ(2u, reporting.size());
  EXPECT_EQ(QueueUseCase::Archive, reporting[0]);
  EXPECT_EQ(QueueUseCase::Retrieve, reporting[1]);
}

}  // namespace unitTests
