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

// What this file exists to pin: the QUEUE_TYPE the writer stores and the one the heartbeat
// retirement matches on are the same string. Both go through queueType(); a disagreement of one
// separator, say "ARCHIVE_ACTIVE" against "ARCHIVE__ACTIVE", leaves that DELETE matching no row.
TEST(QueueNames, WrittenAndMatchedQueueTypeAgree) {
  for (const auto useCase : kAllUseCases) {
    for (const auto stage : {QueueStage::Active, QueueStage::Pending}) {
      const std::string written = cta::schedulerdb::postgres::getQueueType(stage == QueueStage::Active,
                                                                           isRepackUseCase(useCase),
                                                                           isArchiveUseCase(useCase));
      EXPECT_EQ(written, cta::schedulerdb::queueType(useCase, stage));
      // A doubled separator is the mistake this shape of name invites.
      EXPECT_EQ(std::string::npos, written.find("__")) << "written=" << written;
    }
  }
}

// Pinned because these values are stored in live databases: renaming one is a migration.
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

// No mount owns a failed queue, so asking for its heartbeat is a bug, not a wrong string.
TEST(QueueNames, FailedStageHasNoQueueType) {
  EXPECT_THROW(cta::schedulerdb::queueType(QueueUseCase::Archive, QueueStage::Failed), cta::exception::Exception);
}

// The daemon registers one routine per queue from these lists, so their contents are the contract.
TEST(QueueNames, RoutineSubsetsCoverTheRightQueues) {
  // The retention guard iterates this; a queue missing here loses its heartbeat protection.
  EXPECT_EQ(4u, cta::schedulerdb::allQueueUseCases().size());
  EXPECT_EQ(cta::schedulerdb::allQueueUseCases(), cta::schedulerdb::failedQueues());
  // User queues only: repack reporting has its own routines.
  const auto reporting = cta::schedulerdb::reportingQueues();
  ASSERT_EQ(2u, reporting.size());
  EXPECT_EQ(QueueUseCase::Archive, reporting[0]);
  EXPECT_EQ(QueueUseCase::Retrieve, reporting[1]);
}

}  // namespace unitTests
