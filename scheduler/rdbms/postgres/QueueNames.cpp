/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "scheduler/rdbms/postgres/QueueNames.hpp"

#include "common/exception/Exception.hpp"

namespace cta::schedulerdb {

std::string queuePrefix(QueueUseCase useCase) {
  switch (useCase) {
    case QueueUseCase::Archive:
      return "ARCHIVE_";
    case QueueUseCase::Retrieve:
      return "RETRIEVE_";
    case QueueUseCase::RepackArchive:
      return "REPACK_ARCHIVE_";
    case QueueUseCase::RepackRetrieve:
      return "REPACK_RETRIEVE_";
  }
  throw exception::Exception("In cta::schedulerdb::queuePrefix(): unknown QueueUseCase value.");
}

bool isArchiveQueue(QueueUseCase useCase) {
  return useCase == QueueUseCase::Archive || useCase == QueueUseCase::RepackArchive;
}

bool isRepackQueue(QueueUseCase useCase) {
  return useCase == QueueUseCase::RepackArchive || useCase == QueueUseCase::RepackRetrieve;
}

namespace {

const char* stageSuffix(QueueStage stage) {
  switch (stage) {
    case QueueStage::Active:
      return "ACTIVE";
    case QueueStage::Pending:
      return "PENDING";
    case QueueStage::Failed:
      return "FAILED";
  }
  throw exception::Exception("In cta::schedulerdb::stageSuffix(): unknown QueueStage value.");
}

}  // namespace

std::string queueTable(QueueUseCase useCase, QueueStage stage) {
  return queuePrefix(useCase) + stageSuffix(stage) + "_QUEUE";
}

std::string queueType(QueueUseCase useCase, QueueStage stage) {
  if (stage == QueueStage::Failed) {
    // A failed queue has no heartbeat: a mount owns a job only while it is working it.
    throw exception::Exception("In cta::schedulerdb::queueType(): QueueStage::Failed has no QUEUE_TYPE.");
  }
  // Note the single separator: queuePrefix() already ends in '_'.
  return queuePrefix(useCase) + stageSuffix(stage);
}

std::vector<QueueUseCase> allQueueUseCases() {
  return {QueueUseCase::Archive, QueueUseCase::Retrieve, QueueUseCase::RepackArchive, QueueUseCase::RepackRetrieve};
}

std::vector<QueueUseCase> failedQueues() {
  // Deliberately the same list as allQueueUseCases(): every queue has a failed table and the
  // retention sweep covers all of them. A queue that must be left out would be dropped here.
  return allQueueUseCases();
}

std::vector<QueueUseCase> reportingQueues() {
  return {QueueUseCase::Archive, QueueUseCase::Retrieve};
}

}  // namespace cta::schedulerdb
