/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <string>
#include <vector>

namespace cta::schedulerdb {

/**
 * A queue is a workload (QueueUseCase) plus a lifecycle stage (QueueStage), and the functions below
 * are the only place its table name and its MOUNT_QUEUE_LAST_FETCH.QUEUE_TYPE value are built.
 * Build them nowhere else. Two places spelling QUEUE_TYPE out for themselves can disagree by a
 * single separator, and a retirement DELETE that matches no row fails silently.
 */

/// The workload a queue carries. Also the prefix every one of its table names starts with.
enum class QueueUseCase { Archive, Retrieve, RepackArchive, RepackRetrieve };

/// The stage of the job lifecycle a queue holds.
/// Failed has no QUEUE_TYPE: heartbeats track only the queues a mount actively works.
enum class QueueStage { Active, Pending, Failed };

/// "ARCHIVE_", "RETRIEVE_", "REPACK_ARCHIVE_", "REPACK_RETRIEVE_".
std::string queuePrefix(QueueUseCase useCase);

/// True for Archive and RepackArchive: the two queues with a catalogue write behind them.
bool isArchiveQueue(QueueUseCase useCase);

/// True for RepackArchive and RepackRetrieve.
bool isRepackQueue(QueueUseCase useCase);

/// The queue's table, e.g. ARCHIVE_FAILED_QUEUE or REPACK_RETRIEVE_PENDING_QUEUE.
std::string queueTable(QueueUseCase useCase, QueueStage stage);

/// The MOUNT_QUEUE_LAST_FETCH.QUEUE_TYPE value, e.g. ARCHIVE_ACTIVE or REPACK_RETRIEVE_PENDING.
/// Throws for QueueStage::Failed, which has no heartbeat.
std::string queueType(QueueUseCase useCase, QueueStage stage);

/// Every queue, for callers that must cover all of them.
std::vector<QueueUseCase> allQueueUseCases();

/// The queues the failed-job retention applies to: all four of them.
std::vector<QueueUseCase> failedQueues();

/// The queues with disk reports to resubmit: the user ones. Repack reporting has its own routines.
std::vector<QueueUseCase> reportingQueues();

}  // namespace cta::schedulerdb
