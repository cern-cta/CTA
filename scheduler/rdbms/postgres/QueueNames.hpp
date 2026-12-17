/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <string>
#include <vector>

namespace cta::schedulerdb {

/**
 * One vocabulary for naming the scheduler's job queues, so the same queue is spelled the same way
 * everywhere.
 *
 * A queue is identified by two independent things: WHICH workload it carries (QueueUseCase) and
 * WHICH stage of the job lifecycle it holds (QueueStage). Every table name and every
 * MOUNT_QUEUE_LAST_FETCH.QUEUE_TYPE value is built from that pair by the functions below, which are
 * the only places those strings are formed.
 *
 * This replaces three competing spellings that used to coexist: a (bool isArchive, bool isRepack)
 * pair, one enum per method naming the tables it applied to, and string literals inlined in SQL.
 * Keeping the pair in one place is not cosmetic: the writer and the reader of QUEUE_TYPE used to
 * build the value with different code, and disagreed on the separator, so a heartbeat DELETE could
 * never match the row it was meant to remove.
 */

/// The workload a queue carries. Also the prefix every one of its table names starts with.
enum class QueueUseCase { Archive, Retrieve, RepackArchive, RepackRetrieve };

/// The stage of the job lifecycle a queue holds.
/// Failed has no QUEUE_TYPE: heartbeats track only the queues a mount actively works.
enum class QueueStage { Active, Pending, Failed };

/// "ARCHIVE_", "RETRIEVE_", "REPACK_ARCHIVE_", "REPACK_RETRIEVE_".
std::string queuePrefix(QueueUseCase useCase);

/// The queue's table, e.g. ARCHIVE_FAILED_QUEUE or REPACK_RETRIEVE_PENDING_QUEUE.
std::string queueTable(QueueUseCase useCase, QueueStage stage);

/// The MOUNT_QUEUE_LAST_FETCH.QUEUE_TYPE value, e.g. ARCHIVE_ACTIVE or REPACK_RETRIEVE_PENDING.
/// Throws for QueueStage::Failed, which has no heartbeat.
std::string queueType(QueueUseCase useCase, QueueStage stage);

/// Every queue, for callers that must cover all of them (such as the heartbeat retention guard,
/// which has to consider every queue a mount could still own rows in).
std::vector<QueueUseCase> allQueueUseCases();

/// The queues the failed-job retention applies to: all four of them.
std::vector<QueueUseCase> failedQueues();

/// The queues whose abandoned reports are resubmitted by resetting IS_REPORTING: the two user
/// queues only. Repack reports are driven by the repack report routines, not by that flag.
std::vector<QueueUseCase> reportingQueues();

}  // namespace cta::schedulerdb
