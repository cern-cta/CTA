/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

-- The pgsched scheduler schema has no automated migration tooling today (unlike the catalogue
-- schema, which uses Liquibase under catalogue/cta-catalogue-schema/migrations/) - schema creation
-- only ever produces a fresh schema from postgres_scheduler_schema.sql. This file exists because
-- that gap matters here: AJS_WaitReplicasBeforeReportingFailureToDisk was added to
-- ARCHIVE_JOB_STATUS in postgres_scheduler_schema.sql, which only takes effect for a schema
-- created from scratch. An EXISTING scheduler schema's ARCHIVE_JOB_STATUS type still lacks this
-- value, and the new settlement SQL that writes it (failTransferBatchExceedRetries(), see
-- failure-handling.md) will fail against that schema with "invalid input value for enum
-- ARCHIVE_JOB_STATUS" the first time a user multi-copy archive request needs to park a copy.
--
-- Run this once against every existing scheduler schema, before deploying binaries built from
-- this change. Both parts are backward compatible with the currently deployed binaries (they never
-- write the new value, and extra indexes are transparent), so there is no window where schema and
-- binaries disagree and nothing needs draining. IF NOT EXISTS makes it safe to run more than once. ADD VALUE takes an
-- ACCESS EXCLUSIVE lock on the type for the duration of the statement but does not block readers
-- of rows already using the type - only concurrent DDL on the same type.
ALTER TYPE ARCHIVE_JOB_STATUS ADD VALUE IF NOT EXISTS 'AJS_WaitReplicasBeforeReportingFailureToDisk';

-- The same gap applies to the two indexes this change added to postgres_scheduler_schema.sql, which
-- an existing schema likewise never receives. They are not needed for correctness, but without the
-- first one every multi-copy repack completion check (lockRepackGroupRows(),
-- updateRepackJobSuccess()'s sibling lookup, moveFailedRepackJobBatchToFailedQueueTable()'s sibling
-- checks) full-scans REPACK_ARCHIVE_ACTIVE_QUEUE, and without the second the failed-batch sweeps'
-- STATUS scans have no STATUS-leading index.
--
-- CONCURRENTLY so neither build blocks writes on a live queue. It cannot run inside a transaction
-- block, so run this file WITHOUT psql --single-transaction. A failed CONCURRENTLY build leaves an
-- INVALID index behind: drop that index and run this again.
CREATE INDEX CONCURRENTLY IF NOT EXISTS IDX_REPACK_ARCHIVE_ACTIVE_QUEUE_REQUEST_GROUP
  ON REPACK_ARCHIVE_ACTIVE_QUEUE (REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID);
CREATE INDEX CONCURRENTLY IF NOT EXISTS IDX_REPACK_ARCHIVE_ACTIVE_QUEUE_POP
  ON REPACK_ARCHIVE_ACTIVE_QUEUE (STATUS, PRIORITY DESC, ARCHIVE_FILE_ID, JOB_ID);
