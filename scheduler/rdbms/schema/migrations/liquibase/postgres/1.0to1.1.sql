--liquibase formatted sql

/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

/* Upgrades an existing scheduler schema to what postgres_scheduler_schema.sql now creates from
 * scratch: the AJS_WaitReplicasBeforeReportingFailureToDisk enum value, which the multi-copy
 * settlement SQL writes (failTransferBatchExceedRetries(), see failure-handling.md), and the two
 * REPACK_ARCHIVE_ACTIVE_QUEUE indexes. Run it once per scheduler schema, before deploying binaries
 * built from this version; both changes are backward compatible with the 1.0 binaries, so nothing
 * needs draining. Follows the catalogue's Liquibase convention, see
 * docs/content/dev/internals/shared-state/catalogue/migration-scripts.md; the scheduler schema is
 * not in the connection's default search_path, so point Liquibase at it with defaultSchemaName. */

--changeset guenther:1 failOnError:true dbms:postgresql
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:"1.0" SELECT CONCAT(CONCAT(CAST(SCHEMA_VERSION_MAJOR as VARCHAR(10)),'.'), CAST(SCHEMA_VERSION_MINOR AS VARCHAR(10))) AS SCHEDULER_VERSION FROM CTA_SCHEDULER;
UPDATE CTA_SCHEDULER SET STATUS='UPGRADING';
UPDATE CTA_SCHEDULER SET NEXT_SCHEMA_VERSION_MAJOR=1;
UPDATE CTA_SCHEDULER SET NEXT_SCHEMA_VERSION_MINOR=1;
--rollback UPDATE CTA_SCHEDULER SET NEXT_SCHEMA_VERSION_MAJOR=NULL;
--rollback UPDATE CTA_SCHEDULER SET NEXT_SCHEMA_VERSION_MINOR=NULL;
--rollback UPDATE CTA_SCHEDULER SET STATUS='PRODUCTION';

--changeset guenther:2 failOnError:true dbms:postgresql runInTransaction:false
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:"1.0" SELECT CONCAT(CONCAT(CAST(SCHEMA_VERSION_MAJOR as VARCHAR(10)),'.'), CAST(SCHEMA_VERSION_MINOR AS VARCHAR(10))) AS SCHEDULER_VERSION FROM CTA_SCHEDULER;
/* runInTransaction:false because ADD VALUE cannot run in a transaction block on PostgreSQL < 12,
 * and on newer versions the added value would be unusable until the transaction commits. Enum
 * values cannot be dropped again, so there is no rollback; IF NOT EXISTS makes a re-run a no-op.
 * ADD VALUE locks the type only against concurrent DDL, not against readers of existing rows.
 * BEFORE keeps the enum's sort order identical to a schema created fresh from
 * postgres_scheduler_schema.sql, where the value sits ahead of AJS_ToReportToUserForFailure. */
ALTER TYPE ARCHIVE_JOB_STATUS ADD VALUE IF NOT EXISTS 'AJS_WaitReplicasBeforeReportingFailureToDisk' BEFORE 'AJS_ToReportToUserForFailure';

--changeset guenther:3 failOnError:true dbms:postgresql runInTransaction:false
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:"1.0" SELECT CONCAT(CONCAT(CAST(SCHEMA_VERSION_MAJOR as VARCHAR(10)),'.'), CAST(SCHEMA_VERSION_MINOR AS VARCHAR(10))) AS SCHEDULER_VERSION FROM CTA_SCHEDULER;
/* The group-key index, without which every multi-copy repack completion check (lockRepackGroupRows()
 * and the sibling lookups around it) full-scans REPACK_ARCHIVE_ACTIVE_QUEUE. CONCURRENTLY so the
 * build does not block writes on a live queue, which forbids a transaction block
 * (runInTransaction:false). A failed CONCURRENTLY build leaves an INVALID index behind: drop it and
 * run this again. */
CREATE INDEX CONCURRENTLY IF NOT EXISTS IDX_REPACK_ARCHIVE_ACTIVE_QUEUE_REQUEST_GROUP
  ON REPACK_ARCHIVE_ACTIVE_QUEUE (REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID);
--rollback DROP INDEX IF EXISTS IDX_REPACK_ARCHIVE_ACTIVE_QUEUE_REQUEST_GROUP;

--changeset guenther:4 failOnError:true dbms:postgresql runInTransaction:false
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:"1.0" SELECT CONCAT(CONCAT(CAST(SCHEMA_VERSION_MAJOR as VARCHAR(10)),'.'), CAST(SCHEMA_VERSION_MINOR AS VARCHAR(10))) AS SCHEDULER_VERSION FROM CTA_SCHEDULER;
/* The STATUS-leading index for the failed-batch sweeps; same CONCURRENTLY caveats as changeset 3. */
CREATE INDEX CONCURRENTLY IF NOT EXISTS IDX_REPACK_ARCHIVE_ACTIVE_QUEUE_POP
  ON REPACK_ARCHIVE_ACTIVE_QUEUE (STATUS, PRIORITY DESC, ARCHIVE_FILE_ID, JOB_ID);
--rollback DROP INDEX IF EXISTS IDX_REPACK_ARCHIVE_ACTIVE_QUEUE_POP;

--changeset guenther:5 failOnError:true dbms:postgresql
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:"1.0" SELECT CONCAT(CONCAT(CAST(SCHEMA_VERSION_MAJOR as VARCHAR(10)),'.'), CAST(SCHEMA_VERSION_MINOR AS VARCHAR(10))) AS SCHEDULER_VERSION FROM CTA_SCHEDULER;
UPDATE CTA_SCHEDULER SET SCHEMA_VERSION_MINOR=1;
--rollback UPDATE CTA_SCHEDULER SET SCHEMA_VERSION_MINOR=0;

--changeset guenther:6 failOnError:true dbms:postgresql
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:"1.1" SELECT CONCAT(CONCAT(CAST(SCHEMA_VERSION_MAJOR as VARCHAR(10)),'.'), CAST(SCHEMA_VERSION_MINOR AS VARCHAR(10))) AS SCHEDULER_VERSION FROM CTA_SCHEDULER;
UPDATE CTA_SCHEDULER SET NEXT_SCHEMA_VERSION_MAJOR=NULL;
UPDATE CTA_SCHEDULER SET NEXT_SCHEMA_VERSION_MINOR=NULL;
UPDATE CTA_SCHEDULER SET STATUS='PRODUCTION';
--rollback UPDATE CTA_SCHEDULER SET STATUS='UPGRADING';
