# Failure handling

This page describes how the PostgreSQL scheduler records failed archive and retrieve jobs.

A tape session collects failed jobs in memory and writes them to the scheduler database in batches,
with one SQL statement for each group of jobs instead of one round trip per file.

Two separate mechanisms handle two kinds of failure:

- A **transfer failure** means the job itself failed. The job is requeued for another attempt or,
  once its retries are used up, marked as failed. See
  [Batching failed-job reports](#batching-failed-job-reports).
- A **report failure** means the transfer succeeded, but recording or reporting that success failed.
  See [Batching failed report retries](#batching-failed-report-retries).

User and repack jobs take the same path through transfer retries, but their failures are reported
differently. A user job's failure is reported to the disk system for each file. A repack job's
failure only updates its repack request's counters.

Batching exists only in the PostgreSQL scheduler. The objectstore scheduler still reports each job
on its own; see [why the single-job methods remain](#why-failtransferfailreport-still-exist-as-stubs).

## Batching failed-job reports

### In-memory accumulation

When a task fails, `MigrationReportPacker` or `RecallReportPacker` calls `prepareFailTransfer()` on
the job. That call only touches memory: it appends to the failure log and bumps the retry counters.
The job is then pushed onto an accumulator.

The accumulator flushes at whichever of these comes first:

- it holds `c_failedJobsBatchMax` jobs (600, hardcoded, the same for archive and retrieve);
- a periodic `ReportFlush` event arrives, the same event that flushes the successful jobs;
- the session ends, or a batch error is reported.

So 600 is a worst case within one flush window, which in practice means a dense burst of failures.
If the flush itself throws, the batch in flight is dropped and the jobs are left for
[garbage collection](garbage-collection.md).

### The batched SQL

`failTransferBatch()` sorts the jobs into groups: repack or user, and whether the job has retries
left. Each group becomes one statement.

| Group | Statement | Where the job ends up |
| --- | --- | --- |
| Retries left | `failTransferBatchRequeue()` | back in its pending queue, to be tried again |
| Retries used up | `failTransferBatchExceedRetries()` | a report-failure status, to be reported and retired |

User and repack jobs share the counters and the retry logic. Only the destination queue and status
differ.

## Batching failed report retries

This covers what happens after a transfer has already succeeded: persisting that success to the
scheduler database, and for user jobs reporting it to the disk system. The accumulation works the
same way, through `prepareFailReport()`, and produces the same one-statement-per-group SQL.

Two things can fail, and they enter from different places. Both then converge on the same question,
so the outcome depends only on whether the job still has report retries:

```mermaid
flowchart TB
    F1(( )) -->|"bookkeeping write fails<br/>(user and repack)"| M["ArchiveMount::failReportBatch()"]
    F2(( )) -->|"disk report fails<br/>(user only)"| R["RelationalDB::failArchiveJobBatchReport()<br/>RelationalDB::failRetrieveJobBatchReport()"]

    M --> Q{"report retries left?"}
    R --> Q

    Q -->|yes| RQ["failReportBatchRequeue()<br/>report again later"]
    Q -->|no| EX["failReportBatchExceedRetries()<br/>terminal"]

    %% ===== Styles =====
    classDef action fill:#3498db,color:#ffffff,stroke:#333,stroke-width:1px;
    class M,R,RQ,EX action;
```

1. **The bookkeeping write failed.** The tape write and the catalogue update both succeeded, but the
   mount could not record that in the scheduler database. This is an archive-only route: a retrieve
   never writes to the catalogue, so it has no second write that can fail this way.
2. **The disk report failed.** The success was already persisted, but the later report to the disk
   system failed. This is a user-only route: a repack job reports to its repack request's counters
   rather than to the disk system, so it has nothing to fail here.

So a user archive job can arrive by either route, a repack archive job only by the first, and a
user retrieve job only by the second.

## Failed and successful jobs use different batch sizes

Two numbers are easy to mistake for each other:

- `flushMaxFiles` counts **successful** jobs waiting to be reported to the disk system. It is set
  per mount type, and has been raised for scale testing.
- `c_failedJobsBatchMax` counts **failed** jobs waiting to be written to the scheduler database. It
  is a compile-time constant of 600, the same in every deployment.

They are not two settings for the same thing, and were never meant to match: one bounds a call out
to the disk system, the other a single `UPDATE`.

What matters is that only one of them has ever been revisited. If a deployment raises
`flushMaxFiles` much further, raise this one too, because a failure storm is exactly when the
scheduler should not be making more and smaller database round trips than the success path was
tuned for. It has caused no trouble so far only because failed jobs also flush on every periodic
`ReportFlush`.

## Why `failTransfer()`/`failReport()` still exist (as stubs)

In the PostgreSQL scheduler nothing calls the single-job `failTransfer()` and `failReport()`. The
report packers only call them from their objectstore branch, and the PostgreSQL implementations
throw `NotImplementedException`.

They cannot be deleted. On objectstore they are the real mechanism, one job at a time, since no
batching layer exists there. They are also unconditional members of the shared `SchedulerDatabase`
job interface, unlike `prepareFailTransfer()` and `prepareFailReport()` which exist only for the
PostgreSQL scheduler. `SchedulerDatabaseTest.cpp` exercises that interface against both backends:
the PostgreSQL branch calls `prepareFailTransfer()` and `failTransferBatch()`, the objectstore
branch still calls `failTransfer()` directly.
