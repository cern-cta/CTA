# Failure handling

This page describes how the PostgreSQL scheduler records failed archive and retrieve jobs.

A tape session collects failed jobs in memory and writes them to the scheduler database in
batches. Each group of jobs needs one SQL statement, and not one round trip for each file.

Two separate mechanisms handle two kinds of failure:

- A **transfer failure** means the job itself failed. The job is requeued for another attempt or,
  once its retries are used up, marked as failed. See
  [Batching failed-job reports](#batching-failed-job-reports).
- A **report failure** means the transfer succeeded, but recording or reporting that success failed.
  See [Batching failed report retries](#batching-failed-report-retries).

User and repack jobs take the same path through transfer retries, but their failures are reported
differently. A user job's failure is reported to the disk system for each file. A repack job's
failure only updates its repack request's counters.

Only the PostgreSQL scheduler writes failures in batches. The objectstore scheduler reports each
job on its own. See [why the single-job methods remain](#why-failtransferfailreport-still-exist-as-stubs).

## Batching failed-job reports

### In-memory accumulation

When a task fails, `MigrationReportPacker` or `RecallReportPacker` calls `prepareFailTransfer()` on
the job. That call only touches memory: it appends to the failure log and bumps the retry counters.
The job is then pushed onto an accumulator.

The accumulator flushes at whichever of these comes first:

- it holds `FAILED_JOBS_BATCH_MAX` jobs, a constant of 600 for archive and for retrieve
- a periodic `ReportFlush` event arrives, the event that also writes the successful jobs
- the session ends, or the session reports a batch error

600 is therefore the worst case in one flush window, which needs many failures in a short time.
If the flush throws, the batch is lost, and [garbage collection](garbage-collection.md) recovers
the jobs.

### The batched SQL

`failTransferBatch()` sorts the jobs into groups: repack or user, and whether the job has retries
left. Each group becomes one statement.

| Group | Statement | Where the job ends up |
| --- | --- | --- |
| Retries left | `failTransferBatchRequeue()` | back in its pending queue, to be tried again |
| Retries used up | `failTransferBatchExceedRetries()` | a report-failure status, to be reported and retired |

User and repack jobs share the counters and the retry logic. Only the destination queue and status
differ.

### Who owns a requeued job

An archive job that still has within-mount retries keeps its `MOUNT_ID` when it returns to the
queue. Several mounts of one tape pool run at the same time. The retry must go to the mount that
already holds a tape of that pool. That mount makes its last fetch before the session reports.
`MigrationReportPacker` then calls `ArchiveMount::releaseSameMountRequeues()` and releases the
pins.

A retrieve job keeps no `MOUNT_ID` when it returns to the queue. Its queue is one tape, and a
tape is in one drive at a time. The next mount of that VID is therefore the only retrier, and
the column would name a mount that has ended. `RETRIES_WITHIN_MOUNT` still counts the attempts
on this tape. When that budget is used and total retries remain, the count restarts, and the job
moves to the VID of an alternate copy when the file has one.

## Batching failed report retries

This section covers the steps after a successful transfer. The scheduler database records the
success, and a user job also reports it to the disk system. The jobs collect in the same way,
through `prepareFailReport()`, and give the same one statement for each group.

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

1. **The bookkeeping write failed.** The tape write and the catalogue update succeeded, but the
   mount could not record that in the scheduler database. Only archive takes this route. A
   retrieve does not write to the catalogue, so it has no second write.
2. **The disk report failed.** The database already holds the success, but the report to the
   disk system failed. Only user jobs take this route. A repack job writes to the counters of
   its repack request, and sends no report to a disk system.

A user archive job can therefore take either route. A repack archive job takes the first route,
and a user retrieve job takes the second one.

### Retrying the write before falling back

The code retries the bookkeeping write two times, with a short delay, before it makes the batch a
report failure. The usual cause is a temporary database problem, which goes away. The delays are
short, because the session publishes `Unmounting` while the retries run, and the report worker
waits only `mounts.unmount_timeout_secs` for it. After the retries, the batch takes the
report-failure route above. The files are already on tape and in the catalogue, so only the
bookkeeping is lost.

This retry is archive only, matching the first route above. It also runs only in the PostgreSQL
scheduler: the objectstore implementation of the same call has not been reviewed for safe retry.

## Who fails together

There are two retry budgets, and the scheduler counts them separately:

- **Transfer retries**: the tape read or write kept failing.
- **Report retries**: the outcome of a transfer could not be recorded or delivered.

A job is **settled** when it reaches a state that it does not leave on its own. That state is a
success or a failure. This section answers one question: when a job has no more retries, which
other jobs settle with it.

**A user archive request fails as a whole.** Its copies keep the file available after the loss of
a tape. When one copy is lost, the request cannot give that protection, and the other copies would
write to tape for a request that failed. One statement therefore settles every copy with the same
`ARCHIVE_REQUEST_ID`. Both budgets work in this way.

**A repack copy settles on its own.** The copies of one repacked file read the same buffer file.
That file is released only when *every* copy succeeds. A copy with no more transfer retries
therefore settles alone, and its siblings continue. The counters of the request record the
failure. The failure sweep moves a group with successes and failures to the failed queue, and
records for each copy what reached tape, so no partial result looks complete.

**A retrieve failure stays with one file.** There is one row per file, so there are no sibling rows
to settle. The file's other tape copies are listed in that row's `ALTERNATE_VIDS` column and serve
only to switch tapes between retries.

**Repack never fails through the report budget.** For a repack archive, a "report" is only the
scheduler database write for a transfer that succeeded. The file is on tape and in the catalogue
before that write. The end of the report retries therefore starts that write again, and fails
nothing. If the write still cannot commit, the mount keeps the rows, and the dead-mount cleanup
recovers them. A repack retrieve sends no report, so it has no report retries.

## Failed and successful jobs use different batch sizes

Two numbers are easy to mistake for each other:

- `transfers.archive.flush_max_files` caps one flush batch at 200 files by default. Each flush
reports the **successful** jobs of its batch to the disk system, and the scale tests raise
the value.
- `FAILED_JOBS_BATCH_MAX` counts **failed** jobs waiting to be written to the scheduler database. It
  is a compile-time constant of 600, the same in every deployment.

The two numbers control different things, and no rule makes them equal. One limits a call to the
disk system. The other limits one `UPDATE`.

Only one of the two numbers changed until now. If a deployment makes `flush_max_files` much larger,
make this one larger too. With many failures, the scheduler must not make more and smaller
database round trips than the success path. There is no problem today, because the periodic
`ReportFlush` also writes the failed jobs.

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
