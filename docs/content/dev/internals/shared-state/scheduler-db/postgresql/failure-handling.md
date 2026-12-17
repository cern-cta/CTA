# Failure handling

How a failed archive or retrieve job is reported. A tape session fails jobs a batch at a time, not
one at a time, because the per-file path cost a round trip per file and left a partly reported batch
behind whenever a session died mid-report. Two axes run through the behaviour, user versus repack
and a *transfer* failure versus a *report* failure, and they do not behave the same way.

## Batching failed-job reports

Reporting a failure is on the same hot path as reporting a success. Paying one scheduler-DB round
trip per failed file serializes DB connection usage exactly when a drive, library, or disk endpoint
is already failing many files in quick succession. The objectstore backend pays that cost (see
[the stubs section](#why-failtransferfailreport-still-exist-as-stubs)). Batching merges many jobs'
failure reports into one SQL statement, the same idea as
[opportunistic batching](opportunistic-batching.md) applied to the report path. Two distinct
mechanisms are built this way: batching *transfer*-retry decisions (below) and batching
*report*-retry decisions ([further down](#batching-failed-report-retries)). Both exist only under
pgsched: `prepareFailTransfer()`/`prepareFailReport()` are declared only under `#ifdef CTA_PGSCHED`;
the batch entry points are unimplemented stubs on the objectstore side.

```mermaid
flowchart TB
    T1(("task fails")) -->|prepareFailTransfer| A["accumulator\n(m_failedArchiveJobs /\nm_failedRetrieveJobs)"]
    T2(("task fails")) -->|prepareFailTransfer| A
    TN(("task fails")) -->|prepareFailTransfer| A

    A -->|"count >= 600,\nor a flush event"| F["flushFailedJobs()"]
    F --> M["ArchiveMount::failTransferBatch() /\nRetrieveMount::failTransferBatch()"]
    M --> R["failTransferBatchRequeue()\n(one VALUES-CTE UPDATE)"]
    M --> E["failTransferBatchExceedRetries()\n(one VALUES-CTE UPDATE)"]

    classDef action fill:#3498db,color:#ffffff,stroke:#333,stroke-width:1px;
    class A,F,M,R,E action;
```

### In-memory accumulation

When a task fails, `MigrationReportPacker`/`RecallReportPacker` call `prepareFailTransfer(reason)`
on the job, in memory only (append to the failure logs, bump the retry counters), then push the job
onto the accumulator. The accumulator flushes (`flushFailedJobs()`) at whichever comes first:

- `c_failedJobsBatchMax` (600, hardcoded, same for archive and retrieve);
- a `ReportFlush` event (the same periodic event, governed by `flushMaxFiles`/`flushMaxBytes`, that
  flushes the successful-jobs batch, see [below](#two-different-batch-sizes-on-purpose));
- `ReportLastBatchError` or `ReportEndofSession`.

So 600 only matters as a worst case within one flush window, a dense failure burst. If
`failTransferBatch()` throws, the in-flight batch is dropped and left for
[garbage collection](garbage-collection.md).

### The batched SQL

`ArchiveMount`/`RetrieveMount::failTransferBatch()` buckets the jobs by `isRepack` and by whether
each exceeded `maxTotalRetries`, then issues **one** statement per bucket:

- `failTransferBatchRequeue()`: under budget, back to `(REPACK_)*_PENDING_QUEUE`;
- `failTransferBatchExceedRetries()`: budget exceeded, status to
  `*_ToReportTo{User,Repack}ForFailure`.

User and repack jobs share the counters and retry logic; only the destination queue/status differs.

#### Same-mount requeues and their release at end of session

When a failed job still has within-mount retries left, `failTransferBatchRequeue()` moves it back
to the pending queue and keeps the failing mount's `MOUNT_ID` on the row. Keeping the `MOUNT_ID`
this way is what this page calls a **pin**: for archive, a pinned row is skipped by the summaries
and by every other mount's claim queries, so only the mount it is pinned to can re-pop it. The
intent is a retry on the same, still-running mount: one of its next fetches picks the job up
again.

For archive, the end-of-session sequence looks like this; the rest of this section explains each step:

```mermaid
sequenceDiagram
    participant S as archive tape session
    participant P as MigrationReportPacker
    participant Q as (REPACK_)ARCHIVE_PENDING_QUEUE
    S->>Q: last fetch finds no more work
    S->>P: reportFailedJob() for a file of the final batch
    Note over P: end-of-session flush
    P->>Q: failTransferBatchRequeue() requeues the job pinned to this mount
    Note over Q: pinned rows are invisible to summaries and to other mounts' claims
    P->>Q: releaseSameMountRequeues() sets MOUNT_ID to NULL
    Note over Q: the next mount claims the retry immediately
```

At the end of a session this intent can no longer be met:

1. The mount stops fetching once a `getNextJobBatch()` call finds the pending queue empty; the
   jobs fetched before that empty call are the session's final batch.
2. A failure is recorded in memory first (`prepareFailTransfer()`) and reaches the database only
   when the failed-job accumulator flushes. For a failure in the final batch this is the
   end-of-session flush; a retrieve failure can even surface only at file close, after the tape
   thread has stopped.
3. The requeued row therefore lands in the pending queue after the mount's last fetch, and this
   mount never fetches again.

A final-batch failure is certain to strand, because its requeue is always written after fetching
has stopped. It is not the only case: an earlier requeue strands too if the session stops fetching
before re-popping it, for example on a full tape or a fatal error. Either way, a pinned row is
re-popped only if its mount fetches again after the row lands. This is why the release described
below unpins every row still pinned to the mount, regardless of which flush created the pin.

The two directions resolve such a stranded requeue differently:

- **Retrieve requeues record their mount as bookkeeping only.** A within-mount retry keeps the
  requeueing mount in `MOUNT_ID` (ownership information for operators and the dead-mount pending
  cleanup), but claims and summaries on `(REPACK_)RETRIEVE_PENDING_QUEUE` never filter on it: they
  are governed by the VID alone. A tape is in at most one drive, so mid-session the still-running
  mount is the only fetcher able to re-pop its own retries, and a retry left behind at end of
  session is visible to the mount scheduler and claimable by the next mount of that VID
  immediately.
- **Archive requeues with within-mount retries left keep their `MOUNT_ID`.** A tape pool is served
  by many concurrent mounts, so the pin is what routes the retry back to the same still-running
  mount: the pending-queue summaries and other mounts' claim queries skip pinned rows. Left pinned
  past the session, such a retry would be invisible to every mount until the dead-mount
  pending-queue cleanup unpins it. That cleanup unpins a mount's rows only once the mount is
  [classified dead](garbage-collection.md#detecting-dead-mounts), which requires two conditions:
  the catalogue no longer shows a live session for the mount, and the mount's heartbeat has been
  stale for the configured age limit. After a clean session end the first condition clears
  quickly, so the heartbeat age is what sets the wait. The requeue statement itself refreshes the
  heartbeat, so that limit would be counted from the end of the session and waited out in full.
  A delay designed for crash recovery would then be paid by every ordinary retry that crosses a
  session end.
  This is why the session releases its own pins: when `MigrationReportPacker`'s worker thread exits, right after its final
  failure flush, it calls `releaseSameMountRequeues()`, one `MOUNT_ID = NULL` update over the
  pending rows still pinned to this mount, skipped entirely when the session requeued nothing with
  a kept pin. A mount that dies before that call is covered by the
  [dead-mount pending-queue cleanup](garbage-collection.md), which resets the pins once the mount
  is classified dead.

#### Repack reporting is a separate mechanism entirely

This section is purely the *transfer*-retry mechanism; repack jobs go through it exactly like user
jobs. Repack's failure *reporting* is a different layer downstream, and the separation is
deliberate, not historical: it follows from who consumes the outcome. A user failure must be
delivered to the disk system per file, because a client waits on each file, so it needs a report
URL, a report-retry budget and report-failure handling of its own. A repack failure has no
external consumer: the only interested party is the repack request itself, which tracks aggregate
progress, and the operator recovers at request level (see
[Recovering from partial failures](../../../../../ops/run-and-maintain/administration/repack.md#recovering-from-partial-failures)).
A failed repack job therefore only feeds the request's aggregate `FILE_COUNT`/`FILE_BYTES`
counters, via `moveFailedRepackJobBatchToFailedQueueTable()` and
`updateRepackRequestFailuresBatch()`: no per-job report and no report-retry concept, just one
sweep statement per batch, which also scales to the failure bursts a bad tape produces during
repack. (The rows landing in `REPACK_*_FAILED_QUEUE` keep the `FAILURE_LOG` the transfer retries
wrote; this layer appends nothing to it.) Repack does reach the *other* batching mechanism below.

### Batching failed report retries

A second mechanism covers what happens *after* a transfer succeeds: persisting that success to the
scheduler DB, and (user jobs only) reporting it to EOS. Same accumulation idea
(`prepareFailReport()`), same one-statement-per-group SQL shape, two trigger points:

```mermaid
flowchart TB
    S1(("reportJobsBatchTransferred()\nthrows FailedReportMoveToQueue")) --> FB["ArchiveMount::failReportBatch()"]
    S2(("Scheduler::report(Archive/Retrieve)JobsBatch()\nEOS/disk report call fails")) -->|"prepareFailReport()\n(user jobs only)"| FB2["RelationalDB::fail(Archive/Retrieve)JobBatchReport()"]
    FB --> RR["failReportBatchRequeue()\nretries left: report again later"]
    FB --> EE["failReportBatchExceedRetries()\nbudget spent: terminal"]
    FB2 --> RR
    FB2 --> EE

    classDef action fill:#3498db,color:#ffffff,stroke:#333,stroke-width:1px;
    class FB,FB2,RR,EE action;
```

1. **Mount-level bookkeeping failure** (`ArchiveMount::failReportBatch()`): tape write and
   catalogue update succeeded, but the mount's `setJobBatchTransferred()`/
   `setRepackJobBatchTransferred()` DB write failed. The only place repack reaches report-failure
   batching. Retrieve has no equivalent, never writing to the catalogue, so there is no
   two-phase write to recover.
2. **Disk-report failure** (`RelationalDB::fail{Archive,Retrieve}JobBatchReport()`): the success
   was persisted, but the later EOS/disk report failed. Repack never reaches this path:
   `getNextArchiveJobsToReportBatch()` only selects user jobs.

Before writing anything, each entry point splits its batch into groups and issues one SQL
statement per non-empty group, so a mixed batch still costs a handful of statements:

- `ArchiveMount::failReportBatch()` splits twice: user versus repack, and report-retry budget left
  versus spent. Jobs with budget left go to `failReportBatchRequeue()`, which resets
  `IS_REPORTING` to `FALSE` with the retry counters bumped and the status unchanged, so a later
  reporting pass picks them up again. Jobs whose budget is spent go to
  `failReportBatchExceedRetries()`, which is terminal. Repack jobs always take the exceed
  statement regardless of their counters: its repack branch is the `updateRepackJobSuccess()`
  recovery, safe to call on every attempt. The split is decided by `isRepack` and the report-retry
  counters, never by `reportType`; see Note 1 below for why, and for what the requeue group means
  at this entry point.
- `RelationalDB::fail{Archive,Retrieve}JobBatchReport()` only ever sees user jobs
  (`getNextArchiveJobsToReportBatch()` selects nothing else), so it splits once, by budget, into
  the same two statements.

#### Retrying the write before falling back: `retryWithBackoff()`

Point 1 has a sharp edge: its requeue bucket cannot retry the *report* (Note 1, further down;
`STATUS` never reached a report status, so the row only parks for the dead-mount GC, whose
[catalogue reconciliation](garbage-collection.md#archive-jobs-are-reconciled-against-the-catalogue-before-requeueing)
later replays the completion instead of re-writing the already-catalogued copy to tape). To ride
out a transient DB blip without taking that detour, the write is first retried in place with
exponential backoff (`cta::utils::retryWithBackoff()`, at most 40 seconds of waiting in total).

The delays are kept short on purpose, because the waiting happens on the report worker while the
tape session is still winding down. The dismount runs in `~TapeThreadFinalizer` *before*
`ReportEndofSession` is queued, so throughout the report drain the session's published state is
still `Unmounting` and the applicable liveness timeout is `mounts.unmount_timeout_secs` (900 s by
default), measured from when the dismount began. Nothing in `cta-taped` kills a session on that
timeout, but `/health/live` starts failing, and a deployment with a liveness probe then restarts
the drive's `cta-taped` process, discarding the report fifo, which is unbounded and applies no
backpressure. Short delays keep many consecutive stuck batches inside that budget.
Giving up early costs bookkeeping, never the file: the catalogue write has already succeeded,
repack's exceed-retries branch routes to `updateRepackJobSuccess()` (recovery, not failure), and a
user archive keeps its disk copy. For the same blocking reason the helper is for background
workers only; it must never wrap a frontend-synchronous RPC path where a caller is waiting.

!!! note "Known gap: archive has no drain state"
    Retrieve publishes `DrainingToDisk`, with its own `drain_to_disk_timeout_secs`, once the tape
    side is done but disk writes continue (`TapeSessionTracker::updateRetrievalCompletionState()`,
    retrieve-only by design), and `Finalizing` after that. Archive has no equivalent: its report
    drain runs under `Unmounting`, whose timeout is measured from when the state was entered and is
    not refreshed by reporting progress. Two consequences follow: a slow but progressing archive
    report drain can fail liveness and be restarted by a probe, and drain time spends the budget
    meant for detecting a genuinely stuck dismount. The structural fix is a dedicated drain state
    for the archive report phase, with its own timeout; the short backoff delays above only limit
    how much of the budget the retries can consume.

`RetrieveMount::setJobBatchTransferred()` looks similar but is *not* wrapped: it first calls
`releaseDiskSpace()`, a non-idempotent `RESERVED_BYTES -= bytes` decrement, and its scheduler-DB
writes run as up to three separate transactions that swallow their own exceptions. Retrying the
whole function could double-decrement reserved space or replay an already-committed sub-call; it
needs restructuring for idempotency first, not wrapping.

#### Repack's "terminal" failure here isn't a failure

For repack, exceeding report retries means the DB *write* of an already-successful transfer failed
repeatedly, not that the job failed. The recovery therefore replays that write through
`updateRepackJobSuccess()`, the same settlement function the normal success path uses. Going
through it matters because the group-completeness check lives only inside that function: it locks
every row of the copy's group (same `REPACK_REQUEST_ID` and `ARCHIVE_FILE_ID`), checks whether
every sibling copy has also reached its success status, and only then promotes the whole group to
`ReadyForDeletion`. (A failed sibling is invisible to that count on purpose; a mixed group is
settled by the failure sweep instead.) A path
that wrote the status directly would skip that check, the group could read complete too early, and
`getNextSuccessfulArchiveRepackReportBatch()` would delete the shared buffer source file while a
sibling copy still needs to read it. `failReportBatchExceedRetries()` branches on `isRepack` for
exactly this reason; the non-repack move to `ARCHIVE_FAILED_QUEUE` never applies to repack.

## Two different batch sizes, on purpose

`c_failedJobsBatchMax` (600) is easy to confuse with `flushMaxFiles` (how many *successful* jobs
accumulate before the EOS report, e.g. 8000 in the stress-scale CI preset), but they bound
different things:

| | Failed-job batch (`c_failedJobsBatchMax`) | Successful-job batch (`flushMaxFiles`) |
|---|---|---|
| Downstream call | Scheduler-DB `UPDATE` only | One XRootD/EOS WFE call + DB write |
| Configurable? | No, a compile-time `constexpr` the same for every deployment | Yes, a per-mount-type Helm/config value |
| Blast radius if the batch call throws | Whole batch dropped, rescued later by GC | Whole batch falls back to a slow per-file retry path (documented in `ArchiveMount.hpp`) |

A gap worth knowing rather than an active bug: `flushMaxFiles` has been raised for scale testing
while `c_failedJobsBatchMax` never moved and is not wired to config. It rarely bites, failed jobs
also flushing on every periodic `ReportFlush`, but if a deployment pushes `flushMaxFiles` much
higher, revisit `c_failedJobsBatchMax` too: a failure storm is exactly when the system should not
fall back to smaller, more numerous DB round trips than the success path was tuned for.

## Why `failTransfer()`/`failReport()` still exist (as stubs)

Under `CTA_PGSCHED`, no production code calls the single-job
`ArchiveRdbJob`/`RetrieveRdbJob::failTransfer()`/`failReport()`, the report packers calling them
only from their `#else` (objectstore) branch, and the pgsched implementations are
`NotImplementedException` stubs. On objectstore they are the real, live, one-job-at-a-time
mechanism (no batching layer exists there). They cannot be deleted: they are unconditional members
of the common `SchedulerDatabase` job interface, unlike `prepareFailTransfer()`/
`prepareFailReport()` which exist only under `#ifdef CTA_PGSCHED`, and
`SchedulerDatabaseTest.cpp` exercises the interface against *both* backends: its pgsched branch
calls `prepareFailTransfer()` + `failTransferBatch()` (the live pgsched path), its `#else` branch
keeps calling `failTransfer()` directly (the live objectstore path).
