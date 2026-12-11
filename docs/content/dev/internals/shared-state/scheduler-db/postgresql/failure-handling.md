# Failure handling

How a failed archive or retrieve job reaches a terminal state: which copies fail together, where
the row ends up, and how the failure is accounted for. Two axes run through all of it — user versus
repack, and a *transfer* failure versus a *report* failure — and they do not behave the same way.
[Who fails together](#who-fails-together-the-userrepack-split) is the short version of that matrix;
the lifecycle diagrams further down trace every path in full. The mechanism underneath is batching,
covered first.

## Batching failed-job reports

Reporting a failure is on the same hot path as reporting a success. Paying one scheduler-DB round
trip per failed file serializes DB connection usage exactly when a drive, library, or disk endpoint
is already failing many files in quick succession — the objectstore backend pays that cost (see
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
on the job: in-memory only — append to the failure logs, bump the retry counters — then push the job
onto the accumulator. The accumulator flushes (`flushFailedJobs()`) at whichever comes first:

- `c_failedJobsBatchMax` (600, hardcoded, same for archive and retrieve);
- a `ReportFlush` event (the same periodic event, governed by `flushMaxFiles`/`flushMaxBytes`, that
  flushes the successful-jobs batch — see [below](#two-different-batch-sizes-on-purpose));
- `ReportLastBatchError` or `ReportEndofSession`.

So 600 only matters as a worst case within one flush window — a dense failure burst. If
`failTransferBatch()` throws, the in-flight batch is dropped and left for
[garbage collection](garbage-collection.md).

### The batched SQL

`ArchiveMount`/`RetrieveMount::failTransferBatch()` buckets the jobs by `isRepack` and by whether
each exceeded `maxTotalRetries`, then issues **one** statement per bucket:

- `failTransferBatchRequeue()` — under budget, back to `(REPACK_)*_PENDING_QUEUE`;
- `failTransferBatchExceedRetries()` — budget exceeded, status to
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
   batching. Retrieve has no equivalent — it never writes to the catalogue, so there is no
   two-phase write to recover.
2. **Disk-report failure** (`RelationalDB::fail{Archive,Retrieve}JobBatchReport()`): the success
   was persisted, but the later EOS/disk report failed. Repack never reaches this path —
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

## Who fails together: the user/repack split

A job can run out of two different retry budgets: transfer retries (the tape read or write kept
failing) and report retries (the transfer's outcome could not be delivered or recorded). This
section answers one question for both: when one copy of a request exhausts a budget, what happens
to the *other* copies of the same request? User and repack answer it in opposite ways, and each
answer is forced by what the copies share:

- **User archive copies exist for redundancy, so they fail as a group.** Once one copy is
  permanently lost the request can no longer deliver the promised number of copies; completing the
  others would be wasted work on a request that has already failed.
- **Repack copies share a source file, so they fail alone.** Every copy reads the same repack
  buffer file, whose deletion is gated on the whole group having settled. Failing a copy that
  another drive is still writing would falsify that gate, so each copy settles by itself and the
  group is swept only once every copy is done.
- **Retrieve has no sibling copies at all.** One row per file; the other tape copies live in that
  row's `ALTERNATE_VIDS`/`ALTERNATE_FSEQS` columns and are used to rotate tapes between retries,
  not to fan out into sibling rows. There is nothing to drag down.

The resulting blast radius, per workflow. Each cell names what fails together with the copy that
exhausted its budget; the statuses and queues each path writes are traced in the
[lifecycle diagrams](#the-full-archive-lifecycle-every-path-to-a-terminal-state) further down:

| Workflow | Transfer retries exhausted | Report retries exhausted |
|---|---|---|
| **archive, user** | the whole request | the whole request |
| **archive, repack** | this copy only | no job fails |
| **retrieve, user** | this file only | this file only |
| **retrieve, repack** | this file only | cannot happen |

- **the whole request**: every copy of the `ARCHIVE_REQUEST_ID` fails in one statement. On the
  transfer side a copy is parked at a wait status until every sibling is visible; explained below.
- **no job fails**: for repack the only "report" under this budget is the scheduler-DB bookkeeping
  write of an already-successful transfer; repack never reports to a disk system. Exhausting the
  budget replays that write per copy through `updateRepackJobSuccess()` (see
  [above](#repacks-terminal-failure-here-isnt-a-failure)). If even the replay transaction fails,
  the rows stay at their transfer status, owned by the mount, and the dead-mount rescue later
  completes them against the catalogue. In every outcome the file is already on tape and
  catalogued, so no job reaches a failed state through this budget.
- **cannot happen**: repack retrieve never reports to a disk system, so it has no report retries.

### Why user requests fail as a group

A user archive request creates one job per tape copy its storage class requires
(`REQUEST_JOB_COUNT` of them, sharing one `ARCHIVE_REQUEST_ID`); the copies exist so the file
survives the loss of a single tape. "One copy is permanently lost" means that the job supposed to
write that copy has exhausted every transfer retry, so this request will never create it. Nothing
that exists is destroyed: the source file is still in the user's disk system, and any sibling copy
already on tape stays catalogued. But the request can no longer deliver the promised number of
copies, so completing the remaining jobs would spend tape bandwidth on a request that has already
failed as a whole; instead the whole request fails and the failure is reported to the disk system,
which still holds the source file for a resubmission. Concretely, both exceed-retries functions
expand to every copy of the `ARCHIVE_REQUEST_ID` when `REQUEST_JOB_COUNT > 1`. That expansion can
**force-settle** a copy another drive is still writing: its row is marked failed while the tape
write is still in flight. For user requests this is safe because no user-side code path treats
"every copy of the request has reached a terminal status" (a status after which the job will never
transfer again) as permission to delete anything. The only data all copies share is the source
file, which belongs to the user's disk system and is never deleted by CTA; the worst case is a
wasted tape write that finishes after its row already failed. Repack is the mirror image: there,
exactly that group-completeness condition is what authorizes deleting the shared buffer file,
which is why repack copies must never be force-settled (see
[Why repack copies must fail alone](#why-repack-copies-must-fail-alone)).

That `ARCHIVE_REQUEST_ID`-wide reach cuts both ways: any path that touches a copy's row by `JOB_ID`
alone, without checking its status, can silently *undo* the settlement. `requeueJobBatch()` — used
by `TapeWriteSingleThread::requeueUnprocessedTasks()` and `ReportLastBatchError` — moves jobs it
believes still unprocessed back to `ARCHIVE_PENDING_QUEUE` from an in-memory list that can be stale
by the time it runs. Its `DELETE` therefore carries a `STATUS` guard (the same predicate as
`failTransferBatchRequeue()`): only a row still genuinely at the active-transfer status is moved.

A sibling not yet *dispatched* has no row in `ARCHIVE_ACTIVE_QUEUE` at all. Promoting the visible
copies straight to the terminal failure status would let `getNextArchiveJobsToReportBatch()` report
and delete them before the sibling ever ran — if it later succeeded, no group would remain to tell
it so. `failTransferBatchExceedRetries()` therefore promotes only once all `REQUEST_JOB_COUNT`
copies are present; otherwise it parks the visible ones at
`AJS_WaitReplicasBeforeReportingFailureToDisk` — the mirror image of the pre-existing
`AJS_WaitReplicasBeforeReportingSuccessToDisk`, for the mirror-image reason: an unstarted copy
might still succeed, so the group's fate is genuinely undecided.

!!! warning "Schema migration required"

    `AJS_WaitReplicasBeforeReportingFailureToDisk` is a new `ARCHIVE_JOB_STATUS` enum value — apply
    the [1.0 to 1.1 schema migration](schema.md#schema-migrations) to every existing scheduler
    schema before deploying binaries that write it; otherwise the first write fails with "invalid
    input value for enum ARCHIVE_JOB_STATUS".

Whichever side settles the *last* copy — a late success reaching `updateMultiCopyJobSuccess()` or a
late failure reaching `failTransferBatchExceedRetries()` — resolves the whole group in that one
statement: both count a sibling at either wait status, or terminally failed, as settled, and the
group fails if any sibling did. A row only reaches `AJS_ToReportToUserFor{Success,Failure}` once
the whole group settled, so `flagReportingJobsByStatus()` needs no completeness check of its own —
it runs strictly after settlement, never racing to re-derive it. The two diagrams trace the case
that motivated the wait status — a copy failing while its sibling has not been dispatched:

```mermaid
sequenceDiagram
    participant A as Copy A (dispatched, drive 1)
    participant Q as ARCHIVE_ACTIVE_QUEUE
    participant P as ARCHIVE_PENDING_QUEUE
    participant B as Copy B (not yet dispatched)

    Note over Q,P: REQUEST_JOB_COUNT = 2. A has a row in Q. B is still in P, undispatched.
    A->>Q: exceeds retries - failTransferBatchExceedRetries()
    Q->>Q: present copies in Q for this ARCHIVE_REQUEST_ID = 1, < REQUEST_JOB_COUNT (2)
    Q->>Q: A parked at AJS_WaitReplicasBeforeReportingFailureToDisk (not reportable yet)
    Note over B: B is later dispatched out of P, transfers, and ALSO exceeds its retries
    B->>Q: exceeds retries - failTransferBatchExceedRetries() again
    Q->>Q: present copies now = 2, >= REQUEST_JOB_COUNT (2) - group complete
    Q->>Q: BOTH A and B -> AJS_ToReportToUserForFailure, in this one statement
    Note over Q: getNextArchiveJobsToReportBatch() can now report both together
```

```mermaid
sequenceDiagram
    participant A as Copy A (dispatched, drive 1)
    participant Q as ARCHIVE_ACTIVE_QUEUE
    participant P as ARCHIVE_PENDING_QUEUE
    participant B as Copy B (not yet dispatched)

    Note over Q,P: Same start. A failed and parked. B still undispatched.
    A->>Q: exceeds retries - failTransferBatchExceedRetries()
    Q->>Q: A parked at AJS_WaitReplicasBeforeReportingFailureToDisk
    Note over B: B is later dispatched and this time its transfer SUCCEEDS
    B->>Q: transfer succeeds - updateMultiCopyJobSuccess()
    Q->>Q: sibling_settlement sees A at the wait-failure status - counted as settled, any_failed = true
    Q->>Q: BOTH A and B -> AJS_ToReportToUserForFailure (NOT ForSuccess), in this one statement
    Note over Q: B's own transfer succeeding cannot resurrect a request that already lost a copy
```

The second diagram is the hard case: `updateMultiCopyJobSuccess()` must count A's *parked* row as
settled, not just a terminally-failed sibling — otherwise B's success would see no settled sibling
and park forever at `AJS_WaitReplicasBeforeReportingSuccessToDisk`, a status nothing else reads.

#### Why objectstore never needed any of this

Objectstore keeps every copy of a request as fields inside one serialized `ArchiveRequest` object,
locked and read as a unit — a copy is never invisible for being undispatched, so completeness is a
loop over an in-memory list, never a query that can miss a row. Its report-once policy is a
`reportdecided` flag: the *first* permanent loss reports the request as failed immediately (one
loss already decides the outcome); every other copy just completes silently, and a success report
happens only via the last copy with no failure recorded. Same policy as above — it just needs no
wait *status*, because there is nothing for one to park against.

### Why repack copies must fail alone

Repack **does** own a shared source file: the repack buffer copy on disk, which every copy reads
and which CTA itself deletes. Deletion is gated on the whole group having settled —
`getNextFailedArchiveRepackReportBatch()` calls `deleteDiskFiles()` once
`moveFailedRepackJobBatchToFailedQueueTable()` reports the group complete;
`getNextSuccessfulArchiveRepackReportBatch()` mirrors it once the group reaches `ReadyForDeletion`
— and completeness is inferred from `STATUS` alone. Marking a copy another drive is still writing
as failed makes that inference false: the buffer would be deleted under a live reader, and a copy
that nevertheless finished would be catalogued with no scheduler row left to report it. So a failed
repack copy settles alone; the group is swept, surviving successes included, only once every copy
has reached a terminal status of its own.

The wait costs nothing in the statistics, which are per **copy**, not per file: expansion
increments `totalFilesToArchive` once per `copyNbsToRearchive` entry, and both report paths credit
one per row. A request completes when
`archivedFiles + failedArchiveFiles + failedToCreateArchiveReq >= totalFilesToArchive` and ends
`RRS_Failed` if *any* failure was recorded — the operator safety property (a repack that lost a
copy is never `RRS_Complete`, so its source tape is not reclaimed) rests on
`failedArchiveFiles > 0`, not on how many copies were counted as failed.

### How a mixed group is accounted for

A swept group is not uniformly a failure. For a two-copy file whose first copy failed permanently
while the second reached tape, `moveFailedRepackJobBatchToFailedQueueTable()` returns each row's
own `STATUS`, and `updateRepackRequestFailuresBatch()` applies both counts in one `UPDATE`:

| | `archivedFiles` | `failedArchiveFiles` | sum vs `totalFilesToArchive` = 2 | final status |
|---|---|---|---|---|
| Credit every swept row as a failure | 0 | 2 | 2 ✓ | `RRS_Failed` ✓ |
| **Bucket on `STATUS` (what happens)** | **1** | **1** | 2 ✓ | `RRS_Failed` ✓ |

Both balance and both end `RRS_Failed`, but only the second tells the truth about what reached
tape, which is what `cta-admin repack ls` reports. **Both** buckets still move to
`REPACK_ARCHIVE_FAILED_QUEUE` — the group did not achieve what the repack asked for, and keeping
the surviving copy's row beside the failed one makes the partial outcome inspectable. What the
counters cannot say is whether the source tape is safe to reclaim: they do not record *which* copy
failed (the moved one, whose only instance is still the source tape, or an added one). That needs
per-copy state the tracking table does not carry.

## Invariants the group logic rests on

Five properties hold the grouping together. Each has been a bug at least once.

**`REQUEST_JOB_COUNT` equals the number of archive rows the file actually has.**
`transformJobBatchToArchive()` inserts exactly one archive job per `REPACK_REARCHIVE_COPY_NBS`
entry (the contract objectstore keeps by construction), so
`rows == CARDINALITY(REPACK_REARCHIVE_COPY_NBS) == REQUEST_JOB_COUNT` — also the request's
`TOTAL_FILES_TO_ARCHIVE` contribution. `BASE_INSERT` is gated on the retrieved copy being a
rearchive target: true for `MoveOnly`/`MoveAndAddCopies`, false for `AddCopiesOnly`. A count below
the real group size makes every completeness check pass on the first copy to settle.

**A group is `(REPACK_REQUEST_ID, ARCHIVE_FILE_ID)`, never `ARCHIVE_FILE_ID` alone.** The same file
can be in two repack requests at once — two tapes each holding one of its copies. Those rows are
not siblings: counting them together both stalls genuinely complete groups and lets one request's
progress sweep away the other's rows.

**Concurrent settlers serialize on sorted group row locks.** `updateRepackJobSuccess()` and
`updateMultiCopyJobSuccess()` first `FOR UPDATE`-lock every row of every group the batch touches,
in sorted key order, then read completeness in a fresh statement — otherwise two calls completing
different copies of one file can both read "sibling not settled", both park, and strand the group.
Sorted order prevents two multi-group batches deadlocking A-then-B against B-then-A. The
completeness counts use `COUNT(DISTINCT JOB_ID)` (or `EXISTS` semi-joins on the failure sweep), so
batch composition — even two copies of one file in one call — cannot inflate them.

**A row is modified once per statement.** PostgreSQL silently discards a `DELETE` of a row the same
statement already updated (`TM_SelfModified`). Every queue-to-queue move is therefore
`DELETE … RETURNING *` first, `INSERT` second, and the user report-failure move (which also writes
a status) is two statements, not one chained CTE — folded together, the row strands in the active
queue at `ReadyForDeletion`, where nothing collects it.

**Row locks never block across groups in the failure sweep.**
`moveFailedRepackJobBatchToFailedQueueTable()` takes its candidate and sibling locks with
`SKIP LOCKED`. A blocking sibling lock deadlocks two reporters working the two copies of one file
(PostgreSQL aborts one with `40P01`, losing the batch). Skipping fails in the safe direction: a
sibling locked elsewhere drops out of the count, the group reads incomplete, and the move defers to
whichever pass finds it uncontended.

## The full archive lifecycle: every path to a terminal state

End to end for archive (retrieve is the simpler subset,
[below](#the-full-retrieve-lifecycle)). Four terminal dispositions exist; which one a job reaches
depends on *where* it stops succeeding:

| Terminal state | Meaning | Who reaches it |
|---|---|---|
| **Back to `ARCHIVE_PENDING_QUEUE`** | Retry, counters preserved | Transfer failure, under budget |
| **Stays in `ARCHIVE_ACTIVE_QUEUE`**, `STATUS` changed | Interim — something still needs to happen | Every non-terminal step below |
| **`ARCHIVE_FAILED_QUEUE`** (row moved, deleted from active) | CTA could not fulfil an obligation — admin-visible | Transfer retries exhausted and reported; OR a report/bookkeeping write that itself couldn't be delivered |
| **Deleted outright, no `ARCHIVE_FAILED_QUEUE` row** | CTA's obligation was fulfilled, even if the *outcome* was a failure | A failure that WAS successfully reported to EOS; a repack request where every copy reached `ReadyForDeletion` |

```mermaid
flowchart TB
    START(("job dispatched to\na mount for tape write")) --> XFER{"tape write\nsucceeds?"}

    XFER -- no --> PFT["prepareFailTransfer()\n(accumulate in m_failedArchiveJobs)"]
    PFT --> FTB["ArchiveMount::failTransferBatch()"]
    FTB -- under budget --> FTR["failTransferBatchRequeue()"]
    FTR --> PENDING["(REPACK_)ARCHIVE_PENDING_QUEUE\nAJS_ToTransferFor(User/Repack)\nretry counters preserved"]
    PENDING -. refetched by a future mount .-> XFER
    FTB -- exceeded --> FTE["failTransferBatchExceedRetries()"]
    FTE --> FTESPLIT{"repack, or\nsingle copy?"}
    FTESPLIT -- yes --> TOREPORTFAIL["ACTIVE_QUEUE\nAJS_ToReportTo(User/Repack)ForFailure"]
    FTESPLIT -- "no (user,\nmulti-copy)" --> MCF{"every REQUEST_JOB_COUNT copy of the\nARCHIVE_REQUEST_ID visible in\nACTIVE_QUEUE (any status)?"}
    MCF -- yes --> TOREPORTFAIL
    MCF -- "no: a sibling has not\nbeen dispatched yet" --> WAITINGUF["ACTIVE_QUEUE (visible copies)\nAJS_WaitReplicasBeforeReportingFailureToDisk"]
    WAITINGUF -. last sibling settles .-> MCF

    XFER -- yes --> RJBT["ArchiveMount::reportJobsBatchTransferred()"]
    RJBT --> CAT{"catalogue\nupdate OK?"}
    CAT -- "no: FailedReportCatalogueUpdate" --> FTB
    CAT -- yes --> DBW{"setJobBatchTransferred() /\nsetRepackJobBatchTransferred()\nDB write OK?"}

    DBW -- "no: FailedReportMoveToQueue,\nafter retryWithBackoff() exhausted\nits in-place retries (10s, 30s)" --> FRB["ArchiveMount::failReportBatch()\n(note 1)"]
    FRB -- "user, report retries left" --> FRR1["failReportBatchRequeue()\nIS_REPORTING=false, STATUS still\nAJS_ToTransferForUser - invisible to\nthe EOS reporter (parks for GC)"]
    FRR1 -. "dead-mount GC reconciles vs the\ncatalogue: copy found there -> completion\nreplayed straight to ToReportToUserForSuccess;\nnot found -> requeued for a new transfer" .-> PENDING
    FRB -- "user, report retries exhausted" --> FRE1U["failReportBatchExceedRetries(false)"]
    FRE1U --> FAILEDQ1["ARCHIVE_FAILED_QUEUE\nfile IS on tape + catalogued -\nonly the DB bookkeeping is missing"]
    FRB -- "repack (always)" --> URS2["updateRepackJobSuccess()\n(recover the write - not a failure)"]

    DBW -- yes --> SPLIT{isRepack?}
    SPLIT -- no --> UMCS["updateMultiCopyJobSuccess()"]
    SPLIT -- yes --> URS1["updateRepackJobSuccess()"]

    URS1 --> MC{"multi-copy: every sibling\n(same REPACK_REQUEST_ID +\nARCHIVE_FILE_ID) also\nAJS_ToReportToRepackForSuccess?"}
    URS2 --> MC
    MC -- "no" --> WAITING["ACTIVE_QUEUE (this copy only)\nAJS_ToReportToRepackForSuccess"]
    WAITING -. last sibling completes .-> MC
    MC -- "yes, or single-copy" --> RFD["ACTIVE_QUEUE (ALL copies together)\nReadyForDeletion"]

    UMCS --> MCU{"single copy, or every\nREQUEST_JOB_COUNT sibling of the\nARCHIVE_REQUEST_ID settled\n(wait-success, wait-failure,\nor terminal)?"}
    MCU -- "no" --> WAITINGUS["ACTIVE_QUEUE (this copy only)\nAJS_WaitReplicasBeforeReportingSuccessToDisk"]
    WAITINGUS -. last sibling settles .-> MCU
    MCU -- yes --> ANYFAIL{"any settled\nsibling a failure?"}
    ANYFAIL -- no --> TOREPORTOK["ACTIVE_QUEUE\nAJS_ToReportToUserForSuccess"]
    ANYFAIL -- "yes" --> TOREPORTFAIL

    TOREPORTFAIL --> GETBATCH["getNextArchiveJobsToReportBatch()\n(USER only - repack never reports to EOS)"]
    TOREPORTOK --> GETBATCH
    GETBATCH --> EOSCALL["Scheduler::reportArchiveJobsBatch()\nasync EOS/disk report"]
    EOSCALL --> EOSOK{"EOS report\nsucceeds?"}
    EOSOK -- yes --> SETREPORTED["setArchiveJobBatchReported()"]
    SETREPORTED -- "was ForSuccess" --> DELOK["DELETED\nEOS + catalogue both have it"]
    SETREPORTED -- "was ForFailure" --> DELFAIL["DELETED, no ARCHIVE_FAILED_QUEUE row\nEOS now knows it failed -\nCTA's obligation is fulfilled"]
    EOSOK -- no --> PFR["prepareFailReport()\n(accumulate)"]
    PFR --> FRB2["RelationalDB::failArchiveJobBatchReport()\n(no isRepack param - never sees repack,\nreportType is genuinely fresh here)"]
    FRB2 -- under budget --> FRR2["failReportBatchRequeue(false)"]
    FRR2 --> RETRYEOS["ACTIVE_QUEUE, IS_REPORTING=false\nstatus unchanged (still ForSuccess\nor ForFailure) - retry"]
    RETRYEOS -. next report pass .-> GETBATCH
    FRB2 -- exceeded --> FRE2["failReportBatchExceedRetries(false)"]
    FRE2 --> FAILEDQ2["ARCHIVE_FAILED_QUEUE\neven if the transfer succeeded -\nEOS could never be told"]

    RFD --> REPACKOK["maintd RepackReportRoutine:\ngetNextSuccessfulArchiveRepackReportBatch()"]
    REPACKOK --> REPACKDEL["DELETED, repack request credited\n(archivedFiles/Bytes), SOURCE disk\nfile deleted - all copies done first"]
    TOREPORTFAIL -. "repack copy\n(see note 2 below)" .-> REPACKFAIL["maintd routine:\ngetNextFailedArchiveRepackReportBatch()"]
    REPACKFAIL --> GRP{"every copy of the group\nsettled (success or failure)?"}
    GRP -- no --> WAITFAIL["ACTIVE_QUEUE (this copy only)\nAJS_ToReportToRepackForFailure\nwaits for its siblings"]
    WAITFAIL -. last sibling settles .-> GRP
    GRP -- "yes, or single-copy" --> REPACKFAILQ["REPACK_ARCHIVE_FAILED_QUEUE\n(whole group, successes included),\neach row credited to failedFiles or\narchivedFiles by its own STATUS,\nSOURCE file deleted - safe now"]

    classDef pending fill:#f39c12,color:#fff,stroke:#333;
    classDef active fill:#3498db,color:#fff,stroke:#333;
    classDef okterm fill:#27ae60,color:#fff,stroke:#333;
    classDef failterm fill:#c0392b,color:#fff,stroke:#333;

    class PENDING pending;
    class TOREPORTFAIL,TOREPORTOK,WAITING,WAITFAIL,WAITINGUS,WAITINGUF,RFD,FRR1,RETRYEOS active;
    class DELOK,DELFAIL,REPACKDEL okterm;
    class FAILEDQ1,FAILEDQ2,REPACKFAILQ failterm;
```

**Note 1 — the mount-level bookkeeping path retries the write in place, then parks for GC.** A job
reaching `ArchiveMount::failReportBatch()` still carries the `reportType` set at `initialize()`
time, when its `STATUS` was `AJS_ToTransferFor(User/Repack)` — which maps to `NoReportRequired` and
is never re-evaluated (the status change a successful transfer implies lives only in the DB write
that just failed). The split is therefore keyed on `isRepack` and the report-retry counters,
never on `reportType`: a `reportType` check would be true for every job unconditionally and send a
single transient bookkeeping failure straight to `ARCHIVE_FAILED_QUEUE` without ever spending its
report-retry budget. A user job is handled in two layers:
[`retryWithBackoff()`](#retrying-the-write-before-falling-back-retrywithbackoff) first retries the
write itself in place (10s, then 30s); once that is exhausted, a job with report retries left
takes the requeue group, which at this entry point is a parking spot, not a report retry: with
`STATUS` still `AJS_ToTransferForUser` the EOS reporter never sees the row, and the dead-mount GC
later reconciles it against the catalogue — the copy IS catalogued, so the completion is replayed
rather than the file re-transferred (see
[garbage collection](garbage-collection.md#archive-jobs-are-reconciled-against-the-catalogue-before-requeueing)).
Only a job over its report-retry budget moves
to `ARCHIVE_FAILED_QUEUE`. Repack always takes the "exceed" branch, which for it is just
`updateRepackJobSuccess()` — recovery, safe on every attempt. The other entry point,
`RelationalDB::failArchiveJobBatchReport()`, is fed by a fresh fetch whose `initialize()` sees the
real report status, so its requeue group drives genuine EOS-report retries.

**Note 2 — repack's two sides gate the source-file deletion symmetrically.**
`updateRepackJobSuccess()` reaches `ReadyForDeletion` only once every copy of the group succeeded;
`moveFailedRepackJobBatchToFailedQueueTable()` moves a failed copy's whole group, successes
included, only once every copy has settled either way. A copy still mid-transfer is never counted
and never touched, so `deleteDiskFiles()` cannot run while a sibling still reads the buffer. The
two checks are deliberately blind to each other's statuses: a transfer failure is invisible to the
success-side count (a waiting successful copy neither stalls nor promotes on its own), and the
failure-side sweep is what eventually settles a mixed group.

**Note 3 — the user side's gate exists for sibling *visibility*, not shared-file safety.** A user
request owns no shared file, so the two wait statuses exist only because an undispatched sibling
has no row to check completeness against. Once every copy has a row, both checks resolve the group
immediately — settling a still-writing user copy early is always safe.

## The full retrieve lifecycle

Retrieve is the same shape with two whole branches removed: it never writes to the catalogue and
has no mount-level bookkeeping-write recovery (`RetrieveMount` has no `failReportBatch()`):

```mermaid
flowchart TB
    START(("job dispatched to\na mount for tape read")) --> XFER{"tape read\nsucceeds?"}

    XFER -- no --> PFT["prepareFailTransfer()\n(accumulate)"]
    PFT --> FTB["RetrieveMount::failTransferBatch()"]
    FTB -- under budget --> FTR["failTransferBatchRequeue()"]
    FTR --> PENDING["(REPACK_)RETRIEVE_PENDING_QUEUE\nretry counters preserved"]
    PENDING -. refetched .-> XFER
    FTB -- exceeded --> FTE["failTransferBatchExceedRetries()"]
    FTE --> TOREPORTFAIL["ACTIVE_QUEUE\nRJS_ToReportTo(User/Repack)ForFailure"]

    XFER -- yes --> SJBT["RetrieveMount::setJobBatchTransferred()\n(no catalogue write, no two-phase\nbookkeeping failure possible)"]
    SJBT --> SPLIT{isRepack?}
    SPLIT -- no --> TOREPORTOK["ACTIVE_QUEUE\nRJS_ToReportToUserForSuccess\n(or deleted directly if no\nreport URL was requested)"]
    SPLIT -- yes --> REPACKOK["ACTIVE_QUEUE\nRJS_ToReportToRepackForSuccess"]

    TOREPORTFAIL --> GETBATCH["getNextRetrieveJobsToReportBatch()\n(USER only)"]
    TOREPORTOK --> GETBATCH
    GETBATCH --> EOSCALL["Scheduler::reportRetrieveJobsBatch()"]
    EOSCALL --> EOSOK{"report\nsucceeds?"}
    EOSOK -- yes --> SETREPORTED["setRetrieveJobBatchReportedToUser()"]
    SETREPORTED --> DEL["DELETED either way -\nsame fulfilled-obligation logic as archive"]
    EOSOK -- no --> PFR["prepareFailReport()"]
    PFR --> FRB["RelationalDB::failRetrieveJobBatchReport()\n(never sees repack - see below)"]
    FRB -- under budget --> FRR["failReportBatchRequeue()"]
    FRR --> RETRY["ACTIVE_QUEUE, IS_REPORTING=false - retry"]
    RETRY -. next pass .-> GETBATCH
    FRB -- exceeded --> FRE["failReportBatchExceedRetries()"]
    FRE --> FAILEDQ["RETRIEVE_FAILED_QUEUE"]

    REPACKOK --> TRANSFORM["RetrieveJobQueueRow::transformJobBatchToArchive()\n(maintd routine)"]
    TRANSFORM --> NEWARCHIVE["new AJS_ToTransferForRepack row(s)\nin ARCHIVE_PENDING_QUEUE - one per\ndestination copy - retrieve row gone"]
    TOREPORTFAIL -. repack copy .-> REPACKFAIL2["RelationalDB::getNextFailedRetrieveRepackReportBatch()\n(no group gate needed: a retrieve\nrow is one row per file)"]
    REPACKFAIL2 --> REPACKFAILQ2["REPACK_RETRIEVE_FAILED_QUEUE,\nrequest's failedFiles credited"]

    classDef pending fill:#f39c12,color:#fff,stroke:#333;
    classDef active fill:#3498db,color:#fff,stroke:#333;
    classDef okterm fill:#27ae60,color:#fff,stroke:#333;
    classDef failterm fill:#c0392b,color:#fff,stroke:#333;

    class PENDING pending;
    class TOREPORTFAIL,TOREPORTOK,REPACKOK,RETRY active;
    class DEL,NEWARCHIVE okterm;
    class FAILEDQ,REPACKFAILQ2 failterm;
```

Retrieve's repack success is not a terminal state: `transformJobBatchToArchive()` turns it directly
into new `ARCHIVE_PENDING_QUEUE` rows (one per destination copy), which run the entire archive
lifecycle from the top. `failRetrieveJobBatchReport()` never sees repack — repack retrieve failures
are tracked by `getNextFailedRetrieveRepackReportBatch()`'s aggregate counters, via
`moveFailedRepackJobBatchToFailedQueueTable()`. That sweep credits two counters at different
granularities: `failedFilesToRetrieve` once per failed row (per file), but
`failedToCreateArchiveReq` once per `REPACK_REARCHIVE_COPY_NBS` entry — the archive jobs the failed
recall prevented — because `totalFilesToArchive` was counted per destination copy at expansion, and
a per-file credit would leave a multi-copy file's request permanently short of completeness.

## Two different batch sizes, on purpose

`c_failedJobsBatchMax` (600) is easy to confuse with `flushMaxFiles` (how many *successful* jobs
accumulate before the EOS report — e.g. 8000 in the stress-scale CI preset), but they bound
different things:

| | Failed-job batch (`c_failedJobsBatchMax`) | Successful-job batch (`flushMaxFiles`) |
|---|---|---|
| Downstream call | Scheduler-DB `UPDATE` only | One XRootD/EOS WFE call + DB write |
| Configurable? | No — compile-time `constexpr`, same for every deployment | Yes — per-mount-type Helm/config value |
| Blast radius if the batch call throws | Whole batch dropped, rescued later by GC | Whole batch falls back to a slow per-file retry path (documented in `ArchiveMount.hpp`) |

A gap worth knowing rather than an active bug: `flushMaxFiles` has been raised for scale testing
while `c_failedJobsBatchMax` never moved and is not wired to config. It rarely bites — failed jobs
also flush on every periodic `ReportFlush` — but if a deployment pushes `flushMaxFiles` much
higher, revisit `c_failedJobsBatchMax` too: a failure storm is exactly when the system should not
fall back to smaller, more numerous DB round trips than the success path was tuned for.

## Why `failTransfer()`/`failReport()` still exist (as stubs)

Under `CTA_PGSCHED`, no production code calls the single-job
`ArchiveRdbJob`/`RetrieveRdbJob::failTransfer()`/`failReport()` — the report packers call them only
from their `#else` (objectstore) branch — and the pgsched implementations are
`NotImplementedException` stubs. On objectstore they are the real, live, one-job-at-a-time
mechanism (no batching layer exists there). They cannot be deleted: they are unconditional members
of the common `SchedulerDatabase` job interface — unlike `prepareFailTransfer()`/
`prepareFailReport()`, which exist only under `#ifdef CTA_PGSCHED` — and
`SchedulerDatabaseTest.cpp` exercises the interface against *both* backends: its pgsched branch
calls `prepareFailTransfer()` + `failTransferBatch()` (the live pgsched path), its `#else` branch
keeps calling `failTransfer()` directly (the live objectstore path).
