# PostgreSQL Garbage Collection

After a power cut or an unexpected crash of a tape session, jobs can be left owned by a mount that no longer exists, with no process to finish them. `cta-maintd` runs routines that find such dead mounts and release their jobs. The list of routines, and the configuration group that enables each, is in the [Maintenance Daemon](../../../components/maintenance-daemon.md#postgresql-routines) internals; this page explains how they decide which jobs to touch.

## What gets left behind

A dead mount can leave jobs in two places (see [Job lifecycle across the tables](schema.md#job-lifecycle-across-the-tables)):

- **Active tables**: jobs the mount claimed but had not finished. The `*InactiveMountActiveQueueRoutine` routines release them — retrieve jobs go straight back to the pending table, claimable by any mount (a re-read is always safe), archive jobs are first [reconciled against the catalogue](#archive-jobs-are-reconciled-against-the-catalogue-before-requeueing) because their tape write may already have happened. Only jobs whose status is still a *ToTransfer* status and whose reporting has not started (`IS_REPORTING` false) are touched; jobs already being reported are handled by the reporting cleanup below.
- **Pending tables**: jobs the mount requeued to itself after a failure with retries left in that mount; the routines reset their `MOUNT_ID` to `NULL` once the mount is dead. For archive this unhides the rows (archive claims and summaries skip pinned rows; a cleanly ending session releases its own pins first, via `releaseSameMountRequeues()` from `MigrationReportPacker`'s exit path, because a failure in the session's final batch is always requeued after the mount's last fetch, see [failure handling](failure-handling.md#same-mount-requeues-and-their-release-at-end-of-session)). For retrieve the rows were claimable all along (claims go by VID; `MOUNT_ID` is ownership bookkeeping), so the reset only clears a dead mount's stale ownership mark and lets the heartbeat retire.

Each of these routines exists for user archive, user retrieve, repack archive and repack retrieve, covering all 12 job tables.

## Archive jobs are reconciled against the catalogue before requeueing

An archive job can be orphaned *after* its tape write and catalogue update succeeded: only the
scheduler bookkeeping write failed (even through `retryWithBackoff()`'s in-place retries — see
[failure-handling.md, Note 1](failure-handling.md)), the session ended, and the row still says
`AJS_ToTransferFor*`. Blindly requeueing it writes the copy to tape a second time, the catalogue
rejects the duplicate, and a safely archived file ends in `ARCHIVE_FAILED_QUEUE` with EOS never
told of the success. The archive flavour of the active-queue routine therefore reconciles first:

```mermaid
flowchart TB
    DEAD(("dead mount's archive job\nAJS_ToTransferFor*")) --> FETCH["fetchOrphanedArchiveJobIdentities()\nlock-free identity read"]
    FETCH -- "read failed" --> DEFER["defer: whole batch\nretried on a later pass"]
    FETCH --> LOOKUP["lookupCataloguedOrphanCopies()\none batched catalogue query"]
    LOOKUP -- "catalogue unreachable" --> DEFER
    LOOKUP --> CLS{"copy catalogued on\na non-source tape?"}
    subgraph RESCUE["rescueOrphanedArchiveJobs() (one transaction)"]
      REQUEUE["requeue to PENDING\n(MOUNT_ID NULL)"]
      REPLAY["replay the completion the\nsession would have written"]
    end
    CLS -- "no: write never\ncommitted" --> REQUEUE
    CLS -- "yes: copy\nis durable" --> REPLAY

    classDef action fill:#3498db,color:#ffffff,stroke:#333,stroke-width:1px;
    classDef okterm fill:#27ae60,color:#fff,stroke:#333;
    classDef warn fill:#f39c12,color:#fff,stroke:#333;
    class FETCH,LOOKUP,CLS action;
    class REPLAY,REQUEUE okterm;
    class DEFER warn;
```

The steps in detail:

- **Fetch** reads, without locks, the identities the decision needs: `JOB_ID`, `ARCHIVE_FILE_ID`, `COPY_NB`, `VID`, `REQUEST_JOB_COUNT` and, for repack, the repack **source** VID.
- **Lookup** issues one `getArchiveFileByIds()` query for the whole batch, outside any scheduler row locks, and classifies each job. "Write never committed" covers two cases: the `COPY_NB` is not catalogued at all, or a repack copy is catalogued only on the repack **source** tape (the replacement write never happened). Any non-source tape confirms the copy as durable; a pool mismatch is logged, never rewritten.
- **Requeue** restores the job to the pending queue with `MOUNT_ID` cleared: a fresh transfer, as before.
- **Replay** drives the transition the dead session would have written: single-copy jobs flip to `AJS_ToReportToUserForSuccess`, multi-copy groups go through `updateMultiCopyJobSuccess()`, repack jobs through `updateRepackJobSuccess()`.

There is deliberately no "leave for an operator" outcome: every orphan is either requeued or completed, so no job can sit idle in the active table. The defer (a failed identity read, or an unreachable catalogue leaving no evidence either way) is transient: it is a *retry* of the whole batch (the mount heartbeat is kept), not a resting state, and clears the moment the catalogue answers.

Three rules keep this reconciliation correct:

- **Keyed on the immutable `ARCHIVE_FILE_ID`**, not the row's saved `DISK_FILE_ID`. CTA can change a disk file id independently of the tape copies, so a disk-file-id query would make a written copy look lost and requeue it for a duplicate write. One `getArchiveFileByIds()` call covers the whole batch.
- **The row's `VID` is corrected** when the confirmed copy sits on a tape other than the one targeted, so the success sweep credits the tape that really holds it.
- **Existing placement is accepted**, by policy. The catalogued tape may belong to a different pool than the job's stored destination (route edited between attempts, tape moved pools). The catalogue *can* replace a copy, recycling the old tape file in the replacement transaction, so relocation would be possible. The rescue never spends a second tape write on an already durable copy: a batched tape lookup logs a WARN per mismatch for the operator to act on. The goal of repack is to move all copies off the source tape so it can be reclaimed, not to guarantee that every copy lands in its configured destination pool.

The replay does not reimplement the multi-copy group accounting. It calls the same settlement functions a live session calls when reporting success, where "settlement" means recording a job's final outcome and, for a multi-copy group, deciding when the whole request is finished: the single-copy status flip to `AJS_ToReportToUserForSuccess`, `updateMultiCopyJobSuccess()` and `updateRepackJobSuccess()`. Calling them again is safe because their updates only move a status forward: a repeated call either matches no rows (the row already left the expected status) or re-applies the final status the row already has, so it changes nothing. The same guard makes replaying an already committed rescue a no op: the row has left its transfer status and no longer matches. One rescue transaction can touch two siblings of a multi-copy group across both buckets, so it pre locks every affected group in the canonical `(request id, JOB_ID)` order that the settlement functions use, preventing an AB BA deadlock against a concurrent live settlement.

## Every crash-reachable state has a collector

Every write path either commits a row into a state some routine re-picks by `STATUS`, or rolls
back whole — the repack report sweeps move queue rows, request counters and destination statistics
in **one transaction**, so a crash can only mean "nothing happened yet, the next pass sees the same
rows". The leftover states and their collectors:

| A crash or rollback leaves a row at... | Collected by |
| --- | --- |
| `PENDING`, `MOUNT_ID` set (keep-mount requeue) | `*InactiveMountPendingQueueRoutine`: sets `MOUNT_ID` to `NULL` (archive: unhides the row; retrieve: clears stale ownership, the row was claimable all along) |
| `ACTIVE`, `*ToTransfer*`, `IS_REPORTING` false, dead `MOUNT_ID` | `*InactiveMountActiveQueueRoutine`: archive goes through the catalogue reconciliation above, retrieve is requeued to `PENDING` |
| `ACTIVE`, `ToReport*`, `IS_REPORTING` false | The next reporter pass (`flagReportingJobsByStatus()`) |
| `ACTIVE`, `ToReport*`, `IS_REPORTING` true (reporter died mid-batch) | `ResubmitInactiveReportingRoutine`: resets `IS_REPORTING` to `FALSE` after the age limit |
| `ACTIVE`, wait status (`AJS_WaitReplicas*`) | Resolved by the sibling's settlement; the sibling itself sits in `PENDING` or `ACTIVE` and is covered by this same table |
| `REPACK ACTIVE`, `ToReportToRepackFor*` / `ReadyForDeletion` | The maintd repack report routines, which re-pick by `STATUS` every pass |
| `*_FAILED_QUEUE` rows | Terminal, operator-facing; aged out by `DeleteOldFailedQueuesRoutine` |

Two details make this table sound. First, dead-mount detection cannot outrun the rescue: a mount's
`MOUNT_QUEUE_LAST_FETCH` heartbeat row is only deleted once a cleanup pass finds **zero** jobs
left for it, so the detection data always outlives the jobs it protects. Second, the in-memory
failed-job accumulators in the tape-session report packers need no collector of their own: a
dropped batch simply leaves its rows at their transfer status, owned by the mount — the first row
of this map.

## Detecting dead mounts

```mermaid
stateDiagram-v2
    [*] --> InactiveMountQueueRoutineBase

    InactiveMountQueueRoutineBase --> getDeadMounts()
    getDeadMounts() --> TapeDriveMountIDs
    getDeadMounts() --> ScheduledMountIDs
    TapeDriveMountIDs --> DeadMountCandidates
    ScheduledMountIDs --> DeadMountCandidates

    DeadMountCandidates --> InactiveMountQueueRoutine
    InactiveMountQueueRoutine --> [*]

    note left of TapeDriveMountIDs
        Mount IDs of active
        drive sessions, from
        the catalogue
    end note

    note right of ScheduledMountIDs
        Mount heartbeats from
        the scheduler DB
        (updated when
        fetching and
        reporting jobs)
    end note

    note right of DeadMountCandidates
        Heartbeat older
        than now minus
        inactive limit
        marks candidate
    end note

    note left of DeadMountCandidates
        Drop candidates
        still active in
        the catalogue
    end note
```

`RelationalDB::getDeadMounts` combines two sources:

1. **Heartbeats in the scheduler DB.** `MOUNT_QUEUE_LAST_FETCH` holds one row per (`MOUNT_ID`, `QUEUE_TYPE`). It is updated whenever a mount fetches jobs or reports a transferred batch, and when a job is requeued to the same mount. Rows older than the routine's inactive limit (`age_for_collection_secs` of its configuration group, 30 minutes for active queues and 15 minutes for pending queues by default) are dead-mount candidates (`fetchDeadMountCandidates`).
2. **Active sessions in the catalogue.** `getTapeDriveMountIDs` reads `SESSION_ID` from every row of the catalogue's `DRIVE_STATE` table. The session ID is cleared when the session finishes, crashes or the drive is put down. Any candidate whose mount ID is still a live session is dropped, so a slow but alive mount is never cleaned up, even with a too-short limit.

Both conditions must hold before a mount's jobs are touched. Once a routine has cleaned a (`MOUNT_ID`, `QUEUE_TYPE`) pair it retires the heartbeat row, but only if the mount owns no more rows that routine handles (see "Retiring a heartbeat").

### A dead mount cannot write

This is the invariant the cleanup paths rest on, which is why they need no per row ownership or status guards of their own. Four code paths establish it:

1. **Both conditions are required.** `getDeadMounts` keeps a candidate only if its heartbeat is stale **and** its mount id is absent from the catalogue's `DRIVE_STATE` session ids (`removeActiveIds` over all eight queue buckets). A slow but alive mount keeps its session and is never a candidate.
2. **The session id outlives the writes.** `TapeSession` joins the report packer as its **last** worker join, `DriveSession` then destroys the mount object, and only then publishes `Up`/`Down`, which is what NULLs `SESSION_ID`. So a mount the catalogue no longer reports has already committed its final scheduler write. `Finalizing` and `Finished` do not touch the row at all.
3. **Reporting keeps the heartbeat alive.** Dispatch, transfer reports and failure reports all refresh `MOUNT_QUEUE_LAST_FETCH` inside their own transaction, so a mount that is only reporting still fails the age test.
4. **Failures fail safe.** If worker termination cannot be proven the process exits without reporting, leaving the session id asserted, so GC skips the mount rather than racing it.

Together these mean GC requeueing a job, another mount claiming it, and the original mount reporting on it cannot overlap. The only deliverers of a transfer failure are the live sessions' report packers, so there is no actor left that could write to a job after recovery has touched it.

Two residual gaps are outside the scheduler's control and are operator level: `cta-admin drive rm --force` deletes the `DRIVE_STATE` row mid session, and two concurrent `cta-taped` instances for one drive name recreate it with a NULL session id. Both additionally require the live session to fall silent past the full inactivity window before any overlap could occur.

Do not confuse this with the **reporting resubmit** (`ResubmitInactiveReportingRoutine`), which reads neither the heartbeat nor `DRIVE_STATE`, only the row's own `LAST_UPDATE_TIME` age. It keeps working after a heartbeat is retired.

### Heartbeat refresh on report

A mount can spend longer than the inactive limit writing and reporting a batch it already fetched. If only fetches refreshed the heartbeat, such a mount would look inactive and the active-queue routine could requeue jobs it is still reporting, transferring them twice. Dispatch, report (`setJobBatchTransferred()`, `setRepackJobBatchTransferred()`) and failure (`failTransferBatch()`, `failReportBatch()`) therefore all refresh it through the same `updateMountQueueLastFetch()` UPSERT. A mount reporting only failures stays alive by this rule.

The UPSERT runs inside the transaction that is already open, reusing its connection, so it adds one single row primary key statement and no extra connection, `BEGIN` or `COMMIT`. Its `ON CONFLICT ... WHERE` clause makes a refresh within 5 s of the previous one a row level no op; there is no client side timestamp that could get stuck.

## Bounded batches and their outcomes

Every cleanup and recovery routine works in bounded batches of `batch_size` rows (`LIMIT :batch_size`), one batch per routine per cycle, which caps recovery throughput at `batch_size / cycle_sleep_interval_secs` per routine. (Working a backlog off faster is coming with branch 1816, where the runner skips the inter-cycle sleep while any routine reports backlog; the batch outcomes below are what it consumes.) Each batch reports a `cta::RunOutcome` (`scheduler/rdbms/RunOutcome.hpp`), and the rules that matter for correctness are:

| Rule | Why |
| --- | --- |
| Committed and selected are reported separately | Gating decisions on rows committed rather than rows selected is what keeps a failing batch from being treated as progress, and `deferred` marks a failure or rollback that left work behind. |
| One batch is one unit of work in one transaction | Independent work is never aggregated into one outcome. The retention and reporting resubmission act on a single table per batch, with one routine per table, so a broken table's `deferred` cannot hold up the healthy ones. The table is passed as an enum, keeping the names inside `RelationalDB`. |
| A fully locked page is **not** `deferred` | `SKIP LOCKED` makes it look empty (`selected == 0`) on the pending and retrieve paths, so retirement is requested and the `DELETE`'s own guards protect the heartbeat. The archive path's lock free candidate read counts those rows instead (`selected > 0`, `committed == 0`), so the heartbeat stays. Either way the next pass recovers them. |
| A batch cannot be interrupted | A batch blocked on an advisory lock, a row lock or a slow catalogue call can carry the cycle past the `max_cycle_duration_secs` liveness ceiling; bounding that needs a statement or lock timeout on the scheduler connections, which is not set. Exposure differs: retention, heartbeat and resubmission batches select with `SKIP LOCKED` and can only block behind another maintenance process on the same named lock, while the archive rescue takes blocking row locks and makes a catalogue call. |

Every batch is the same atomic transaction, reconciliation and under lock revalidation included, so no page is requeued without its catalogue check and no duplicate tape write can result. A crash or shutdown between batches leaves committed batches done and every other row in its original state, rediscovered next cycle.

## Reporting and housekeeping

- **Stuck reporting.** If the process reporting a job dies, the job stays in the active table with `IS_REPORTING` true. `ResubmitInactiveReportingRoutine` resets the flag on jobs whose **own `LAST_UPDATE_TIME` is older than the inactive limit** — purely an age check, independent of the heartbeat — so they are picked up for reporting again.
- **Old failed jobs.** `DeleteOldFailedQueuesRoutine`, one instance per failed table, deletes jobs that have stayed in that table longer than `age_for_deletion_secs` (7 days by default).
- **Old heartbeats.** `CleanMountLastFetchTimeRoutine` deletes `MOUNT_QUEUE_LAST_FETCH` rows older than the same `age_for_deletion_secs` — but, like the per-mount retirement, only for mounts that own no remaining jobs (the same emptiness guard), so an ancient heartbeat protecting jobs stalled behind a long catalogue outage is never deleted out from under them.
- **Expired disk-system sleeps.** `DeleteExpiredDiskSystemSleepEntriesRoutine` deletes expired `DISK_SYSTEM_SLEEP_TRACKING` rows. Mount decisions already ignore expired entries; this only removes the leftovers.

### Retiring a heartbeat

A heartbeat is the only record by which a dead mount's jobs are rediscovered, so retiring one while rows remain would strand them. Two independent checks prevent it:

1. **The routine asks only after a clean, empty pass**, never on a `deferred` batch, so it cannot mistake "could not look" for "nothing there". A page that merely looked empty under `SKIP LOCKED` does ask, and the next check refuses it.
2. **The `DELETE` re checks the queue** with a `NOT EXISTS` that sees all rows, locked ones included, so a mistimed request cannot remove a heartbeat whose mount still owns a row. The probe is index only (active queues by `MOUNT_ID` plus `IS_REPORTING IS FALSE`, pending by `MOUNT_ID`) and in the age based routine is applied before the `LIMIT`, so protected heartbeats cannot starve eligible ones.

A dispatch cannot race this: a dispatch for mount X requires session X to be live, which asserts X in `DRIVE_STATE` and excludes X from the candidate list in the first place.
