# PostgreSQL Garbage Collection

After a power cut or an unexpected crash of a tape session, jobs can be left owned by a mount that no longer exists, with no process to finish them. `cta-maintd` runs routines that find such dead mounts and release their jobs. The list of routines, and the configuration group that enables each, is in the [Maintenance Daemon](../../../components/maintenance-daemon.md#postgresql-routines) internals; this page explains how they decide which jobs to touch. For claims, heartbeats and the comparison with the objectstore backend, see [Scheduler Garbage Collection](../../../../../concepts/data-management/garbage-collection.md).

## What gets left behind

A dead mount can leave jobs in two places (see [Job lifecycle across the tables](schema.md#job-lifecycle-across-the-tables)):

- **Active tables**: jobs the mount claimed but had not finished. The `*InactiveMountActiveQueueRoutine` routines move them back to the pending table with `MOUNT_ID = NULL`. Only jobs whose status is still a *ToTransfer* status and whose reporting has not started (`IS_REPORTING` false) are moved; jobs already being reported are handled by the reporting cleanup below.
- **Pending tables**: jobs the mount requeued to itself after a failure with retries left in that mount. No other mount would claim them, so the `*InactiveMountPendingQueueRoutine` routines reset their `MOUNT_ID` to `NULL`.

Each of these routines exists for user archive, user retrieve, repack archive and repack retrieve, covering all 12 job tables.

## Archive jobs are reconciled against the catalogue before requeueing

An archive job can lose its mount *after* its tape write and its catalogue update succeed. Only
the scheduler bookkeeping write failed, also through the retries in place, see
[failure-handling.md, "Retrying the write before falling back"](failure-handling.md#retrying-the-write-before-falling-back).
The session then ended, and the row still holds `AJS_ToTransferFor*`. A requeue of that job
writes the copy to tape a second time. The catalogue refuses the second copy, an archived file
ends in `ARCHIVE_FAILED_QUEUE`, and EOS never hears about the success. The archive version of
the active-queue routine therefore asks the catalogue first:

```mermaid
flowchart TB
    DEAD(("dead mount's archive job<br/>AJS_ToTransferFor*")) --> FETCH["fetchOrphanedArchiveJobIdentities()<br/>lock-free identity read"]
    FETCH -- "read failed" --> DEFER["defer: whole batch<br/>retried on a later pass"]
    FETCH --> LOOKUP["lookupCataloguedOrphanCopies()<br/>one batched catalogue query"]
    LOOKUP -- "catalogue unreachable" --> DEFER
    LOOKUP --> CLS{"copy catalogued on<br/>a non-source tape?"}
    subgraph RESCUE["rescueOrphanedArchiveJobs() (one transaction)"]
      REQUEUE["requeue to PENDING<br/>(MOUNT_ID NULL)"]
      REPLAY["replay the completion the<br/>session would have written"]
    end
    CLS -- "no: write never<br/>committed" --> REQUEUE
    CLS -- "yes: copy<br/>is durable" --> REPLAY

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

There is no third result for an operator. Every orphan returns to the queue or completes, so no
job stays in the active table. The defer in the diagram above comes from a failed read of the
identities, or from a catalogue that does not answer. It is a retry of the whole batch, and not
a state. The heartbeat of the mount stays, and the next pass finds the batch again as soon as
the catalogue answers.

Three rules keep this reconciliation correct:

- **Keyed on the immutable `ARCHIVE_FILE_ID`**, not the row's saved `DISK_FILE_ID`. CTA can change a disk-file id independently of the tape copies, so a disk-file-id query would make a written copy look lost and requeue it for a duplicate write. One `getArchiveFileByIds()` call covers the whole batch.
- **The row's `VID` is corrected** when the confirmed copy sits on a tape other than the one targeted, so the success sweep credits the tape that really holds it.
- **Existing placement is accepted**, by policy. The catalogued tape may belong to a different pool than the job's stored destination (route edited between attempts, tape moved pools). The catalogue *can* replace a copy, recycling the old tape file in the replacement transaction, so relocation would be possible. The rescue never spends a second tape write on an already durable copy: a batched tape lookup logs a WARN per mismatch for the operator to act on. The goal of repack is to move all copies off the source tape so it can be reclaimed, not to guarantee that every copy lands in its configured destination pool.

The replay does not reimplement the multi-copy group accounting. It calls the same settlement functions a live session calls when reporting success: the single-copy status flip to `AJS_ToReportToUserForSuccess`, `updateMultiCopyJobSuccess()` and `updateRepackJobSuccess()`. Settling means recording a job's final outcome and, for a multi-copy group, deciding when the whole request is finished.

Calling them again is safe because their updates only move a status forward. A repeated call either matches no rows, the row having left the expected status, or re-applies the status the row already has. That is also what makes replaying an already committed rescue a no-op.

One rescue transaction can write two siblings of a group, one in each of its two groups. It
therefore locks every group first, in the canonical `(request id, JOB_ID)` order that the
settlement functions use. That order keeps it from a deadlock against a live settlement.

## Every crash-reachable state has a collector

Every write path does one of two things. It commits a row into a state that a routine selects
by `STATUS`, or it rolls back in full. The repack report routines move the queue rows, the
counters of the request and the destination statistics in **one transaction**. A crash
therefore means that nothing happened, and the next pass reads the same rows. The states that
remain, and their collectors:

| A crash or rollback leaves a row at... | Collected by |
| --- | --- |
| `PENDING`, `MOUNT_ID` set (keep-mount requeue) | `*InactiveMountPendingQueueRoutine`: sets `MOUNT_ID` to `NULL` (archive: unhides the row; retrieve: clears stale ownership, the row was claimable all along) |
| `ACTIVE`, `*ToTransfer*`, `IS_REPORTING` false, dead `MOUNT_ID` | `*InactiveMountActiveQueueRoutine`: archive goes through the catalogue reconciliation above, retrieve is requeued to `PENDING` |
| `ACTIVE`, `ToReport*`, `IS_REPORTING` false | The next reporter pass (`flagReportingJobsByStatus()`) |
| `ACTIVE`, `ToReport*`, `IS_REPORTING` true (reporter died mid-batch) | `ResubmitInactiveReportingRoutine`: resets `IS_REPORTING` to `FALSE` after the age limit |
| `ACTIVE`, wait status (`AJS_WaitReplicas*`) | Resolved by the sibling's settlement; the sibling itself sits in `PENDING` or `ACTIVE` and is covered by this same table |
| `REPACK ACTIVE`, `ToReportToRepackFor*` / `ReadyForDeletion` | The maintd repack report routines, which re-pick by `STATUS` every pass |
| `*_FAILED_QUEUE` rows | Terminal, operator-facing; aged out by `DeleteOldFailedQueuesRoutine` |

Two details make this table correct. First, the detection of a dead mount cannot run ahead of
the rescue. The `MOUNT_QUEUE_LAST_FETCH` heartbeat row of a mount goes away only after a
cleanup pass finds **zero** jobs for it. The detection data therefore lives longer than the
jobs that need it. Second, the failed jobs that a tape-session report packer holds in memory
need no collector. A batch that the packer loses leaves its rows at their transfer status,
with the mount as their owner. That is the first row of this table.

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

1. **Heartbeats in the scheduler DB.** `MOUNT_QUEUE_LAST_FETCH` holds one row per (`MOUNT_ID`, `QUEUE_TYPE`). It is updated whenever a mount fetches jobs or reports a transferred batch, and when a job is requeued to the same mount. Rows older than the routine's inactive limit (`age_for_collection_secs` of its configuration group, 900 s by default) are dead-mount candidates (`fetchDeadMountCandidates`).
2. **Active sessions in the catalogue.** `getTapeDriveMountIDs` reads `SESSION_ID` from every row of the catalogue's `DRIVE_STATE` table. The session ID is cleared when the session finishes, crashes or the drive is put down. Any candidate whose mount ID is still a live session is dropped, so a slow but alive mount is never cleaned up, even with a too-short limit.

The remaining candidates are dead: no process can still be changing their rows. Once a routine has cleaned up a (`MOUNT_ID`, `QUEUE_TYPE`) pair, it deletes the matching `MOUNT_QUEUE_LAST_FETCH` row so the pair is not processed again.

### A dead mount cannot write

This is the invariant the cleanup paths rest on, which is why they need no per-row ownership or status guards of their own. Four code paths establish it:

1. **Both conditions are required.** `getDeadMounts` keeps a candidate only if its heartbeat is stale **and** its mount id is absent from the catalogue's `DRIVE_STATE` session ids (`removeActiveIds` over all eight queue buckets). A slow but alive mount keeps its session and is never a candidate.
2. **The session id outlives the writes.** `TapeSession` joins the report packer as its **last** worker join, `DriveSession` then destroys the mount object, and only then publishes `Up`/`Down`, which is what NULLs `SESSION_ID`. So a mount the catalogue no longer reports has already committed its final scheduler write. `Finalizing` and `Finished` do not touch the row at all.
3. **Reporting keeps the heartbeat alive.** Dispatch, transfer reports and failure reports all refresh `MOUNT_QUEUE_LAST_FETCH` inside their own transaction, so a mount that is only reporting still fails the age test.
4. **Failures fail safe.** If worker termination cannot be proven the process exits without reporting, leaving the session id asserted, so GC skips the mount rather than racing it.

Together these rules keep three actions apart:

- the requeue of a job by the GC
- the claim of that job by another mount
- a report on that job by the first mount

Only the report packer of a live session delivers a transfer failure, so no other code writes
to a job after the recovery.

Two gaps remain outside the control of the scheduler, at the operator level. `cta-admin drive
rm --force` deletes the `DRIVE_STATE` row during a session. Two `cta-taped` processes for one
drive name create that row again, with a NULL session id. Both cases also need the live session
to stay silent for the full inactivity window.

Do not confuse this with the **reporting resubmit** (`ResubmitInactiveReportingRoutine`), which reads neither the heartbeat nor `DRIVE_STATE`, only the row's own `LAST_UPDATE_TIME` age. It keeps working after a heartbeat is retired.

### Retiring a heartbeat

A heartbeat row is the only record by which a dead mount's leftover jobs are found again, so it may be deleted only once the mount owns none of them. Two deletions have to respect that:

- The targeted deletion, which a cleanup routine makes once it has emptied a queue, runs only if that routine's last batch both succeeded and came back empty. A batch that failed, rolled back or stopped on its time budget reports zero rows too, and retiring the heartbeat on one of those would strand whatever is left.
- The age-based deletion of ancient heartbeats checks ownership in the statement itself: a row whose mount still has jobs in the matching queue table is skipped, however old it is. Jobs locked by another transaction count as owned, since that check reads every row and not only the unlocked ones.

### Heartbeat refresh on report

A mount can spend longer than the inactive limit writing and reporting a batch it has already fetched, without fetching again. If only fetches refreshed the heartbeat, such a busy mount would look inactive, and the active-table routine could requeue jobs it is still reporting, so they would be transferred again and counted twice. `setJobBatchTransferred()` and `setRepackJobBatchTransferred()` of the archive and retrieve mounts therefore also refresh the heartbeat, through the same `updateMountQueueLastFetch()` UPSERT used on fetch, via each mount's `refreshMountLivenessHeartbeat()`.

- **Separate transaction.** `updateMountQueueLastFetch()` sets the query-summary and row-count telemetry of its transaction, so it runs in its own transaction after the caller's report commits, rather than overwriting the report transaction's telemetry.
- **Client-side throttle.** The UPSERT's `WHERE` clause already makes a refresh within 5 s of the previous one a no-op, but that still costs a round-trip. With small `fetchMaxFiles` or `flushMaxFiles`, a fetch and the following report often fall within that window, so each mount object also records its last attempt and skips the call entirely inside it.

## Reporting and housekeeping

- **Stuck reporting.** If the process reporting a job dies, the job stays in the active table with `IS_REPORTING` true. `ResubmitInactiveReportingRoutine` resets the flag on jobs whose last update is older than the inactive limit, so they are picked up for reporting again.
- **Old failed jobs.** `DeleteOldFailedQueuesRoutine` deletes jobs that have stayed in the failed tables longer than `age_for_deletion_secs` (14 days by default).
- **Old heartbeats.** `CleanMountLastFetchTimeRoutine` deletes `MOUNT_QUEUE_LAST_FETCH` rows older than the same `age_for_deletion_secs`, for mounts no routine cleaned up.
- **Expired disk-system sleeps.** `DeleteExpiredDiskSystemSleepEntriesRoutine` deletes expired `DISK_SYSTEM_SLEEP_TRACKING` rows. Mount decisions already ignore expired entries; this only removes the leftovers.
