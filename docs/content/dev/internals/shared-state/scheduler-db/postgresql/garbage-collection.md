# PostgreSQL Garbage Collection

After a power cut or an unexpected crash of a tape session, jobs can be left owned by a mount that no longer exists, with no process to finish them. `cta-maintd` runs routines that find such dead mounts and release their jobs. The list of routines, and the configuration group that enables each, is in the [Maintenance Daemon](../../../components/maintenance-daemon.md#postgresql-routines) internals; this page explains how they decide which jobs to touch.

## What gets left behind

A dead mount can leave jobs in two places (see [Job lifecycle across the tables](schema.md#job-lifecycle-across-the-tables)):

- **Active tables**: jobs the mount claimed but had not finished. The `*InactiveMountActiveQueueRoutine` routines release them — retrieve jobs go straight back to the pending table with `MOUNT_ID = NULL` (a re-read is always safe), archive jobs are first [reconciled against the catalogue](#archive-jobs-are-reconciled-against-the-catalogue-before-requeueing) because their tape write may already have happened. Only jobs whose status is still a *ToTransfer* status and whose reporting has not started (`IS_REPORTING` false) are touched; jobs already being reported are handled by the reporting cleanup below.
- **Pending tables**: jobs the mount requeued to itself after a failure with retries left in that mount. No other mount would claim them, so the `*InactiveMountPendingQueueRoutine` routines reset their `MOUNT_ID` to `NULL`.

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
    DEAD(("dead mount's archive job,\nstill at AJS_ToTransferFor*")) --> FETCH["fetchOrphanedArchiveJobIdentities()\nlock-free read: JOB_ID, ARCHIVE_FILE_ID,\nCOPY_NB, VID, REQUEST_JOB_COUNT,\nand (repack) the repack SOURCE VID"]
    FETCH --> LOOKUP["lookupCataloguedOrphanCopies()\nONE getArchiveFilesByArchiveFileIds() query\nfor the whole batch, keyed on the IMMUTABLE\nARCHIVE_FILE_ID (not the mutable DISK_FILE_ID,\nwhich would make a written copy look lost);\nruns outside any scheduler row locks"]
    LOOKUP -- "catalogue unreachable:\nno evidence either way" --> DEFER["whole batch retried\non a later pass\n(transient, self-healing)"]
    LOOKUP --> RESCUE["rescueOrphanedArchiveJobs()\n(one transaction)"]
    RESCUE -- "COPY_NB not catalogued:\nthe write never happened" --> REQUEUE["requeue to PENDING,\nMOUNT_ID NULL -\nfresh transfer, as before"]
    RESCUE -- "repack copy still on the repack\nSOURCE VID: the replacement write\nnever committed" --> REQUEUE
    RESCUE -- "COPY_NB catalogued on any\nnon-source tape: copy is durable -\ncompleted where it lies (a pool\nmismatch is logged, never rewritten)" --> REPLAY["replay the completion the session\nwould have written:\nsingle-copy -> AJS_ToReportToUserForSuccess\nmulti-copy -> updateMultiCopyJobSuccess()\nrepack -> updateRepackJobSuccess()"]

    classDef action fill:#3498db,color:#ffffff,stroke:#333,stroke-width:1px;
    classDef okterm fill:#27ae60,color:#fff,stroke:#333;
    classDef warn fill:#f39c12,color:#fff,stroke:#333;
    class FETCH,LOOKUP,RESCUE action;
    class REPLAY,REQUEUE okterm;
    class DEFER warn;
```

There is deliberately no "leave for an operator" outcome: every orphan is either requeued or completed, so no job can sit idle in the active table. The "catalogue unreachable" defer is transient — it is a *retry* of the whole batch (the mount heartbeat is kept), not a resting state, and clears the moment the catalogue answers.

Three rules keep this reconciliation honest:

- **Keyed on the immutable `ARCHIVE_FILE_ID`**, not the row's saved `DISK_FILE_ID`. CTA can change a disk file id independently of the tape copies, so a disk-file-id query would make a written copy look lost and requeue it for a duplicate write. One `getArchiveFilesByArchiveFileIds()` call covers the whole batch.
- **The row's `VID` is corrected** when the confirmed copy sits on a tape other than the one targeted, so the success sweep credits the tape that really holds it.
- **Existing placement is accepted**, by policy. The catalogued tape may belong to a different pool than the job's stored destination (route edited between attempts, tape moved pools). The catalogue *can* replace a copy, recycling the old tape file in the replacement transaction, so relocation would be possible. Recovery never spends a second tape write on an already durable copy: a batched tape lookup logs a WARN per mismatch for the operator to act on. The contract is evacuating the repack source, not re placing confirmed copies.

The replay calls the same settlement functions a live session would, all replay safe by their monotonic guards, so group logic is never duplicated here. One rescue transaction can touch two siblings of a multi-copy group across both buckets, so it pre locks every affected group in the canonical `(request id, JOB_ID)` order that the settlement functions use, preventing an AB BA deadlock against a concurrent live settlement. Replaying an already committed rescue is a no op: the row has left its transfer status and no longer matches.

## Every crash-reachable state has a collector

Every write path either commits a row into a state some routine re-picks by `STATUS`, or rolls
back whole — the repack report sweeps move queue rows, request counters and destination statistics
in **one transaction**, so a crash can only mean "nothing happened yet, the next pass sees the same
rows". The map of leftover states to their collectors:

```mermaid
flowchart LR
    subgraph crash["a crash or rollback leaves a row at..."]
      P1["PENDING, MOUNT_ID set\n(keep-mount requeue)"]
      A1["ACTIVE, *ToTransfer*,\nIS_REPORTING false,\ndead MOUNT_ID"]
      A2["ACTIVE, ToReport*,\nIS_REPORTING false"]
      A3["ACTIVE, ToReport*,\nIS_REPORTING true\n(reporter died mid-batch)"]
      A4["ACTIVE, wait status\n(AJS_WaitReplicas*)"]
      R1["REPACK ACTIVE,\nToReportToRepackFor* /\nReadyForDeletion"]
      F1["*_FAILED_QUEUE rows"]
    end
    P1 --> GCP["*InactiveMountPendingQueueRoutine\nMOUNT_ID -> NULL, any mount may claim"]
    A1 --> GCA["*InactiveMountActiveQueueRoutine\narchive: catalogue reconciliation above;\nretrieve: requeue to PENDING"]
    A2 --> REP["next reporter pass\n(flagReportingJobsByStatus())"]
    A3 --> RES["ResubmitInactiveReportingRoutine\nIS_REPORTING -> FALSE after the age limit"]
    A4 --> SIB["resolved by the sibling's settlement -\nthe sibling itself sits in PENDING or\nACTIVE and is covered by this same map"]
    R1 --> SWEEP["maintd repack report routines\nre-pick by STATUS every pass"]
    F1 --> AGE["terminal, operator-facing;\naged out by DeleteOldFailedQueuesRoutine"]

    classDef action fill:#3498db,color:#ffffff,stroke:#333,stroke-width:1px;
    class GCP,GCA,REP,RES,SIB,SWEEP,AGE action;
```

Two details make the map sound. First, dead-mount detection cannot outrun the rescue: a mount's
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

1. **Heartbeats in the scheduler DB.** `MOUNT_QUEUE_LAST_FETCH` holds one row per (`MOUNT_ID`, `QUEUE_TYPE`). It is updated whenever a mount fetches jobs or reports a transferred batch, and when a job is requeued to the same mount. Rows older than the routine's inactive limit (`age_for_collection_secs` of its configuration group, 60 minutes for active queues and 15 minutes for pending queues by default) are dead-mount candidates (`fetchDeadMountCandidates`).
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

## Draining backlog within a cycle

Every cleanup and recovery routine works in bounded batches of `batch_size` rows (`LIMIT :batch_size`). A single batch per routine per maintenance cycle would cap throughput at `batch_size / cycle_sleep_interval_secs`, far too low to recover a large backlog after an outage. Instead the runner **drains**: within one cycle it runs rounds, and in each round it gives every still-eligible routine exactly one batch before moving to the next round. It sleeps only once the backlog is drained or a time budget is reached.

- **Repeat only on committed progress.** Each batch returns a `cta::BatchOutcome { selected, committed, fullBatch, deferred }`, which the runner consumes unchanged. A routine gets another round only on `committed > 0` and `fullBatch`, a full batch that durably moved rows (`BatchOutcome::drainAgain()`). Short or empty ends the drain; `deferred` (failed read, catalogue outage, rollback) ends it without retiring the heartbeat. Gating on rows **committed** rather than rows selected is what makes a failing batch wait for the next regular cycle instead of being hammered.
- **One batch is one unit of work in one transaction.** Independent work is never aggregated into one outcome: the retention and reporting resubmission act on a single table per batch, with one routine registered per table. Aggregating them would let one broken table's `deferred` throttle every healthy table to a single batch per cycle, which on a slow maintenance cadence lets their backlog grow without bound. The table is passed as an enum, so the names stay inside `RelationalDB` and never reach a caller or the SQL built from one.
- **A fully locked page is not deferred.** `SKIP LOCKED` makes it look empty (`selected == 0`) in the pending and retrieve paths, so retirement is requested and the `DELETE`'s own guards below are what protect the heartbeat. The archive path's lock free candidate read still counts those rows (`selected > 0`, `committed == 0`), so the drain just ends. Either way the next pass recovers them.
- **Fairness.** One batch per routine per round, so a large backlog in one routine cannot starve the others sharing the process.
- **Every routine keeps its batch per cycle.** The cycle's first round always runs all of them, whatever the budget says, so nothing a routine had before the drain existed can be taken away by a slow neighbour.
- **The budget bounds the batches it starts, not one already running.** The budget is 80% of `max_cycle_duration_secs`, the ceiling above which the health endpoint reports the process unhealthy; the remaining fifth is the reserve for the batch still running when the budget expires. It is a percentage rather than a fixed reserve because the real batch duration is not knowable, and a fixed reserve larger than a small configured ceiling would silently disable draining. From the second round on it is checked before every batch, not only between rounds, so a cycle overruns it by at most one batch rather than a whole round. It cannot interrupt a batch in flight: one blocked on an advisory lock, a row lock or a slow catalogue call can still carry the cycle past the ceiling, and bounding that would take a statement or lock timeout on the scheduler connections, which is not set. The exposure differs by routine. The retention, heartbeat and reporting resubmission batches select with `SKIP LOCKED`, so they can only block behind another maintenance process holding the same named lock; the archive rescue is the one path that takes blocking row locks and makes a catalogue call.
- **`SIGTERM` is observed between batches**, and it also interrupts the inter-cycle sleep rather than being noticed after it.
- **Every batch is logged at INFO**, in every round, with the routine name and round number; a multi-round cycle adds one summary line of the whole drain. Draining only ever adds rounds for a routine that reports backlog, so the extra volume arrives in the bursts where the detail is wanted and never affects a routine that runs once per cycle.

Draining changes only how often a batch runs, never what it does. Every batch is the same atomic transaction, reconciliation and under lock revalidation included, so no page is requeued without its catalogue check and no duplicate tape write can result. A crash, budget cut off or shutdown between batches leaves committed batches done and every other row in its original state, rediscovered next cycle.

Which routines drain, and why the rest do not:

| Routine | Drains | Why |
| --- | --- | --- |
| Queue cleanup, active and pending, user and repack | yes | batch bounded recovery; a backlog follows an outage |
| `ResubmitInactiveReportingRoutine`, one per active table | yes | batch bounded |
| `DeleteOldFailedQueuesRoutine`, one per failed table | yes | batch bounded. Retention has to keep up with the failure rate: one batch per cycle on a slow cadence deletes at most `batch_size` rows per table per cycle however fast failures arrive, and the tables grow without bound |
| `CleanMountLastFetchTimeRoutine` | yes | batch bounded, same reasoning, and a single table |
| `DeleteExpiredDiskSystemSleepEntriesRoutine` | no | one unbounded statement, it clears every expired row in one go, so there is never a second batch to run |
| `DiskReportArchiveRoutine`, `DiskReportRetrieveRoutine` | no | they already drain on their own, batching until the queue is empty or `soft_timeout_secs` elapses, paced by `iter_sleep_ms`, in their own process. Folding them in would bypass that pacing and could leave a reporter that found an empty queue idle through a long recovery drain |
| Objectstore routines | no | they keep `IRoutine`'s default `runBatch()`, which runs `execute()` once and claims no backlog, so one `execute()` per cycle as before the drain existed |

### Dead-mount discovery is shared per round

`getDeadMounts` costs one `MOUNT_QUEUE_LAST_FETCH` scan plus one catalogue `DRIVE_STATE` query, which a drain would otherwise repeat on every batch. `DeadMountCache` computes it once per (drain round, inactivity limit), so the routines of one group reuse a single discovery for that round. Reuse is safe because each batch still re checks row eligibility under `FOR UPDATE SKIP LOCKED`, and recomputing per round rather than per cycle bounds staleness to one round.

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
