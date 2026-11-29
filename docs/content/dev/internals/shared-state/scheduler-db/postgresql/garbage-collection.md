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

Three subtleties keep this reconciliation honest. First, the lookup is keyed on the **immutable** `ARCHIVE_FILE_ID`, not the scheduler row's saved `DISK_FILE_ID`: CTA can change a file's disk file id independently of its tape copies, so a copy that is actually catalogued (same archive file id and copy number) would fall out of a disk-file-id query and look like a loss — and be requeued for a duplicate tape write the catalogue rejects. The whole batch is checked in one `getArchiveFilesByArchiveFileIds()` call, so this stays one query, not one per job. Second, when a confirmed copy turns out to be catalogued on a tape *other* than the one the row targeted, the row's `VID` is corrected to the actual tape before the completion is replayed, so the repack success sweep credits the tape that really holds the copy rather than the never-written target. Third, **recovery accepts the existing placement — an explicit policy, not a necessity**: the catalogued tape may belong to a different pool than the job's stored destination pool (a route edited between attempts, or a tape moved between pools). The catalogue *can* replace a catalogued copy — a repack write of the same copy number records the old tape file in the recycle log and deletes it in the replacement transaction — so a requeue could relocate the copy; recovery deliberately does not: relocating an already-durable copy costs a second tape write and recycles a good one (and the plain user-archive write path rejects the duplicate outright, failing the job). Instead a batched tape lookup compares the actual pool with the stored destination and logs a WARN per mismatch, so the operator sees the placement deviation explicitly and can relocate deliberately if required; it is never rewritten automatically. The contract here is evacuating the repack source, not re-placing confirmed copies.

The replayed completion goes through the same settlement functions the live session would have
called — all replay-safe by their monotonic guards — so multi-copy and repack group logic is never
duplicated here. Because a single rescue transaction can touch two siblings of one multi-copy group
across *both* its requeue and its replay bucket, it first pre-locks every affected group's rows in
the canonical `(request id, JOB_ID)` order — the same order the settlement functions use — so a
requeued and a replayed sibling can never be locked in the reverse of the order a concurrent live
settlement takes them, which would otherwise deadlock (AB-BA). A second rescue pass after a
committed-but-unacknowledged first one is harmless: the row is no longer at its transfer status, so
it simply no longer matches.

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

The remaining candidates are dead: no process can still be changing their rows. Once a routine has cleaned up a (`MOUNT_ID`, `QUEUE_TYPE`) pair, it deletes the matching `MOUNT_QUEUE_LAST_FETCH` row **only if the mount owns no more rows that routine would handle** (see "Retiring a heartbeat" below), so the pair is not processed again.

Note the two discovery mechanisms are distinct and must not be confused:

- **Dead-mount cleanup** (the active- and pending-queue routines) depends on BOTH the `MOUNT_QUEUE_LAST_FETCH` heartbeat going stale AND the catalogue `DRIVE_STATE` check saying the mount is no longer an active session. Both must agree before a mount's jobs are touched.
- **Reporting resubmit** (`ResubmitInactiveReportingRoutine`) depends ONLY on an inactivity interval: it does not read the heartbeat or `DRIVE_STATE` at all, just the row's own `LAST_UPDATE_TIME` age. So it keeps working for a reporting job even after that mount's heartbeat has been retired.

### Heartbeat refresh on report

A mount can spend longer than the inactive limit writing and reporting a batch it has already fetched, without fetching again. If only fetches refreshed the heartbeat, such a busy mount would look inactive, and the active-table routine could requeue jobs it is still reporting, so they would be transferred again and counted twice. The dispatch, report (`setJobBatchTransferred()`/`setRepackJobBatchTransferred()`) and failure (`failTransferBatch()`/`failReportBatch()`) paths of the archive and retrieve mounts therefore all refresh the heartbeat through the same `updateMountQueueLastFetch()` UPSERT.

- **Same transaction.** The UPSERT runs **inside** the dispatch/report/failure transaction that is already open, reusing its connection. It is not a separate transaction, so a report can never stall waiting for a second connection from the pool, and the heartbeat commits atomically with the work it vouches for.
- **Server-side throttle.** The refresh is one additional single-row, primary-key UPSERT statement on the already-open connection and transaction — no extra connection and no extra `BEGIN`/`COMMIT`, though still one more statement round-trip on that connection. Its `ON CONFLICT ... WHERE` clause makes a refresh within 5 s of the previous one a no-op row-wise, and the refresh relies on this server-side guard alone (there is no client-side timestamp to get stuck).

## Draining backlog within a cycle

Every cleanup and recovery routine works in bounded batches of `batch_size` rows (`LIMIT :batch_size`). A single batch per routine per maintenance cycle would cap throughput at `batch_size / cycle_sleep_interval_secs`, far too low to recover a large backlog after an outage. Instead the runner **drains**: within one cycle it runs rounds, and in each round it gives every still-eligible routine exactly one batch before moving to the next round. It sleeps only once the backlog is drained or a time budget is reached.

- **Repeat only on committed progress.** Each batch returns a `CleanupBatchOutcome { selected, committed, deferred }`. The runner gives a routine another round **only** when `committed > 0` and `selected == batch_size` — a full batch that durably moved rows. A short batch ends the drain for that routine (the backlog is gone); an empty batch does the same and additionally lets the heartbeat retire; a `deferred` batch (a failed read, a catalogue outage, a rolled-back transaction) ends the drain **without** retiring the heartbeat. A page whose rows are all locked elsewhere is **not** deferred and takes one of two shapes: the pending and retrieve-active cleanups select with `SKIP LOCKED`, so the page looks genuinely empty (`selected == 0`) and retirement is then requested — the retirement `DELETE`'s own guards (below) are what keep the heartbeat; the archive cleanup's lock-free candidate read still sees the locked rows (`selected > 0`, `committed == 0`), so the drain ends with the heartbeat untouched. Either way the next pass recovers the rows once the locks clear. This is the critical property: the recovery methods report the number of rows actually committed, not merely selected, so a failing batch is retried on the **next** regular cycle rather than hammered in a tight loop.
- **Fairness, one batch per round.** Because each round gives every eligible routine a single batch, a routine with a huge backlog (say archive recovery) cannot starve its siblings (retrieve recovery, the reporting resubmit) sharing the process — they all advance one batch per round together.
- **Bounded by the liveness ceiling.** The drain stops starting new rounds once it has run for a fraction of `max_cycle_duration_secs` (the liveness watchdog that restarts a wedged process), leaving margin for the final round and the sleep, so a backlog larger than one cycle can absorb is simply carried into the next cycle instead of tripping the watchdog. A shutdown request (`SIGTERM`) is observed between batches, so the drain also stops promptly.

Draining changes only *how often* a batch runs, never *what it does*: every batch is the same independent, atomic transaction as before — the catalogue reconciliation above, the under-lock `MOUNT_ID`/`STATUS`/`IS_REPORTING` revalidation and the completion replay all run on every page. So no page is ever requeued without its catalogue check (no duplicate tape write), and a crash, budget cut-off or shutdown between batches leaves the committed batches done and every other row in its original `ACTIVE`/`PENDING` state, rediscovered next cycle. The drain carries no backlog across the sleep in any lost sense — only in the heartbeat the pass deliberately kept.

Disk reporting (`DiskReportArchiveRoutine`/`DiskReportRetrieveRoutine`) is deliberately **not** part of this round-robin: it already drains on its own — batches until the queue is empty or `soft_timeout_secs` elapses, paced by `iter_sleep_ms` — and in the standard deployment runs in its own process, so it never competes with the cleanup routines. Folding it into the runner's drain would bypass that configured pacing and let a reporter that found an empty queue early in the cycle sit out a long recovery drain that then produces new reportable rows. The daily scheduler-maintenance routines (`DeleteOldFailedQueuesRoutine`, `CleanMountLastFetchTimeRoutine`) are housekeeping on a multi-day horizon and likewise run one batch per cycle.

### Dead-mount discovery is shared per round

`getDeadMounts` costs one `MOUNT_QUEUE_LAST_FETCH` scan plus one catalogue `DRIVE_STATE` query. Re-running it on every batch of a drain would multiply that cost by the number of rounds. A per-process `DeadMountCache` instead computes it **once per (drain round, inactivity limit)**: the routines of one group — which share an `age_for_collection_secs` — reuse a single discovery for all their batches in that round. Each batch still re-checks row-level eligibility under `FOR UPDATE SKIP LOCKED`, so reuse is safe; recomputing every round (rather than caching for the whole, now longer, cycle) bounds how stale the dead-mount set can get to one round, so a mount that revives mid-cycle is re-evaluated promptly.

## Reporting and housekeeping

- **Stuck reporting.** If the process reporting a job dies, the job stays in the active table with `IS_REPORTING` true. `ResubmitInactiveReportingRoutine` resets the flag on jobs whose **own `LAST_UPDATE_TIME` is older than the inactive limit** — purely an age check, independent of the heartbeat — so they are picked up for reporting again.
- **Old failed jobs.** `DeleteOldFailedQueuesRoutine` deletes jobs that have stayed in the failed tables longer than `age_for_deletion_secs` (7 days by default).
- **Old heartbeats.** `CleanMountLastFetchTimeRoutine` deletes `MOUNT_QUEUE_LAST_FETCH` rows older than the same `age_for_deletion_secs` — but, like the per-mount retirement, only for mounts that own no remaining jobs (the same emptiness guard), so an ancient heartbeat protecting jobs stalled behind a long catalogue outage is never deleted out from under them.
- **Expired disk-system sleeps.** `DeleteExpiredDiskSystemSleepEntriesRoutine` deletes expired `DISK_SYSTEM_SLEEP_TRACKING` rows. Mount decisions already ignore expired entries; this only removes the leftovers.

### Retiring a heartbeat

A heartbeat is the only record by which a dead mount's jobs are rediscovered, so retiring one while rows remain would strand those jobs. **Two independent layers** prevent that:

1. **The routine only asks to retire on a clean, empty pass.** After a cleanup batch it calls the delete only when the batch was not `deferred` and selected nothing. A failed read, a catalogue outage or a rolled-back transaction reports `deferred` (see [Draining backlog within a cycle](#draining-backlog-within-a-cycle)) and never requests retirement — the pass cannot mistake "could not look" for "nothing there". (A page that merely looked empty because its rows were `SKIP LOCKED` **does** request retirement; the next layer refuses it.)
2. **The delete itself re-checks the queue.** Both the per-mount retirement and the age-based `CleanMountLastFetchTimeRoutine` guard the `DELETE` with a `NOT EXISTS` over the matching queue that sees **all** rows, including locked ones, so even a mistimed request cannot remove a heartbeat whose mount still owns a row. The probe is index-only (active queues by `MOUNT_ID` restricted to `IS_REPORTING IS FALSE`, pending queues by `MOUNT_ID`) and, in the age-based routine, is applied before the `LIMIT` so a page of still-protected heartbeats cannot starve later eligible ones out of retirement.
3. **The delete refuses a refreshed heartbeat.** A dispatch can revive a "dead" mount concurrently: its transaction claims new active jobs and refreshes the heartbeat, and the retirement `DELETE` then waits on that heartbeat row. On the post-wait re-check only the quals on the heartbeat row itself are re-evaluated against the committed version — the emptiness subquery keeps its original snapshot and still cannot see the new jobs — so the `DELETE` additionally requires `LAST_UPDATE_TIME` to still be older than the same inactivity threshold the discovery used. The refreshed (now recent) timestamp fails that qual, the fresh heartbeat survives, and the revived mount's jobs keep their discovery record.
