# PostgreSQL Repack Workflows

Repack expansion selects the copies to write; the PostgreSQL scheduler records the source tape copy on the retrieve job and queues the destination copies after retrieval. See [PostgreSQL Schema](schema.md) for the queue and tracking tables.

## Select the destination copies

`Scheduler::expandRepackRequest()` uses the same rules for both scheduler backends. For each file on the repacked tape, it records the copy numbers to write in `copyNbsToRearchive`:

| Repack type | Copies to write |
| --- | --- |
| `MoveOnly` | The copy on the repacked tape. |
| `AddCopiesOnly` | The missing copies required by the storage class. |
| `MoveAndAddCopies` | The copy on the repacked tape and any missing copies required by the storage class. |

Missing copies are found by comparing the storage class's required copy count with the file's catalogue copies, and routed via the archive routes — which must map distinct copy numbers to distinct tape pools, or expansion rejects the request. `AddCopiesOnly` skips files that already have enough copies and leaves existing copies in place.

## Queue the retrieve and archive jobs

```mermaid
flowchart LR
    E["expandRepackRequest()"] -- "copyNbsToRearchive" --> R["retrieve row:<br>source copy +<br>REPACK_REARCHIVE_COPY_NBS<br>REPACK_REARCHIVE_TAPE_POOLS"]
    R -- "recall finished" --> T["transformJobBatchToArchive()"]
    T -- "BASE_INSERT:<br>source copy, only when it<br>is itself a destination" --> Q["REPACK_ARCHIVE_PENDING_QUEUE"]
    T -- "ALTERNATE_INSERT:<br>every other destination copy" --> Q
```

The retrieve row identifies the source copy by VID, file sequence and block ID. For `AddCopiesOnly` the source copy is outside the destination set, so the subrequest's internal job list can be empty — it still carries normal retry limits. Reading copy 1 to add copies 2 and 3 queues two archive jobs, each with `REQUEST_JOB_COUNT` 2; `BASE_INSERT` fires only for the Move* types, where the source copy is itself rewritten.

## Complete a multi-copy request

`updateRepackJobSuccess()` settles a reported archive job against its siblings. The sibling group is `(REPACK_REQUEST_ID, ARCHIVE_FILE_ID)`, not the file ID alone: the same file can be in two repack requests at once, and those rows are not siblings.

```mermaid
stateDiagram-v2
    AJS_ToTransferForRepack --> AJS_ToReportToRepackForSuccess: reported, other siblings unfinished
    AJS_ToTransferForRepack --> ReadyForDeletion: last sibling reported
    AJS_ToReportToRepackForSuccess --> ReadyForDeletion: last sibling reported - whole group moves together
    ReadyForDeletion --> [*]: rows deleted, progress credited, source buffer file removed
```

A sibling still being written is never touched by another copy's settlement; only the last report moves the whole group to `ReadyForDeletion`, which is what allows the source file's deletion from the disk buffer.

The scheduler locks each sibling group before evaluating completion and counts each job once. A group with a failed copy stays in the active queue until every sibling has finished. See [PostgreSQL Failure Handling](failure-handling.md) for the failure and buffer-cleanup paths.

## Record progress

Retrieved files and bytes are counted from the completed retrieve rows; a user-provided file already in the disk buffer has no retrieve mount ID and contributes only to archive work. Archive totals come from the rows actually inserted into the archive queue.

The retrieve-to-archive transform and its progress update commit in one transaction, and the progress statement locks the tracking row `FOR NO KEY UPDATE`: the same transaction's child-queue inserts hold `FOR KEY SHARE` locks on that row through their foreign keys, which `FOR UPDATE` conflicts with — two workers on the same repack request would deadlock.

A per-file subrequest creation failure only increments the request's failure counters. Check `FAILED_TO_CREATE_ARCHIVE_REQ` when testing expansion, since the expansion call returns normally after recording it.

## Destination routing contract

The destination pool of every rearchive copy is **captured once, at expansion time**, from the archive routes (a `REPACK` route for the copy number, else the `DEFAULT` route), and travels with the job from then on:

- The repack retrieve rows carry it in the positional comma-separated pair `REPACK_REARCHIVE_COPY_NBS` / `REPACK_REARCHIVE_TAPE_POOLS`; the retrieve-to-archive transform pairs them by position (`string_to_array`). Because one `,` inside a pool name would silently split it and shift every later copy onto the wrong pool, a destination pool name containing `,` is **rejected at queueing time** (`RetrieveRequest::makeJobRow()` throws a `UserError`) rather than queued and misrouted.
- The archive rows carry the resolved `TAPE_POOL`, and dispatch mounts by that stored name. **Editing an archive route reroutes only future expansions** — jobs already queued keep the pool captured at their expansion.
- **Renaming a tape pool in the catalogue strands any queued jobs** still carrying the old name: the queue is keyed by a name no tape matches any more, dispatch never picks the jobs up, and the dead-mount cleanup (correctly) keeps preserving them. Rename pools only while no scheduler jobs reference them; the remedies for a stranded queue are renaming the pool back or migrating the stored names in the scheduler rows (`TAPE_POOL`, `REPACK_REARCHIVE_TAPE_POOLS`). A rename guard or supported migration is future work.
- **Dead-mount recovery accepts existing placement — a policy, not a necessity.** A recovered copy already in the catalogue is completed wherever it lies. The catalogue *can* replace a catalogued copy (a repack write of the same copy number recycles the old tape file in the replacement transaction), so relocation would be possible — but recovery never spends a second tape write on an already-durable copy. When the catalogued tape's pool differs from the job's stored destination pool, the mismatch is logged (WARN) for the operator to relocate deliberately if required, never rewritten automatically; see [garbage collection](garbage-collection.md#archive-jobs-are-reconciled-against-the-catalogue-before-requeueing).

## Terminal failures are guarded and canonically ordered

The repack branches of the terminal failure batches (`failTransferBatchExceedRetries`, and the report-recovery branch of `failReportBatchExceedRetries`) pre-lock their rows in the canonical `(REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID)` order — the same order the settlement group locks, the rescue pre-locks and cancellation use — so a multi-row batch can never hold a later-sorting row while waiting for an earlier one an ordered locker already holds. The failure `UPDATE` itself additionally requires the row to still be **at its transfer status and owned by the reporting mount**: a reporting session can outlive its mount's discovery record (drive put down, heartbeat aged out), and by the time its failure batch lands, dead-mount recovery may have replayed the copy's completion or re-dispatched the job to another mount — such a stale failure is a no-op instead of flipping a durable copy back to a failure state or touching another mount's live attempt.

## Buffer lifecycle and reuse

The disk buffer directory of a repack request is keyed by the tape alone — `<buffer URL>/<VID>` — and its cleanup is **not** part of the completion transaction. The success sweep first commits the scheduler state (rows deleted, counters credited, the request turning `Complete`), and only then deletes the staged files and the `<VID>` directory, best-effort: a failure is logged for the operator and never retried by the scheduler, and a crash between the commit and the deletions leaves the files behind with **no durable cleanup record** — the database says `Complete` and nothing will come back for them.

Two operational rules follow:

- **The database reaching `Complete` is not the gate for reusing the buffer.** A new repack of the **same VID** stages into the same `<buffer URL>/<VID>` directory; if it is launched while the previous request's post-commit deletions are still running (or were left half-done by a crash), those deletions can remove files the new request just staged — its archive subrequests then fail and need operator retries (the catalogue copies are never touched; this is buffer-file loss, not data loss). Wait for the previous request's buffer directory to be gone — or remove it — before repacking the same VID again.
- **Audit the buffer after crashes.** Orphaned `<VID>` directories whose requests show `Complete`/`Failed` (or were cancelled — cancellation deletes only database rows, never buffer files) are dead weight to remove manually or by an external janitor.

Keying the buffer path by repack request id instead of bare VID would remove the reuse hazard structurally and is a candidate future improvement.

## Cancellation

`cancelRepack` deletes the request's `REPACK_REQUEST_TRACKING` row in **any** state — a running request included — and the `ON DELETE CASCADE` foreign keys remove every row in the `REPACK_*` queue tables; a still-running session's later reports against the deleted jobs fail and are tolerated. Because the report sweeps lock `{queue rows → tracking row → destination statistics}` while a bare parent delete's cascade would reach the queue rows *after* the tracking row, cancellation first **pre-locks the request's queue rows in the sweeps' order** and only then deletes the tracking row: a cancel racing a sweep on the same request waits instead of AB-BA deadlocking. Within each table the rows are locked by `(REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID)` — the same canonical order the settlement and rescue group locks use — so two files of one request whose job ids sort opposite to their archive file ids cannot be taken in reverse either. The pre-lock **repeats until the locked-row count is stable**, because a job can move between tables mid-scan (a dispatch's pending→active move, the retrieve→archive transform) and land in a table already scanned — and it must **never wait while holding**: a landed row can sort *before* rows already held, and an ordered competitor (a settlement group lock) may hold it while waiting for one of ours, so blocking on it would recreate the deadlock one level up. Only the first pass of an attempt, which holds nothing, locks blocking; verification passes lock `NOWAIT`, and any conflict releases **all** queue-row locks (`ROLLBACK TO SAVEPOINT`) and restarts the attempt from an empty set. Bounded attempts abort cleanly for the admin to retry. Destination-statistics rows are deliberately not pre-locked — both the sweeps and the cascade reach them after the tracking row, already in order.
