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

- Repack retrieve rows carry it in the positional pair `REPACK_REARCHIVE_COPY_NBS` and `REPACK_REARCHIVE_TAPE_POOLS`, which the transform pairs by position (`string_to_array`). A `,` inside a pool name would split it and shift every later copy onto the wrong pool, so such a name is **rejected at queueing time** (`RetrieveRequest::makeJobRow()` throws a `UserError`).
- Archive rows carry the resolved `TAPE_POOL` and dispatch mounts by that stored name, so **editing a route reroutes only future expansions**.
- **Renaming a tape pool strands queued jobs** that still carry the old name: no tape matches it, dispatch never picks them up, and cleanup correctly keeps preserving them. Rename only while no scheduler jobs reference the pool. Remedies are renaming back or migrating the stored names (`TAPE_POOL`, `REPACK_REARCHIVE_TAPE_POOLS`). A rename guard is future work.
- **Recovery accepts existing placement**, by policy: see [garbage collection](garbage-collection.md#archive-jobs-are-reconciled-against-the-catalogue-before-requeueing).

## Terminal failures are canonically ordered

The repack branches of the terminal failure batches (`failTransferBatchExceedRetries` and the report recovery branch of `failReportBatchExceedRetries`) pre lock their rows in the canonical `(REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID)` order used by the settlement group locks, the rescue pre locks and cancellation. A multi row batch can then never hold a later sorting row while waiting for an earlier one an ordered locker holds. The `UPDATE` also requires the row to still be at its transfer status and owned by the reporting mount, which is belt and braces: a mount can only be classified dead after its session ended, and an ended session has already flushed its reports (see [the dead mount invariant](garbage-collection.md#detecting-dead-mounts)).

## Buffer lifecycle and reuse

The buffer directory is keyed by the tape alone, `<buffer URL>/<VID>`, and its cleanup is **not** part of the completion transaction. The success sweep commits the scheduler state first (rows deleted, counters credited, request `Complete`), then deletes the staged files and the `<VID>` directory best effort. A failure there is logged and never retried, and a crash between the commit and the deletions leaves files behind with no durable cleanup record.

Two operational rules follow:

- **`Complete` is not the gate for reusing the buffer.** A new repack of the same VID stages into the same directory, so if the previous request's deletions are still running or were left half done, they can remove files the new request just staged. Its archive subrequests then fail and need operator retries. Catalogue copies are never touched, so this is buffer file loss, not data loss. Wait for the previous buffer directory to be gone, or remove it, before repacking the same VID.
- **Audit the buffer after crashes.** Orphaned `<VID>` directories whose requests show `Complete` or `Failed`, or that were cancelled (cancellation deletes only database rows), are dead weight for manual or janitor cleanup.

Keying the path by repack request id instead of bare VID would remove the hazard structurally and is candidate future work.

## Cancellation

`cancelRepack` deletes the request's `REPACK_REQUEST_TRACKING` row in **any** state, a running request included, and the `ON DELETE CASCADE` foreign keys remove every row in the `REPACK_*` queue tables. A still running session's later statements against the deleted jobs match nothing and are tolerated.

The report sweeps lock `{queue rows, tracking row, destination statistics}` in that order, while a bare parent delete's cascade would reach the queue rows *after* the tracking row. Cancellation therefore pre locks the request's queue rows in the sweeps' order, and within each table in the canonical `(REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID)` order, before deleting the tracking row. A cancel racing a sweep then waits instead of deadlocking.

Two refinements make that pre lock sound. It **repeats until the locked row count is stable**, because a job can move between tables mid scan (a dispatch's pending to active move, the retrieve to archive transform) and land in a table already scanned. And it **never waits while holding**: a landed row can sort before rows already held, and an ordered competitor may hold it while waiting for one of ours. Only the first pass of an attempt, holding nothing, locks blocking; verification passes lock `NOWAIT`, and any conflict releases all queue row locks (`ROLLBACK TO SAVEPOINT`) and restarts from an empty set. Bounded attempts abort cleanly for the admin to retry. Destination statistics rows are deliberately not pre locked, since both the sweeps and the cascade reach them after the tracking row.
