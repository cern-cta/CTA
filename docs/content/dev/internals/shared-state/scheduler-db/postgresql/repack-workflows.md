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

The repack branches of the terminal failure batches (`failTransferBatchExceedRetries` and the report recovery branch of `failReportBatchExceedRetries`) pre lock their rows in the canonical `(REPACK_REQUEST_ID, ARCHIVE_FILE_ID, JOB_ID)` order used by the settlement group locks and the rescue pre locks. (Cancellation takes no such pre lock, see below.) A multi row batch can then never hold a later sorting row while waiting for an earlier one an ordered locker holds. The `UPDATE` itself matches on `JOB_ID` alone, with no ownership or status qual: it runs inside the live session that owns the rows, and recovery can only act on a mount whose session has already ended and flushed (see [a dead mount cannot write](garbage-collection.md#a-dead-mount-cannot-write)).

## Buffer lifecycle and reuse

The buffer directory is keyed by the tape alone, `<buffer URL>/<VID>`, and its cleanup is **not** part of the completion transaction. The success sweep commits the scheduler state first (rows deleted, counters credited, request `Complete`), then deletes the staged files and the `<VID>` directory best effort. A failure there is logged and never retried, and a crash between the commit and the deletions leaves files behind with no durable cleanup record.

Two operational rules follow:

- **`Complete` is not the gate for reusing the buffer.** A new repack of the same VID stages into the same directory, so if the previous request's deletions are still running or were left half done, they can remove files the new request just staged. Its archive subrequests then fail and need operator retries. Catalogue copies are never touched, so this is buffer file loss, not data loss. Wait for the previous buffer directory to be gone, or remove it, before repacking the same VID.
- **Audit the buffer after crashes.** Orphaned `<VID>` directories whose requests show `Complete` or `Failed`, or that were cancelled (cancellation deletes only database rows), are dead weight for manual or janitor cleanup.

Keying the path by repack request id instead of bare VID would remove the hazard structurally and is candidate future work.

## Cancellation

`cancelRepack` deletes the request's `REPACK_REQUEST_TRACKING` row in **any** state, a running request included, and the `ON DELETE CASCADE` foreign keys remove every row in the `REPACK_*` queue tables. A still running session's later statements against the deleted jobs match nothing and are tolerated. Buffer files are not removed, so see the buffer lifecycle section above.

**A cancel can abort against a concurrent report sweep, and that is accepted.** The sweeps acquire `{queue rows, tracking row, destination statistics}`, while the cancel's cascade reaches the queue rows only *after* the tracking row. On the same request the two orders can form a cycle, and Postgres aborts one side with `40P01`. No pre ordering is attempted, for three reasons:

- Both sides recover. `cta-admin repack rm` is the only caller: a synchronous, single VID admin command, so a failure surfaces to the operator who re runs it. A losing sweep batch rolls back whole and the next maintd cycle re picks the same rows.
- Prevention is not cheap. Pre locking the request's queue rows ahead of the parent delete costs row locks proportional to the whole request, on every cancel, held while the rest of the work runs.
- Prevention is not complete. Jobs move between queue tables while such a pre lock walks them (dispatch moves pending to active, the transform moves retrieve to archive), so a row can land in an already walked table and be left unlocked. Closing that needs repeated passes which must not block while holding locks, and the result is a large amount of subtle code guarding a rare, already retryable command.

If this ever needs to be eliminated rather than tolerated, the cheap way is a shared advisory lock (`Transaction::takeNamedLock`, as several other scheduler paths already use) taken by both the cancel and the report sweeps. That serializes them in O(1) with no ordering reasoning at all.
