# PostgreSQL Repack Workflows

Repack expansion selects the copies to write; the PostgreSQL scheduler records the source tape copy on the retrieve job and queues the destination copies after retrieval. See [PostgreSQL Schema](schema.md) for the queue and tracking tables.

## Select the destination copies

`Scheduler::expandRepackRequest()` uses the same rules for both scheduler backends. For each file on the repacked tape, it records the copy numbers to write in `copyNbsToRearchive`:

| Repack type | Copies to write |
| --- | --- |
| `MoveOnly` | The copy on the repacked tape. |
| `AddCopiesOnly` | The missing copies required by the storage class. |
| `MoveAndAddCopies` | The copy on the repacked tape and any missing copies required by the storage class. |

The expansion compares the copy count of the storage class with the copies in the catalogue,
and finds the copies that the file needs. The archive routes give the destination of each new
copy. Two copy numbers must map to two different tape pools, or the expansion refuses the
request. `AddCopiesOnly` passes over a file that has enough copies, and leaves the copies on
tape.

## Queue the retrieve and archive jobs

```mermaid
flowchart LR
    E["expandRepackRequest()"] -- "copyNbsToRearchive" --> R["retrieve row:<br>source copy +<br>REPACK_REARCHIVE_COPY_NBS<br>REPACK_REARCHIVE_TAPE_POOLS"]
    R -- "recall finished" --> T["transformJobBatchToArchive()"]
    T -- "BASE_INSERT:<br>source copy, only when it<br>is itself a destination" --> Q["REPACK_ARCHIVE_PENDING_QUEUE"]
    T -- "ALTERNATE_INSERT:<br>every other destination copy" --> Q
```

The retrieve row names the source copy with its VID, file sequence and block ID. For
`AddCopiesOnly` the source copy is not a destination, so the job list of the subrequest is
sometimes empty. The row still carries the usual retry limits. A read of copy 1 that adds copies 2 and 3
queues two archive jobs, each one with `REQUEST_JOB_COUNT` 2. `BASE_INSERT` runs for the Move
types only, where the repack writes the source copy again.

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

Two mounts that settle two copies of one group at the same time run one after the other. The
statement locks the rows of the group in a fixed order before it reads the state of the
group. Neither mount therefore reads the copy of the other as unfinished, and neither parks.
The count uses distinct jobs, so one batch with two copies of the same file cannot make the
group look complete. A group with successes and failures goes to the failure sweep. That
sweep takes the whole group, and does not delete the source file of one copy.

## Record progress

Retrieved files and bytes are counted from the completed retrieve rows; a user-provided file already in the disk buffer has no retrieve mount ID and contributes only to archive work. Archive totals come from the rows actually inserted into the archive queue.

The change from retrieve to archive and its progress update commit in one transaction, so a
crash leaves no job without its counts.

When one copy of a multi-copy file fails for ever, the whole group leaves the queue. That
group can hold a copy that reached tape. Each row counts for its own result: a failure for the
failure counters, a success for the archived counters. The counts for each destination tape
commit with them, so they always agree with the total of the request.

The counters work per archive copy, and not per file, because the expansion counts the archive
total of a request per copy. A failed recall therefore counts one prevented archive job for
each destination copy. With a count per file, a request with a failed multi-copy recall stays
below its total for ever, and never completes.

A per-file subrequest creation failure only increments the request's failure counters. Check `FAILED_TO_CREATE_ARCHIVE_REQ` when testing expansion, since the expansion call returns normally after recording it.

## Cancellation

`cancelRepack` deletes the tracking row of the request, in every state, also for a request that
runs. The cascade of the foreign keys then removes the rows of that request from every repack
queue table. A session that still runs finds no row to update, and its caller accepts that. The
buffer files stay on disk.

A cancel and a report routine can reach the same rows in opposite orders. PostgreSQL then ends
one of the two with a deadlock error. The code accepts that, because both sides recover:

- `cta-admin repack rm` is synchronous. The operator sees the error and runs the command again.
- A report routine that loses rolls back in full, and the next cycle runs it again.

To prevent the deadlock, a cancel must lock every row of the request, in the canonical order,
before it deletes a row. That lock is expensive, and it does not cover every case. Jobs move
between the queue tables while the lock takes them one table at a time.
