# PostgreSQL Repack Workflows

Repack expansion selects the copies to write; the PostgreSQL scheduler records the source tape copy on the retrieve job and queues the destination copies after retrieval. See [PostgreSQL Schema](schema.md) for the queue and tracking tables.

## Select the destination copies

`Scheduler::expandRepackRequest()` uses the same rules for both scheduler backends. For each file on the repacked tape, it records the copy numbers to write in `copyNbsToRearchive`:

| Repack type | Copies to write |
| --- | --- |
| `MoveOnly` | The copy on the repacked tape. |
| `AddCopiesOnly` | The missing copies required by the storage class. |
| `MoveAndAddCopies` | The copy on the repacked tape and any missing copies required by the storage class. |

Missing copies are found by comparing the storage class's required copy count with the file's catalogue copies, and routed via the archive routes, which must map distinct copy numbers to distinct tape pools or expansion rejects the request. `AddCopiesOnly` skips files that already have enough copies and leaves existing copies in place.

## Queue the retrieve and archive jobs

```mermaid
flowchart LR
    E["expandRepackRequest()"] -- "copyNbsToRearchive" --> R["retrieve row:<br>source copy +<br>REPACK_REARCHIVE_COPY_NBS<br>REPACK_REARCHIVE_TAPE_POOLS"]
    R -- "recall finished" --> T["transformJobBatchToArchive()"]
    T -- "BASE_INSERT:<br>source copy, only when it<br>is itself a destination" --> Q["REPACK_ARCHIVE_PENDING_QUEUE"]
    T -- "ALTERNATE_INSERT:<br>every other destination copy" --> Q
```

The retrieve row identifies the source copy by VID, file sequence and block ID. For `AddCopiesOnly` the source copy is outside the destination set, so the subrequest's internal job list can be empty, though it still carries normal retry limits. Reading copy 1 to add copies 2 and 3 queues two archive jobs, each with `REQUEST_JOB_COUNT` 2; `BASE_INSERT` fires only for the Move* types, where the source copy is itself rewritten.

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

Two mounts settling different copies of one group at the same time are serialised: the group's rows are locked, in a fixed order, before completeness is read, so neither can see the other's copy as unfinished and park. The completeness count is per distinct job, so one batch carrying two copies of the same file cannot inflate it. A group that ends up with both successes and failures is moved aside by the failure sweep, which takes the whole group rather than deleting one copy's source file on its own.

## Record progress

Retrieved files and bytes are counted from the completed retrieve rows; a user-provided file already in the disk buffer has no retrieve mount ID and contributes only to archive work. Archive totals come from the rows actually inserted into the archive queue.

The retrieve-to-archive transform and its progress update commit in one transaction, and the progress statement locks the tracking row `FOR NO KEY UPDATE`: the same transaction's child-queue inserts hold `FOR KEY SHARE` locks on that row through their foreign keys, which `FOR UPDATE` conflicts with, so two workers on the same repack request would deadlock.

When a copy of a multi-copy file fails permanently, the whole group is swept, which can include a
sibling copy that already reached tape and the catalogue. Counting every swept row as a failure
would keep the totals balanced but misreport what happened, so the swept rows are counted by what
each one actually did: failures against the failure counters, successes against the archived ones.
The per-tape breakdown is credited in the same transaction, so it cannot disagree with the
request-wide total.

On the retrieve side a failed recall prevents one archive job *per destination copy*, and the
request's archive total was counted per copy at expansion, so the prevented-request counter is
credited per copy too. Crediting it per file instead would leave a failed multi-copy recall
permanently short of completeness.

A per-file subrequest creation failure only increments the request's failure counters. Check `FAILED_TO_CREATE_ARCHIVE_REQ` when testing expansion, since the expansion call returns normally after recording it.

## Cancellation

`cancelRepack` deletes the request's tracking row in any state, a running request included, and
cascading foreign keys remove its rows from every repack queue table. A session still running then
finds nothing to update, which is tolerated. Buffer files are left in place.

**A cancel can deadlock against a concurrent report sweep, and that is accepted.** The two reach the
same rows in opposite orders, so PostgreSQL aborts one of them. Both recover: `cta-admin repack rm`
is synchronous, so the operator sees the failure and re-runs it, and a losing sweep rolls back whole
and is picked up again on the next cycle. Preventing it would mean locking every row of the request
on every cancel, and even that is leaky, because jobs move between queue tables while such a lock
walks them.
