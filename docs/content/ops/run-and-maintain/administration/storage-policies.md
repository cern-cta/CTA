!!! info "Documentation incomplete"

    This page contains TODOs for unfinished documentation. Address the marked items before removing this notice.

# Storage Policies

Create and maintain the objects described in [Storage Model and Policies](../../../concepts/data-management/storage-model.md).

## Disk instances and virtual organisations

TODO: Document registration, ownership, and operational limits.

## Tape pools, storage classes, and archive routes

TODO: Document initial policy setup and changes to placement or copy count.

Rules that already apply when naming and changing these objects, per scheduler backend:

### PostgreSQL scheduler backend

- **Avoid `,` in tape pool names.** Repack encodes its rearchive destinations as a comma-separated list, so queueing a repack subrequest towards a pool whose name contains a comma is rejected; rename the pool before repacking to it.
- **Editing an archive route affects only future work.** Archive jobs capture the destination tape pool when they are queued and dispatch by that stored name, so already-queued jobs keep their original destination.
- **Do not rename a tape pool while scheduler jobs reference it.** Queued jobs keep the old name: no tape matches it, dispatch never picks them up, and cleanup preserves them indefinitely. There is currently no guard against this. Remedies are renaming the pool back, or migrating the stored names in the scheduler DB (`TAPE_POOL` and `REPACK_REARCHIVE_TAPE_POOLS`).

### Objectstore scheduler backend

- **Editing an archive route affects only future work.** Archive jobs capture the destination tape pool when they are queued and dispatch by that stored name, so already-queued jobs keep their original destination.
- **Do not rename a tape pool while scheduler jobs reference it.** Queued jobs keep the old name: no tape matches it, dispatch never picks them up, and cleanup preserves them indefinitely. There is currently no guard against this; the remedy is renaming the pool back.

## Mount policies and mount rules

TODO: Document scheduling policy assignment and validation.

## Coordinating disk-system metadata

Keep CTA policy changes distinct from disk-system namespace changes.

### EOS storage-class changes

Coordinate EOS metadata, CTA storage classes, and any required repack or copy-count changes. See [cta-ops-eos](../../tools/cta-ops-eos.md#cta-ops-change-storageclass) for the tool-specific procedure.

### EOS disk-instance migration

TODO: Document supported moves between disk instances, including identity mappings and permissions. Verify tool availability before adding commands.
