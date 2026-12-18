!!! info "Documentation incomplete"

    This page contains TODOs for unfinished documentation. Address the marked items before removing this notice.

# Maintenance Daemon Configuration

Configure background reporting, repack, and scheduler cleanup. See [Maintenance Daemon Concepts](../../../concepts/components/maintenance-daemon.md).

## Routine selection and placement

Available routines depend on the compiled scheduler backend; use the matching [annotated example](#example-configuration) for routine names, descriptions and defaults.

All routines are enabled by default.

Keep the [garbage collection](../../../concepts/data-management/garbage-collection.md) routines for your scheduler backend enabled in at least one running instance; otherwise, abandoned work is never released:

| Scheduler backend | Garbage collection routines |
| --- | --- |
| Objectstore | `garbage_collect` |
| PostgreSQL | `user_active_queue_cleanup`, `repack_active_queue_cleanup`, `user_pending_queue_cleanup`, `repack_pending_queue_cleanup` |

With PostgreSQL, also enable `scheduler_maintenance_cleanup`, which deletes old failed jobs and mount heartbeats.

Several instances can safely run the same PostgreSQL cleanup routine.
They take turns rather than working at the same time, but each processes up to one batch per cycle, so additional instances release a large backlog faster.

TODO: Document the other required routines for each scheduler backend and how to avoid gaps or unintended duplication.

## Intervals and batch sizes

TODO: Document configuration and operational checks for reporting and repack throughput.

### Routine budgets and cycle length

A routine with a `soft_timeout_secs` keeps working until it runs out of work or until that budget elapses, so a cycle lasts as long as its routines take. This applies to every backend, and has two consequences for the timing settings:

- `max_cycle_duration_secs` has to be above the enabled routines' budgets added together, or the health endpoint reports the daemon unhealthy during normal operation. If the budgets do fit and it still reports unhealthy, look for a batch blocked on a lock held by another maintenance process before raising the ceiling: running the same routines in two replicas makes them contend on the same per-table lock.
- A routine already executing does not observe `SIGTERM`, which is checked between routines, so keep each budget, and their sum, inside the service file's stop timeout.

`cycle_sleep_interval_secs` only sets how often an idle system is checked; it has no effect on how much one execution does.

### PostgreSQL scheduler cleanup

These settings apply to `cta-maintd` built with the PostgreSQL scheduler.
Set them in `/etc/cta/cta-maintd.toml` and restart the service; names, settings and defaults are in the [annotated example](#example-configuration).

A cleanup routine runs batches of `batch_size` rows while the database reports more work, until `soft_timeout_secs` elapses, and whatever is left waits for the next cycle.
A cleanup group covering several tables runs one routine per table, each with its own budget, so a table whose statement keeps failing cannot stall the rest. The table appears in the routine name, the logs and `cta.routine.name`.

Tuning by scenario:

- **Backlog recovery after an incident is too slow.** Raise `soft_timeout_secs` first, so one execution works longer before yielding. Raise `batch_size` only if the per-batch overhead dominates, since it makes transactions larger and holds locks for longer.
- **Sizing `age_for_collection_secs` for the active-queue groups.** Size it above the longest observed gap between heartbeat updates under load. Fetches and transfer reports refresh the heartbeat; between them a mount is legitimately silent for as long as it streams, so a 500 GB fetch runs about 21 minutes at 400 MB/s. The catalogue session check is the authoritative liveness gate (see [PostgreSQL Garbage Collection](../../../dev/internals/shared-state/scheduler-db/postgresql/garbage-collection.md)), so this threshold mainly sets crash-recovery latency; it is the only guard left when the catalogue row was removed from under a live session, by `cta-admin drive rm --force` or by two `cta-taped` instances sharing one drive name. Pending-queue groups can use a shorter threshold, because clearing an undispatched job's mount assignment cannot duplicate work.
- **Stuck user disk reports.** They share `user_active_queue_cleanup.age_for_collection_secs`, measured from the report claim rather than the mount heartbeat. Lowering it retries abandoned reports sooner but shortens the grace period for live mounts.
- **Failed-job retention.** `scheduler_maintenance_cleanup.age_for_deletion_secs` is how long failed jobs stay inspectable in the scheduler. Keep it longer if operations needs more time to investigate.

## Configuration reference

Use the [annotated examples](#example-configuration) for all settings, defaults and routine selectors.
See the [cta-maintd manual](../../tools/service-manuals/cta-maintd.md) for command-line options and [Service Runtime](service-runtime.md) for validation and feature selection.

## Example configuration

The annotated examples are the complete settings reference.
Choose the variant matching the compiled scheduler backend and replace deployment-specific values.
The installed package provides the matching variant as `/usr/share/doc/cta-maintd/examples/cta-maintd.example.toml`.

??? example "Objectstore scheduler"

    ```toml
    --8<--
    app/cta-maintd/cta-maintd.example.toml
    --8<--
    ```

??? example "PostgreSQL scheduler"

    ```toml
    --8<--
    app/cta-maintd/cta-maintd.pg.example.toml
    --8<--
    ```
