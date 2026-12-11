!!! info "Documentation incomplete"

    This page contains TODOs for unfinished documentation. Address the marked items before removing this notice.

# Maintenance Daemon Configuration

Configure background reporting, repack, and scheduler cleanup. See [Maintenance Daemon Concepts](../../../concepts/components/maintenance-daemon.md).

## Routine selection and placement

Available routines depend on the compiled scheduler backend; use the matching [annotated example](#example-configuration) for routine names, descriptions and defaults.

TODO: Document the required routines for each scheduler backend and how to avoid gaps or unintended duplication.

## Intervals and batch sizes

TODO: Document configuration and operational checks for reporting and repack throughput.

### PostgreSQL scheduler cleanup

These settings apply to `cta-maintd` built with the PostgreSQL scheduler.
Set them in `/etc/cta/cta-maintd.toml` and restart the service to apply changes; routine names, settings and defaults are in the [annotated example](#example-configuration).
Explicit values in an existing deployment continue to override the compiled defaults.
How routines execute — cycles, one bounded batch per routine per cycle, one routine per table within a group — is described in the [concepts](../../../concepts/components/maintenance-daemon.md#how-routines-run) and [internals](../../../dev/internals/components/maintenance-daemon.md) pages.

Tuning by scenario:

- **Backlog recovery after an incident is too slow.** The recovery rate is `batch_size / cycle_sleep_interval_secs` per routine — and per table, since `batch_size` applies to each per-table routine separately (the table appears in the routine name, in the logs and in the `cta.routine.name` metrics attribute). Raise `batch_size` to recover faster at the cost of larger transactions. (An upcoming change runs cleanup cycles back to back while a backlog remains, removing the sleep from that rate.)
- **The liveness endpoint reports the daemon unhealthy.** A batch blocking on a lock held by another maintenance process or on a slow catalogue call has carried the cycle past `max_cycle_duration_secs`; the cycle itself is not interrupted. Look for the blocking query rather than raising the ceiling: running the same routine group in two replicas makes them contend on the same per-table lock.
- **Sizing `age_for_collection_secs` for the active-queue groups.** Size it above the longest observed gap between heartbeat updates under load. Fetches and transfer reports refresh the heartbeat; between them a mount is legitimately silent for as long as it streams, e.g. a 500 GB fetch runs about 21 minutes at 400 MB/s, 42 at 200 MB/s. The catalogue session check is the authoritative liveness gate (see [PostgreSQL Garbage Collection](../../../dev/internals/shared-state/scheduler-db/postgresql/garbage-collection.md)), so the threshold mainly sets crash-recovery latency — but it is the only guard left when the catalogue row was removed from under a live session (`cta-admin drive rm --force`, or two `cta-taped` instances sharing one drive name).
- **Pending-queue groups can use a shorter threshold** because clearing an undispatched job's mount assignment cannot duplicate work; dispatch takes row locks, so at worst the job is claimed by another mount.
- **Stuck user disk reports.** They share `user_active_queue_cleanup.age_for_collection_secs`, measured from the report claim, independently of the mount heartbeat. Lowering it retries abandoned reports sooner but also shortens the grace period for user active mounts.
- **Failed-job retention.** `scheduler_maintenance_cleanup.age_for_deletion_secs` defines how long failed jobs stay inspectable in the scheduler. Keep a longer retention if operations needs more time to investigate failures.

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
    maintd/cta-maintd.example.toml
    --8<--
    ```

??? example "PostgreSQL scheduler"

    ```toml
    --8<--
    maintd/cta-maintd.pg.example.toml
    --8<--
    ```
