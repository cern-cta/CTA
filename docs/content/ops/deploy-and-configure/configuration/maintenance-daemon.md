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
Set them in `/etc/cta/cta-maintd.toml` and restart the service to apply changes.
Explicit values in an existing deployment continue to override the compiled defaults.

| Routine section under `routines` | Setting | Default | What it controls |
| --- | --- | --- | --- |
| `user_active_queue_cleanup` | `age_for_collection_secs` | `1800` (30 min) | Stale user archive and retrieve mount heartbeats, and stale claims on user disk reports. |
| `repack_active_queue_cleanup` | `age_for_collection_secs` | `1800` (30 min) | Stale repack archive and retrieve mount heartbeats. |
| `user_pending_queue_cleanup`, `repack_pending_queue_cleanup` | `age_for_collection_secs` | `900` (15 min) | Pending archive jobs still assigned to an inactive mount (pending retrieve jobs carry no mount assignment). |
| `scheduler_maintenance_cleanup` | `age_for_deletion_secs` | `604800` (7 days) | Retention for failed scheduler jobs and old mount heartbeats with no remaining jobs. |

Each group defaults to a `batch_size` of 2,000 rows per cleanup operation.
The age settings determine when work becomes eligible.
Within a cycle each routine drains in batches of `batch_size`, round robin with the other routines in the process, until its backlog is cleared or a time budget (80% of `max_cycle_duration_secs`) is reached, the remaining fifth being headroom for the batch still running. Every routine is guaranteed its first batch of the cycle regardless of the budget, and each round rotates which routine goes first, so the routines a budget cut lands on vary rather than the same ones losing out every cycle.
maintd then waits `cycle_sleep_interval_secs` (10 by default) before the next cycle; a `SIGTERM` during that wait is acted on at once rather than at the end of the interval.
So `batch_size` bounds one transaction, not the work per cycle: raising it trades larger transactions for fewer rounds when recovering a backlog.

A group that covers several tables runs one routine per table, each draining on its own, so one table failing cannot throttle the others. `batch_size` therefore applies per table, and the table appears in the routine name, in the logs and in the `cta.routine.name` attribute of the maintenance metrics.

The time budget only stops maintd from **starting** further batches; it cannot interrupt one already running. A batch that blocks, on a lock held by another maintenance process or on a slow catalogue call, can carry the cycle past `max_cycle_duration_secs`, at which point the daemon's liveness endpoint reports it unhealthy and a configured probe may restart it. The cycle itself is not interrupted by that timeout. If this shows up, look for the blocking query rather than raising the ceiling: running the same routine group in two replicas makes them contend on the same per-table lock.

Dead-mount candidacy requires two conditions: a heartbeat older than the threshold AND no live session for that mount in the catalogue's `DRIVE_STATE`. The catalogue check is the authoritative liveness gate; a slow but alive mount keeps its session and is never collected, however stale its heartbeat.
The age threshold therefore plays two roles. It sets how soon after a real death collection begins (crash recovery latency), and it is the only guard left in the operator-level cases that remove the catalogue row from under a live session (`cta-admin drive rm --force`, or two `cta-taped` instances sharing one drive name).
Size it above the longest observed gap between heartbeat updates under load, so that in those degraded cases a stale heartbeat still means dead rather than merely slow. Fetches and transfer reports refresh the heartbeat; between them a mount is legitimately silent for as long as it streams, e.g. a 500 GB fetch runs about 21 minutes at 400 MB/s, 42 at 200 MB/s, and proportionally longer on slower drives.
Pending cleanup can use a shorter threshold because clearing an undispatched job's mount assignment cannot duplicate work; dispatch takes row locks, so at worst the job is claimed by another mount.

Stuck user disk reports share the user active-queue limit. Their age is measured from the report claim, independently of the mount heartbeat.
Lowering the shared limit makes abandoned reports eligible for retry sooner and also shortens the grace period for user active mounts.
The seven-day retention defines the window for inspecting failed jobs in the scheduler. Keep a longer retention if operations needs more time to investigate failures.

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
