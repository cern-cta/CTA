# CTA Maintenance Daemon

The **maintenance daemon** (`cta-maintd`) processes disk-system reports, coordinates repack, and runs scheduler recovery and cleanup routines. It participates in normal request processing without directly operating a tape drive.

!!! note "A note on naming"
    “Maintenance” is a legacy name: the daemon also reports archive and retrieve results to the disk system as part of normal request processing. It is required for those workflows to progress, not just for occasional housekeeping.

## Reporting to the disk system

The daemon collects pending completion and failure reports from the scheduler and sends them to the [disk system](disk-system.md). The scheduler tracks reporting outcomes and handles retries when notification fails.

File transfer and reporting are separate steps. Tape daemons can finish transfers while their reports remain queued; if reporting is not running, the disk system may still be waiting for the outcome.

## Repack coordination

The daemon expands [Repack](../data-management/repack.md) requests into per-file work and processes the resulting retrieve and archive reports to advance the repack. Tape daemons perform the reads and writes; the maintenance daemon coordinates the background steps between them.

## Scheduler recovery and cleanup

When a service dies while it holds queued work, the daemon detects the missing heartbeat and returns that work to the queues so that another service can complete it. It also removes stale coordination state. See [Scheduler Garbage Collection](../data-management/garbage-collection.md).

For the objectstore backend, queue cleanup also supports tape-state transitions: queued retrievals may need to be reassigned to another tape copy or reported as failed before the transition finishes. See [Tape Lifecycle](../tape/lifecycle.md).

## Relationships with other components

The daemon uses the [Scheduler DB](scheduler-db.md) to claim and advance background work, the [Catalogue](catalogue.md) for metadata, and the disk system's reporting interface for notifications. Its routines run periodically, with the enabled set depending on the backend and deployment.

See [Maintenance Daemon Configuration](../../ops/deploy-and-configure/configuration/maintenance-daemon.md) for routine selection and settings.
