!!! info "Documentation incomplete"

    This page contains TODOs for unfinished documentation. Address the marked items before removing this notice.

# Failed & Stuck Requests

Diagnose failed or stalled archive and retrieve work. For routine inspection and management, see [Scheduling and Queues](../run-and-maintain/administration/requests.md).

## Identify the failure

Work that makes no progress after a tape server or daemon crash may still be claimed by the dead session.
It is released only after the maintenance daemon's [garbage collection](../../concepts/data-management/garbage-collection.md) declares the owner dead:

- **Objectstore scheduler:** about four minutes, plus a garbage collection cycle.
- **PostgreSQL scheduler:** at least the [configured limit](../deploy-and-configure/configuration/maintenance-daemon.md#example-configuration), 15 minutes by default. The catalogue must also no longer show the drive session as active.

TODO: Document how to distinguish pending work, repeated transfer attempts, exhausted retries, and failed queues. Correlate archive/retrieve identifiers with logs and disk-system request state.

## Decide on intervention

TODO: Document retry, cancellation, and cleanup prerequisites, including whether the underlying failure has been resolved. Specify supported actions for each scheduler backend rather than importing historical retry counts or queue-edit commands.

## Verify the outcome

TODO: Document how to confirm that work resumed or cancellation completed, account for remaining copies, and check disk-system state. Use the [CTA administration reference](../tools/cta-admin.md) for command syntax.

## Disk-system boundary

TODO: Document how to distinguish CTA queue failures from disk-system request tracking and transfer failures.
