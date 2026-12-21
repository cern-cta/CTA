# Implementation Internals

Use this section to trace an operation through CTA code or understand the component you need to change. Start with [Concepts](../../concepts/index.md) for system responsibilities and terminology.

| Area | Start here |
| --- | --- |
| Interfaces & Protocols | [Shared interface contracts](interfaces.md) |
| Workflows | [Request path](workflows/index.md#the-request-path) and the page for the operation you are changing |
| Components | [Workflow Frontend API](components/workflow-frontend.md), [Admin Frontend API](components/admin-frontend.md), [Tape Daemon](components/tape-daemon.md), [Maintenance Daemon](components/maintenance-daemon.md), [Media Changer Daemon](components/media-changer-daemon.md), and [Filesystem-backed Virtual Tape Library](components/virtual-tape-library.md) |
| Shared State | [Overview](shared-state/index.md), [Catalogue](shared-state/catalogue/index.md), [Scheduler DB](shared-state/scheduler-db/index.md) and its [Scheduling Algorithm](shared-state/scheduler-db/scheduling-algorithm.md) |
| Shared Libraries | [Service Runtime](service-runtime.md), [Telemetry Internals](telemetry.md), and [Readiness and Liveness](health-checks.md) |

For a first implementation tour, read the interface overview, follow an archive or retrieve request along the [request path](workflows/index.md#the-request-path), then inspect the relevant component and backend. Detailed pages are reference material, not a required reading sequence. Explicit TODOs identify missing guidance; retained older descriptions are marked where they still need review.

Development and migration testing belong here. Release coordination belongs under [For Maintainers](../contributing/maintainers/index.md), and deployment or recovery procedures belong in [Operations](../../ops/index.md).
