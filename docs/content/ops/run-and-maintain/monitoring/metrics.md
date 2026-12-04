---
title: Monitoring metrics
---

# CTA Metrics

CTA can publish metrics in the [OTLP](https://opentelemetry.io/docs/specs/otlp/) format. **This feature is disabled by default** and has to be explicitly configured.
This page describes which metrics CTA can publish, the prerequisites, and how to enable metrics.

Telemetry data is primarily useful for monitoring system health, usage and saturation.
It is typically not intended for long-term archival or audit purposes.

- **Retention**: Keep metrics retention short (for example, 1-2 weeks). This minimizes storage overhead while retaining enough history for operational analysis.
- **Resource attributes**: Many queries and dashboards rely on resource context (such as `service.name`, `host.name`, or `process.title`).
  Configure your metrics backend or OpenTelemetry Collector to attach resource attributes to every metric, or enable automatic resource-to-metric label conversion if your backend supports it.

## Supported Metrics

!!! warning

    Note that CTA Metrics is in its early stages and considered experimental. Published metrics and their attributes are likely to change.

Metric and attribute names follow [OpenTelemetry semantic conventions](https://opentelemetry.io/docs/specs/semconv/), with CTA-specific prefixes for internal domains (e.g., `cta.taped`, `cta.scheduler`).

Resource attributes describe the entity that produced the telemetry (service/process/host). They are not automatically attached to every metric by all backends.

- In Prometheus, resource attributes are exposed as a separate time series named `target_info` (and related info series). They are not labels on each metric by default.
- If you need resource attributes as labels on every series, either:
  1. enable resource -> metric label conversion in your OpenTelemetry Collector pipeline, or
  2. join metrics with `target_info` in PromQL (e.g., `on(...) group_left(...)`) at query time.
- Prometheus label keys are sanitized to be valid identifiers (e.g., `service.instance.id` -> `service_instance_id`).

### Metrics

| Metric Name                             | Type          | Unit | Description                                                                                 | Attributes                                                          |
| --------------------------------------- | ------------- | ---- | ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| `db.client.connection.count`            | UpDownCounter | 1    | The number of connections that are currently in a state described by the `state` attribute. | `db.namespace` <br> `db.system.name` <br> `state`                   |
| `db.client.operation.duration`          | Histogram     | ms   | Duration of database client operations.                                                     | `db.namespace` <br> `db.system.name` <br> (`error.type`)            |
| `cta.frontend.request.duration`         | Histogram     | ms   | Duration the frontend takes to process a request.                                           | `event.name` <br> `cta.frontend.requester.name` <br> (`error.type`) |
| `cta.frontend.active_requests`          | UpDownCounter | ms   | Number of in-flight frontend requests.                                                      | `event.name` <br> `cta.frontend.requester.name`                     |
| `cta.scheduler.operation.duration`      | Histogram     | ms   | Duration of a CTA scheduling operation.                                                     | `cta.scheduler.operation.name`                                      |
| `cta.scheduler.disk.report.count`       | UpDownCounter | 1    | Number of files reported to disk operation.                                                 | `cta.transfer.direction` <br> (`error.type`)                        |
| `cta.scheduler.repack.report.count`     | UpDownCounter | 1    | Number of repack files reported operation.                                                  | `cta.repack.report.type`                                            |
| `cta.scheduler.repack.expand.count`     | UpDownCounter | 1    | Number of file repack requests expanded operation.                                          | `cta.scheduler.operation.name`                                      |
| `cta.scheduler.operation.duration`      | Histogram     | ms   | Duration of a CTA scheduling operation.                                                     | `cta.scheduler.operation.name`                                      |
| `cta.objectstore.lock.acquire.duration` | Histogram     | ms   | Duration taken to acquire an objectstore lock.                                              | `lock.type`                                                         |
| `cta.objectstore.gc.agent.count`        | UpDownCounter | 1    | Number of garbage collected agents.                                                         |                                                                     |
| `cta.objectstore.gc.object.count`       | UpDownCounter | 1    | Number of garbage collected objects as a result of agent cleanup.                           |                                                                     |
| `cta.objectstore.cleanup.queue.count`   | UpDownCounter | 1    | Number of queues cleaned up.                                                                |                                                                     |
| `cta.objectstore.cleanup.file.count`    | UpDownCounter | 1    | Number of files moved as a result of queue cleanup.                                         |                                                                     |
| `cta.taped.transfer.file.count`         | Counter       | 1    | Number of files transferred using the io medium in the given io direction.                  | `cta.io.direction` <br> `cta.io.medium` <br> (`error.type`)         |
| `cta.taped.transfer.file.size`          | Counter       | by   | Bytes transferred using the io medium in the given io direction.                            | `cta.io.direction` <br> `cta.io.medium`                             |
| `cta.taped.transfer.active`             | UpDownCounter | 1    | Number of threads actively transferring using the io medium in the given io direction.      | `cta.io.direction` <br> `cta.io.medium`                             |
| `cta.taped.buffer.usage`                | Gauge         | by   | Bytes in use by the memory buffer in cta-taped.                                             |                                                                     |
| `cta.taped.buffer.limit`                | Gauge         | by   | Total bytes available for the memory buffer in cta-taped.                                   |                                                                     |
| `cta.taped.buffer.acquire.wait.duration` | Counter | s | Cumulative time readers wait for downstream capacity by acquiring free memory blocks. | `cta.io.direction` <br> `cta.io.medium` |
| `cta.taped.data.receive.wait.duration` | Counter | s | Cumulative time writers wait for input by receiving data blocks. | `cta.io.direction` <br> `cta.io.medium` |
| `cta.taped.mount.duration`              | Histogram     | s    | Duration to mount a tape.                                                                   | `cta.io.direction`                                                  |
| `cta.taped.mount.type`                  | UpDownCounter | 1    | Number of drive sessions with the given mount type.                                         | `cta.taped.mount.type`                                              |
| `cta.taped.drive.status`                | UpDownCounter | 1    | Number of drives in a given state.                                                          | `cta.taped.drive.state`                                             |
| `cta.maintd.routine.duration`           | Histogram     | ms   | Duration to execute a routine of the given type.                                            | `cta.routine.name`                                                  |
| `cta.rmcd.request.duration` | Histogram | s | Duration of an RMC request handler, including internal retries. | `rpc.method` <br> (`error.type`) |
| `cta.rmcd.scsi.command.duration` | Histogram | s | Duration of one SCSI command attempt, including device setup, recorded for each successful or failed attempt. | `cta.rmcd.scsi.command.name` <br> (`error.type`) |

### Transfer waiting and memory buffer sizing

Compare `cta.taped.buffer.usage` with `cta.taped.buffer.limit` alongside the rates of the two wait counters.
Buffer usage measures occupied block capacity, not payload bytes or data ready for the next write.
Archive usage excludes empty blocks prefetched into file pipelines.

Attributes identify the worker that is waiting:

| Counter | `cta.io.medium` | `cta.io.direction` | Dashboard label |
| --- | --- | --- | --- |
| `cta.taped.buffer.acquire.wait.duration` | `disk` | `read` | Archive: disk readers waiting for tape-side capacity |
| `cta.taped.buffer.acquire.wait.duration` | `tape` | `read` | Retrieve: tape reader waiting for disk-side capacity |
| `cta.taped.data.receive.wait.duration` | `tape` | `write` | Archive: tape writer waiting for disk data |
| `cta.taped.data.receive.wait.duration` | `disk` | `write` | Retrieve: disk writers waiting for tape data |

The counters sum worker time, so rates for parallel disk workers can exceed one second per second.
A rate of two seconds per second represents an average of two workers acquiring blocks, not 200% of session time.
Both counters include queue-operation overhead and record only when an acquisition returns, including acquisitions for transfers that subsequently fail.
Data waits include receipt of failure, cancellation and end-of-file markers where applicable; neither counter includes block circulation during error cleanup.
An ongoing stall is not reflected until its acquisition returns.
Retrieve verification also uses these paths, although verified data is not written to disk.

Waiting identifies where progress stops; it does not establish that the opposite device is slow.
For archive, a full buffer with little tape-writer waiting suggests that additional memory is unlikely to improve throughput.
Repeated filling and draining accompanied by tape-writer waiting can indicate insufficient buffering to absorb disk variability.
Interpret these signals alongside disk throughput and file ordering: blocks reserved or filled for later files may not help the current tape write.
For retrieve, tape-reader capacity waits show when the tape cannot continue because blocks have not yet been released by disk workers.
Compare representative workloads at different buffer sizes to establish whether more memory reduces tape-side waiting and improves throughput.

### Resource Attributes

| Attribute Name              | Description                                                                                                      |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `service.namespace`         | Logical namespace of the service emitting the metric. Equivalent to the instance name in CTA.                    |
| `service.name`              | Name of the service emitting the metric (e.g. `cta.taped`, `cta.frontend`).                                      |
| `service.version`           | Version of the service emitting the metric.                                                                      |
| `service.instance.id`       | Unique identifier for the specific service instance. Useful when multiple replicas run under the same namespace. |
| `process.title`             | Title of the process within the service. For `cta.taped`, this means per-drive.                                  |
| `host.name`                 | Host on which the service is running.                                                                            |
| `cta.scheduler.namespace`   | Logical name of the scheduler backend in use (e.g. `disk`, `tape`).                                              |
| `tape.drive.name`           | Name of the tape drive (only exposed for `cta-taped`).                                                           |
| `tape.library.logical.name` | Name of the logical library of the tape drive (only exposed for `cta-taped`).                                    |

### Metric Attributes

| Attribute Name                 | Description                                                                                            |
| ------------------------------ | ------------------------------------------------------------------------------------------------------ |
| `cta.scheduler.operation.name` | Name of the CTA scheduling operation (e.g. `enqueueArchive`, `cancelRepack`).                          |
| `cta.repack.report.type`       | Type of repack report (e.g. `ArchiveSuccess`, `ArchiveFailed`, `RetrieveSuccess`, `kRetrieveFailed`).  |
| `cta.frontend.requester.name`  | Name of the frontend event requester (e.g. user, subsystem, or service calling the API).               |
| `cta.transfer.direction`       | Direction of the transfer (`archive` or `retrieve`).                                                   |
| `cta.io.direction`             | Direction of the io (`read` or `write`). Essentially a lower-level version of `cta.transfer.direction` |
| `cta.io.medium`                | Medium used for io (`disk` or `tape`).                                                                 |
| `cta.taped.drive.state`        | State that the drive is in                                                                             |
| `cta.taped.mount.type`         | Type of mount.                                                                                         |
| `cta.maintd.routine.name`      | Name of the routine executed by maintd.                                                                |
| `db.namespace`                 | Database namespace (schema or logical grouping).                                                       |
| `db.system.name`               | Name of the database system (e.g., `postgresql`, `oracle`).                                            |
| `event.name`                   | Name of the event being tracked (e.g., frontend or scheduler event).                                   |
| `rpc.method` | RMC request type: `RMC_MOUNT`, `RMC_UNMOUNT`, `RMC_EXPORT`, `RMC_IMPORT`, `RMC_GETGEOM`, `RMC_READELEM`, `RMC_FINDCART`, or `_OTHER`. |
| `cta.rmcd.scsi.command.name` | SCSI command: `INQUIRY`, `MODE_SENSE`, `MOVE_MEDIUM`, `REQUEST_VOLUME_ELEMENT_ADDRESS`, `SEND_VOLUME_TAG`, `READ_ELEMENT_STATUS`, or `_OTHER`. |
| `error.type`                   | Classification of an error that occurred (e.g., `network`, `timeout`, `permission_denied`).            |
| `le`                           | Histogram bucket upper bound (“less than or equal”), in the exported metric’s unit.                                    |
| `lock.type`                    | Type of lock being acquired in the object store or internal resource (e.g., `read`, `write`).          |
| `state`                        | Operational or lifecycle state represented by the metric (e.g., `active`, `queued`, `failed`).         |
---

## Prerequisites

In order to ingest OTLP metrics, an endpoint must be available for CTA to push metrics to.
In practice, this means you will need to deploy your own [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/).

The collector can then export metrics to a time-series database such as Prometheus or Grafana Mimir, where they can be visualized in Grafana or other compatible dashboards.

> Setting up and managing this infrastructure is outside the scope of this documentation.
> Refer to the respective documentation for installation and configuration guidance:
>
> - [OpenTelemetry Collector documentation](https://opentelemetry.io/docs/collector/)
> - [Prometheus setup guide](https://prometheus.io/docs/introduction/overview/)
> - [Grafana Mimir setup](https://grafana.com/docs/mimir/latest/)

## Enabling Metrics

CTA services expose metrics publishing as a configurable option.
To enable OTLP metrics, set the appropriate configuration parameter in each service’s configuration file.

The following services support publishing metrics:

- `cta-maintd`
- `cta-rmcd`
- `cta-taped`
- `cta-frontend`

Once metrics publishing is enabled and the OpenTelemetry Collector is receiving data:

1. Confirm that CTA is not showing any error logs related to OpenTelemetry.
2. Confirm that your collector logs show incoming OTLP data from CTA services.
3. Query the metrics backend (e.g., Prometheus) for metrics that CTA publishes.
4. Use Grafana to visualize the metrics.


!!! example

    A minimal verification query in Prometheus might look like:

    ```promql
    db_client_operation_duration_count
    ```

### Declarative configuration

`cta-admin-api`, `cta-workflow-api`, `cta-taped`, `cta-maintd`, and `cta-rmcd` use the same OpenTelemetry SDK declarative configuration.
Set the following options in each service's TOML configuration file:

```toml
enabled_features = []
enabled_experimental_features = ["telemetry"]

[telemetry]
  config_file = "/etc/cta/cta-otel.yaml"
  on_init_failure = "warn"
```

Include `"telemetry"` alongside any other enabled features in the root list and supply a nonempty `telemetry.config_file`.
To disable telemetry, remove it from the list and omit the entire `[telemetry]` section.
Initialization failures log a warning by default; set `telemetry.on_init_failure = "fatal"` to abort startup instead.

Keep `resource.attributes_list` below: the SDK no longer implicitly reads `OTEL_RESOURCE_ATTRIBUTES` or supplies a default `service.name` for declarative configuration.

Configure `/etc/cta/cta-otel.yaml` using the bundled [example configuration](#example-configuration):

- Set `disabled: false`.
- Set the metric reader's OTLP endpoint and replace or remove the placeholder authentication.
- Set `service.namespace` for your deployment and retain `resource.attributes_list: "${CTA_OTEL_RESOURCE_ATTRIBUTES}"` to include the runtime's service and host identity.

The runtime generates a new `service.instance.id` on each startup, which creates new series after restarts when the backend preserves that identity.
Restart the service after applying the configuration and check that metrics arrive after the service processes work.
Configure histogram boundaries in each metric's unit, as listed in [Supported Metrics](#supported-metrics).

## Example configuration

???+ example "cta-otel.example.yaml"

    ```yaml
    --8<--
    lib/telemetry/cta-otel.example.yaml
    --8<--
    ```
