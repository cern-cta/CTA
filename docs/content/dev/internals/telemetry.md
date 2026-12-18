# Telemetry Internals

This page is for developers changing telemetry initialization and lifecycle. To add instrumentation, start with [Metrics](../guides/instrumentation/metrics.md).

## Implementation entry points

- `lib/cpp/cta-telemetry/include/telemetry/` exposes initialization and component instruments.
- `lib/cpp/cta-telemetry/src/metrics/` contains instrument definitions and the registry implementation.
- `lib/cpp/cta-telemetry/src/OtelInit.cpp` initializes and cleans up the SDK using declarative configuration.
- `lib/cpp/cta-common/include/common/semconv/` holds the shared metric and attribute definitions.

Keep initialization changes consistent with the service runtime and the supported configuration path. Do not initialize a new provider in ordinary application code merely to add a metric.

## Instrument lifecycle

`InstrumentRegistrar` invokes an initialization function when registered and retains it for later reinitialization. Component instruments initially use the default provider, allowing applications that do not configure telemetry to use the no-op path. Provider initialization recreates the instruments against the configured provider.

Central definitions make instruments discoverable and keep their lifecycle under one owner. Callers should use the shared variables rather than retain pointers that become stale after reinitialization. Registration and replacement of these variables are lifecycle operations; thread-safe recording does not make concurrent pointer replacement safe.

OpenTelemetry distinguishes identical instrument definitions from conflicting definitions. Repeated creation is not universally a semantic error; CTA's shared-registration pattern is its implementation convention. See the [OpenTelemetry Metrics API](https://opentelemetry.io/docs/specs/otel/metrics/api/).

## Process identity and temporality

Resource identity must distinguish simultaneous metric writers.
The service runtime generates a new `service.instance.id` UUID on each startup and supplies it with the service and host attributes through `CTA_OTEL_RESOURCE_ATTRIBUTES`.
Retain `resource.attributes_list: "${CTA_OTEL_RESOURCE_ATTRIBUTES}"` in the declarative configuration to include these attributes.
Check restart and fork behaviour when changing this logic.

Cumulative metrics represent measurements since their start or reset; delta metrics represent an interval. Keep exporter and backend expectations compatible, and verify counter resets and histogram behaviour when changing configuration. The standard Prometheus path uses cumulative series. Collector configuration and production backend choices belong in Operations.

## SDK dependency

CTA uses `opentelemetry-cpp`, with dependency packaging maintained in the [cta-vendored-packages repository](https://gitlab.cern.ch/cta/cta-vendored-packages/). Consult `project.json` for the selected dependency constraints. Library upgrades require validation of initialization, exporter configuration, and emitted metrics; they are separate from adding an application instrument.
