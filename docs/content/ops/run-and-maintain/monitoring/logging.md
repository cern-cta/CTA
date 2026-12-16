# Logging

Logging is a crucial part of CTA that allows operators to monitor and troubleshoot the various CTA components. CTA services can be configured to log to `stdout` or to a file.

For host log directories, packaged rotation policies, reopen signals, and the differences in containers, see [RPM Packages and Services](../../deploy-and-configure/deployment/installation/rpm-packages.md#logging-and-rotation).

## Log Levels

CTA has the following log levels (in order of decreasing severity):

- `EMERG`
- `ALERT`
- `CRIT`
- `ERR`
- `WARNING`
- `NOTICE`
- `INFO`
- `DEBUG`

Each CTA service can be configured to filter out log messages based on the minimum desired log level.

## Log Formats

CTA supports two logging formats:

- key-value (default)
- JSON

It is highly recommended when deploying CTA to configure it to use JSON as this allows for easy parsing by monitoring tools.

## Log Schema

!!! info

    The logging schema is a work in progress. Consult the schema shipped with this release for the covered attributes and events. While the log schema version is < 1.0, changes may be frequent.

CTA installs a self-contained [JSON Schema](https://json-schema.org/) at `/usr/share/cta/cta-logging.schema.json`.
Use this file to validate JSON log records and to identify which fields you can rely on in dashboards and alerts.

The `program` field identifies the service that emitted the record.
The schema defines the fields required for all records from that service, the named events it can emit and any additional fields required for each event.
For example, every `cta-taped` record includes `tapeDrive`, while a `tape_session_finished` record also includes `mountTime` and `filesCount`.

Log records may contain additional fields from the surrounding log context.
Avoid relying on these fields for monitoring unless the schema guarantees their presence.

## JSON Logging

Every CTA service except for `cta-rmcd` supports JSON logs. It is **highly recommended to configure CTA to produce JSON logs** as these should be natively processed by modern monitoring tools.

## Tape session logging

For tape session summaries, failure counters, tape alerts, and SCSI diagnostics, see [Tape Session Diagnostics](tape-session-diagnostics.md).
